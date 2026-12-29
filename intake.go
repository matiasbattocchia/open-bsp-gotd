package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/gotd/td/tg"
)

// Intake is the moment Telegram hands the bridge an update. gotd's update manager
// hands the handler each run of updates in order (the account's own sequence, and
// each `-100` chat's, by turns of their own), and keeps the session's new place
// only once the handler returns. So the handler returns only once everything the
// run says is in the store, however long the store takes, and never fails: an error
// would let the place move past what was not written. A bridge that stops halfway
// is told the run again.
//
// Each update is judged by its chat first (Manager.admit), before anything of it
// is read or kept. What it becomes, and what the bridge remembers of it (the index
// of messages, a message's reactions, what is known of the chat), are written in
// one transaction with the rest of its run.
//
// An update whose conversion fails every time (it panics) is let go after
// INTAKE_TRIES, with a gap of cause "intake" that names its chat, so it never holds
// up those behind it. One that cannot be judged because the rule does not read, or
// that meets a store that does not answer, is no failure of its own: it waits,
// uncounted. One whose chat Telegram has yet to say something of waits by itself, and
// what comes of the other chats goes on (held.go).

// INTAKE_TRIES is how many times one update is tried before it is let go.
const INTAKE_TRIES = 5

// BATCH_LINES is the most lines a batch carries, and BATCH_BYTES the most they take as
// JSON: a line larger than that is a batch of its own.
const (
	BATCH_LINES = 100
	BATCH_BYTES = 1 << 20
)

// run is what one run of updates becomes: its items, in order, and what is
// remembered with them. An update is converted in a run of its own, under the
// whole's, and joins it once it is done: what it was about to remember when it
// failed is forgotten with it.
type run struct {
	m       *Manager
	session *Session
	parent  *run

	// Whom and which chats the updates name.
	users map[int64]*tg.User
	chats map[string]tg.ChatClass

	items []outItem
	// Writes that go with the items.
	writes []func(context.Context, *sql.Tx) error
	// What becomes true once they are written: what the session holds in memory.
	then []func()

	// What is remembered of messages, of their reactions and of chats, as it stands
	// after this run (index.go, reactions.go, chatstate.go).
	index     map[messageKey]*indexed
	reactions map[messageKey]reactionSet
	dates     map[messageKey]map[string]int // of each of those reactions
	votes     map[messageKey]reactionSet    // polls.go
	states    map[string]*chatState
	met       map[string]metPerson // profiles.go

	// Lines of the past (history.go), of a chat judged before they were read: for the
	// request named, or for a page, when it names none. seen is the account's newest
	// message there that was read, and under how the calls they need are made. fileless
	// lines say what file a message had, and offer none.
	history  bool
	request  string
	seen     int
	under    calls
	fileless bool

	// The second Telegram answered a call of the account's with what is being taken in
	// (heardOut), 0 when it is no answer.
	answered int

	// The updates whose chat cannot be judged yet, and the row the run's own were held in,
	// 0 when they come from Telegram (held.go).
	held   []chatUpdate
	heldIn int64
	// The chat of the update being taken, for one that says numbers and no chat (apart).
	of string
}

// outItem is one line of a batch, or a word.
type outItem struct {
	feed  string
	put   func(*WebhookBatch)
	media []StreamMedium
	word  *SessionEvent
	names string // the group whose name the line is there to say (nameGroup)
}

func (m *Manager) newRun(session *Session, users []tg.UserClass, chats []tg.ChatClass) *run {
	r := &run{m: m, session: session, users: map[int64]*tg.User{}, chats: map[string]tg.ChatClass{}}
	r.name(users, chats)
	return r
}

func (r *run) name(users []tg.UserClass, chats []tg.ChatClass) {
	for _, class := range users {
		if user, ok := class.(*tg.User); ok {
			r.users[user.ID] = user
		}
	}
	for _, class := range chats {
		switch chat := class.(type) {
		case *tg.Chat, *tg.ChatForbidden, *tg.ChatEmpty:
			r.chats[groupAddress(chat.GetID())] = chat
		case *tg.Channel, *tg.ChannelForbidden:
			r.chats[channelAddress(chat.GetID())] = chat
		case *tg.Community, *tg.CommunityForbidden:
			r.chats[communityKey(chat.GetID())] = chat
		}
	}
}

// fork is a run under r, for one update.
func (r *run) fork() *run {
	return &run{
		m: r.m, session: r.session, parent: r, users: r.users, chats: r.chats,
		history: r.history, request: r.request, seen: r.seen, under: r.under, fileless: r.fileless, answered: r.answered,
	}
}

// join takes in what a fork became.
func (r *run) join(done *run) {
	r.items = append(r.items, done.items...)
	r.writes = append(r.writes, done.writes...)
	r.then = append(r.then, done.then...)
	merge(&r.index, done.index)
	merge(&r.reactions, done.reactions)
	merge(&r.dates, done.dates)
	merge(&r.votes, done.votes)
	merge(&r.states, done.states)
	merge(&r.met, done.met)
}

func merge[K comparable, V any](into *map[K]V, from map[K]V) {
	if *into == nil && len(from) > 0 {
		*into = make(map[K]V, len(from))
	}
	for key, value := range from {
		(*into)[key] = value
	}
}

func (r *run) add(feed string, media []StreamMedium, put func(*WebhookBatch)) {
	r.items = append(r.items, outItem{feed: feed, put: put, media: media})
}

func (r *run) message(line WebhookMessage, media ...StreamMedium) {
	r.add("messages", media, func(b *WebhookBatch) { b.Messages = append(b.Messages, line) })
}

func (r *run) room(line WebhookRoom) {
	r.add("rooms", nil, func(b *WebhookBatch) { b.Rooms = append(b.Rooms, line) })
}

func (r *run) status(line WebhookStatus) {
	r.add("statuses", nil, func(b *WebhookBatch) { b.Statuses = append(b.Statuses, line) })
}

func (r *run) contact(line WebhookContact, media ...StreamMedium) {
	r.add("contacts", media, func(b *WebhookBatch) { b.Contacts = append(b.Contacts, line) })
}

func (r *run) edit(line WebhookEdit, media ...StreamMedium) {
	r.add("edits", media, func(b *WebhookBatch) { b.Edits = append(b.Edits, line) })
}

func (r *run) revoke(line WebhookRevoke) {
	r.add("revokes", nil, func(b *WebhookBatch) { b.Revokes = append(b.Revokes, line) })
}

func (r *run) typing(line WebhookTyping) {
	r.add("typing", nil, func(b *WebhookBatch) { b.Typing = append(b.Typing, line) })
}

// say adds a word in its place among the lines.
func (r *run) say(word SessionEvent, media ...StreamMedium) {
	r.items = append(r.items, outItem{word: &word, media: media})
}

// entries are the run's items as the stream keeps them: lines of one feed that
// follow each other in one batch, so the order things happened in is the order
// they are read in.
func (r *run) entries(mark func(*WebhookBatch)) ([]streamEntry, error) {
	var entries []streamEntry
	for i := 0; i < len(r.items); {
		first := r.items[i]
		if first.word != nil {
			entry, err := r.m.stream.wordEntry(*first.word)
			if err != nil {
				return nil, err
			}
			entry.media = first.media
			entries, i = append(entries, entry), i+1
			continue
		}
		n := 1
		for i+n < len(r.items) && n < BATCH_LINES && r.items[i+n].word == nil && r.items[i+n].feed == first.feed {
			n++
		}
		entry, err := r.batch(r.items[i:i+n], mark)
		for err == nil && len(entry.payload) > BATCH_BYTES && n > 1 {
			n = (n + 1) / 2
			entry, err = r.batch(r.items[i:i+n], mark)
		}
		if err != nil {
			return nil, err
		}
		entries, i = append(entries, entry), i+n
	}
	return entries, nil
}

// batch is lines of one feed as an item.
func (r *run) batch(lines []outItem, mark func(*WebhookBatch)) (streamEntry, error) {
	var (
		batch WebhookBatch
		media []StreamMedium
	)
	for _, line := range lines {
		line.put(&batch)
		media = append(media, line.media...)
	}
	if mark != nil {
		mark(&batch)
	}
	return batchEntry(r.session.key(), batch, media...)
}

// remember are the writes that go with the run's items.
func (r *run) remember(ctx context.Context, tx *sql.Tx) error {
	key := r.session.key().String()
	for at, message := range r.index {
		if err := writeIndexed(ctx, tx, key, at, message, !r.history); err != nil {
			return err
		}
	}
	for at, set := range r.reactions {
		if err := writeSet(ctx, tx, tableReactions, key, at, set, r.m.now(), !r.history); err != nil {
			return err
		}
		if err := writeDates(ctx, tx, key, at, r.dates[at], !r.history); err != nil {
			return err
		}
	}
	for at, set := range r.votes {
		if err := writeSet(ctx, tx, tableVotes, key, at, set, r.m.now(), !r.history); err != nil {
			return err
		}
	}
	for chat, state := range r.states {
		if err := writeChatState(ctx, tx, key, chat, state); err != nil {
			return err
		}
	}
	for _, write := range r.writes {
		if err := write(ctx, tx); err != nil {
			return err
		}
	}
	return r.writeHeld(ctx, tx)
}

// empty answers whether the run has nothing to write.
func (r *run) empty() bool {
	return len(r.items) == 0 && len(r.writes) == 0 && len(r.index) == 0 && len(r.reactions) == 0 && len(r.votes) == 0 && len(r.states) == 0 &&
		len(r.held) == 0 && r.heldIn == 0
}

// write writes the run, all of it at once, and then lets the session know what it
// remembered.
func (r *run) write(ctx context.Context, mark func(*WebhookBatch)) error {
	if !r.empty() {
		entries, err := r.entries(mark)
		if err != nil {
			return err
		}
		if err := r.m.stream.Append(ctx, r.session, entries, r.remember); err != nil && !r.landed(ctx) {
			return err
		}
	}
	for chat, state := range r.states {
		r.session.states.set(chat, state)
	}
	for who, person := range r.met {
		r.session.people.meet(who, person)
	}
	for _, one := range r.held {
		if r.session.held[one.chat] == nil {
			r.session.held[one.chat] = waiting{}
			r.session.judges()
		}
		r.session.held[one.chat].add(one)
	}
	for _, do := range r.then {
		do()
	}
	return nil
}

// landed answers whether the run is in the store though its write failed: a store that goes
// away as it commits has it, and says nothing. A medium's id is of one run, whose every
// further try would meet it there. A run with none is written again, and what it says is
// read twice, as one thing.
func (r *run) landed(ctx context.Context) bool {
	for _, item := range r.items {
		for _, medium := range item.media {
			var there int
			err := r.m.store.DB.QueryRowContext(ctx, `
				select count(*) from bridge_stream_media where id = $1`, medium.ID).Scan(&there)
			return err == nil && there > 0
		}
	}
	return false
}

// intake takes in what Telegram sent. It answers an error only when the session
// is stopping: what was not written is told again.
func (m *Manager) intake(ctx context.Context, session *Session, u tg.UpdatesClass) error {
	batch, ok := u.(*tg.Updates)
	if !ok {
		m.log.Error("an update of no kind gotd says it hands over: dropped", "session", session.key(), "type", fmt.Sprintf("%T", u))
		return nil
	}
	session.taking.Lock()
	defer session.taking.Unlock()
	r := m.newRun(session, batch.Users, batch.Chats)
	if err := m.meetAll(ctx, session, batch.Users, batch.Chats); err != nil {
		return err
	}
	for _, update := range batch.Updates {
		before := len(r.items)
		kept, answer := session.awaited.LoadAndDelete(update) // heardOut, in link.go
		waits, _ := kept.(awaited)
		r.answered = waits.at
		if err := m.takeOrHold(ctx, r, update); err != nil {
			return err
		}
		if answer {
			var became WebhookBatch
			for _, item := range r.items[before:] {
				if item.word == nil {
					item.put(&became)
				}
			}
			r.then = append(r.then, func() { waits.said <- became.Messages }) // it has room for its one
		}
	}
	return m.landRun(ctx, r)
}

// takeIn converts an update into the run, or what of one is of one chat, trying again
// what fails: for as long as the rule does not read or the store does not answer,
// INTAKE_TRIES times for anything else. One whose own chat cannot be judged yet is held
// (held.go).
func (m *Manager) takeIn(ctx context.Context, r *run, part chatUpdate) error {
	chat, update := part.chat, part.update
	wait := PERSIST_RETRY
	for tries := 0; ; {
		one := r.fork()
		one.of = chat
		err := one.safely(func() error { return one.take(ctx, update) })
		if err == nil {
			r.join(one)
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var of *unread
		if errors.As(err, &of) && of.chat == chat {
			m.log.Warn("an update waits until its chat can be judged", "session", r.session.key(), "update", update.TypeName(), "error", err)
			r.hold(part)
			return nil
		}
		if errors.Is(err, errUnjudged) {
			m.log.Error("an update waits until its rule reads", "session", r.session.key(), "update", update.TypeName(), "error", err)
		} else if down := m.takesWrites(ctx, r.session); down != nil {
			m.log.Error("an update waits for the store", "session", r.session.key(), "update", update.TypeName(), "error", errors.Join(err, down))
		} else if tries++; tries >= INTAKE_TRIES {
			_, at := updateChat(update)
			if at.IsZero() {
				at = m.now()
			}
			lost := loss{from: at, to: at, count: 1, anyChat: chat == ""}
			lost.chat(chat)
			r.say(r.session.word("gap", lost.extra(gapIntake)))
			m.log.Error("an update cannot be read: let go with a gap", "session", r.session.key(), "update", update.TypeName(), "chat", chat, "error", err)
			return nil
		} else {
			m.log.Error("an update failed", "session", r.session.key(), "update", update.TypeName(), "try", tries, "error", err)
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
		wait = min(2*wait, PERSIST_RETRY_MAX)
	}
}

// safely runs do, a panic being one more way it failed.
func (r *run) safely(do func() error) (err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			r.m.log.Error("a conversion panicked", "session", r.session.key(), "panic", recovered, "stack", string(debug.Stack()))
			err = fmt.Errorf("panic: %v", recovered)
		}
	}()
	return do()
}

// landRun writes the run, trying until it lands. One the store refuses every time
// while it takes others is let go with a gap that names its chats, so the session
// does not wait on it forever.
func (m *Manager) landRun(ctx context.Context, r *run) error {
	wait := PERSIST_RETRY
	for tries := 1; ; tries++ {
		err := r.write(ctx, nil)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m.log.Error("what an update says is not written, and is tried again", "session", r.session.key(), "try", tries, "error", err)
		if tries >= INTAKE_TRIES && m.takesWrites(ctx, r.session) == nil {
			if err = r.write(ctx, nil); err == nil { // the store only just came back
				return nil
			}
			m.log.Error("the store refuses what an update says: let go with a gap", "session", r.session.key(), "error", err)
			return m.sayGap(ctx, r.session, gapIntake, r.loss(), r.unhold)
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
		wait = min(2*wait, PERSIST_RETRY_MAX)
	}
}

// takesWrites answers whether the store takes a session's items now: one is
// written and taken back.
func (m *Manager) takesWrites(ctx context.Context, session *Session) error {
	undo := errors.New("only asking")
	err := m.stream.Append(ctx, session, []streamEntry{{kind: itemEvent, payload: []byte("{}")}},
		func(context.Context, *sql.Tx) error { return undo })
	if errors.Is(err, undo) {
		return nil
	}
	return err
}

// loss is what letting the run go loses.
func (r *run) loss() loss {
	now := r.m.now()
	lost := loss{from: now, to: now, count: len(r.items) + len(r.held)}
	for _, one := range r.held {
		lost.chat(one.chat)
	}
	entries, err := r.entries(nil)
	if err != nil {
		lost.anyChat = true
		return lost
	}
	for _, entry := range entries {
		if entry.kind == itemBatch {
			for _, chat := range batchChats(entry.payload) {
				lost.chat(chat)
			}
		}
	}
	return lost
}

// admits judges an item of a chat, naming the chat as far as the bridge knows it
// without a read. A refused one yields nothing but its chat_seen. A line of the
// past was judged by its chat before it was read, and is no activity of it.
func (r *run) admits(ctx context.Context, line itemLine, chat string, at time.Time, message int) (bool, error) {
	if r.history {
		return true, nil
	}
	kind, name, members, err := r.chatFacts(ctx, chat)
	if err != nil {
		return false, err
	}
	verdict, err := r.m.admit(ctx, r.session, sighting{
		chat: chat, kind: kind, line: line, at: at, name: name, members: members, message: message, role: r.roleIn(chat),
	})
	if verdict == refuseCodes && message != 0 {
		r.note(messageKey{chat, message}, indexed{at: at}) // its delete will say the number alone
	}
	return verdict.admits(), err
}

// roleIn is what the account is in a channel, by what the update says of it.
func (r *run) roleIn(chat string) channelRole {
	channel, ok := r.chats[chat].(*tg.Channel)
	if !ok || channel.Min {
		return roleUnsaid
	}
	if _, admin := channel.GetAdminRights(); admin || channel.Creator {
		return roleRuns
	}
	return roleFollows
}

// drop logs an update that becomes no item, and why.
func (r *run) drop(update tg.UpdateClass, why string) error {
	r.m.log.Debug("dropped", "session", r.session.key(), "update", update.TypeName(), "why", why)
	return nil
}

func unix(seconds int) time.Time {
	if seconds == 0 {
		return time.Time{}
	}
	return time.Unix(int64(seconds), 0)
}
