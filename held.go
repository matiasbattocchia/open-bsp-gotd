package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// A rule may ask what only Telegram can say: how many are in a group, whether the account
// runs a channel. While Telegram asks to wait, or is out of reach, nothing of that chat
// can be judged, and everything of the others can. So what comes of it is held as
// Telegram sent it, in the store, since Telegram tells it once; and is taken in when the
// chat can be judged, in the order it came, as if it came then. What comes of a chat that
// has something held is held behind it. It is held for the session's window at most, as an
// item nobody reads is.

// HELD_RETRY_MAX is the longest wait before Telegram is asked again of a chat that has
// something held, unless Telegram says a longer one.
const HELD_RETRY_MAX = time.Minute

// unread is a chat Telegram has yet to say something of that the session's rule asks for.
type unread struct {
	chat  string
	cause error
}

func (e *unread) Error() string {
	return fmt.Sprintf("what the rule asks of %s is not read: %v", e.chat, e.cause)
}

func (e *unread) Unwrap() error { return e.cause }

// chatUpdate is an update, or what of one is of a single chat (apart), "" when nobody can
// tell which.
type chatUpdate struct {
	chat   string
	update tg.UpdateClass
}

// message is the number of the message it says or edits, in a chat whose messages are
// numbered with the account's own; 0 for anything else.
func (u chatUpdate) message() int {
	switch update := u.update.(type) {
	case *tg.UpdateNewMessage:
		return update.Message.GetID()
	case *tg.UpdateEditMessage:
		return update.Message.GetID()
	}
	return 0
}

// waiting is what a session knows of the updates held of a chat: which messages they say
// or edit (chatUpdate.message).
type waiting map[int]bool

func (w waiting) add(one chatUpdate) {
	if id := one.message(); id != 0 {
		w[id] = true
	}
}

// takeOrHold takes an update in, or what of it is of each chat, or holds it behind what is
// held of its chat. Whoever calls it holds session.taking.
func (m *Manager) takeOrHold(ctx context.Context, r *run, update tg.UpdateClass) error {
	if err := m.readHeld(ctx, r.session); err != nil {
		return err
	}
	var parts []chatUpdate
	if err := m.persist(ctx, "read of the chats an update is of", func(ctx context.Context) (err error) {
		parts, err = r.apart(ctx, update)
		return err
	}); err != nil {
		return err
	}
	for _, one := range parts {
		if one.chat != "" && r.holds(one.chat) {
			r.hold(one)
			continue
		}
		if err := m.takeIn(ctx, r, one); err != nil {
			return err
		}
	}
	return nil
}

// apart is an update by the chats it is of. Most are of the one they name. Messages deleted
// and voice notes heard in a direct chat or a basic group are numbers and no chat: each is
// of the chat that has the message, held or admitted, so that what is done to a message
// that waits comes after it.
func (r *run) apart(ctx context.Context, class tg.UpdateClass) ([]chatUpdate, error) {
	switch update := class.(type) {
	case *tg.UpdateDeleteMessages:
		return r.byChat(ctx, update.Messages, func(ids []int) tg.UpdateClass { return &tg.UpdateDeleteMessages{Messages: ids} })
	case *tg.UpdateReadMessagesContents:
		return r.byChat(ctx, update.Messages, func(ids []int) tg.UpdateClass {
			heard := &tg.UpdateReadMessagesContents{Messages: ids}
			if at, dated := update.GetDate(); dated {
				heard.SetDate(at)
			}
			return heard
		})
	case *tg.UpdateFolderPeers:
		var parts []chatUpdate
		for _, moved := range update.FolderPeers {
			parts = append(parts, chatUpdate{peerAddress(moved.Peer), &tg.UpdateFolderPeers{FolderPeers: []tg.FolderPeer{moved}}})
		}
		return parts, nil
	case *tg.UpdateMessagePoll:
		if _, named := update.GetPeer(); !named {
			at, _, err := r.holding(ctx, pollMedium(update.PollID))
			return []chatUpdate{{at.chat, update}}, err
		}
	}
	chat, _ := updateChat(class)
	return []chatUpdate{{chat, class}}, nil
}

// byChat gives the messages of each chat an update of their own, in the order they come.
func (r *run) byChat(ctx context.Context, ids []int, update func(ids []int) tg.UpdateClass) ([]chatUpdate, error) {
	var (
		chats []string
		of    = map[string][]int{}
	)
	for _, id := range ids {
		chat, err := r.chatOf(ctx, id)
		if err != nil {
			return nil, err
		}
		if of[chat] == nil {
			chats = append(chats, chat)
		}
		of[chat] = append(of[chat], id)
	}
	parts := make([]chatUpdate, len(chats))
	for i, chat := range chats {
		parts[i] = chatUpdate{chat, update(of[chat])}
	}
	return parts, nil
}

// holds answers whether something of a chat is held, by an earlier run or this one.
func (r *run) holds(chat string) bool {
	return r.session.held[chat] != nil || slices.ContainsFunc(r.held, func(one chatUpdate) bool { return one.chat == chat })
}

// heldOf is the chat a message numbered with the account's own is held of, "" when it is
// not.
func (r *run) heldOf(id int) string {
	for _, one := range r.held {
		if one.message() == id {
			return one.chat
		}
	}
	for chat, messages := range r.session.held {
		if messages[id] {
			return chat
		}
	}
	return ""
}

// hold has the run keep an update for when its chat is judged. That somebody types is
// nothing to say later.
func (r *run) hold(one chatUpdate) {
	switch one.update.(type) {
	case *tg.UpdateChatUserTyping, *tg.UpdateChannelUserTyping:
		return
	}
	r.held = append(r.held, one)
}

// writeHeld writes what the run holds, a row for each chat, with whom the run's updates
// name, and drops the row the run itself was held in.
func (r *run) writeHeld(ctx context.Context, tx *sql.Tx) error {
	if err := r.unhold(ctx, tx); err != nil {
		return err
	}
	var (
		chats []string
		batch = map[string]*tg.Updates{}
	)
	for _, one := range r.held {
		if batch[one.chat] == nil {
			batch[one.chat] = &tg.Updates{}
			for _, user := range r.users {
				batch[one.chat].Users = append(batch[one.chat].Users, user)
			}
			for _, chat := range r.chats {
				batch[one.chat].Chats = append(batch[one.chat].Chats, chat)
			}
			chats = append(chats, one.chat)
		}
		batch[one.chat].Updates = append(batch[one.chat].Updates, one.update)
	}
	for _, chat := range chats {
		var raw bin.Buffer
		if err := batch[chat].Encode(&raw); err != nil {
			return fmt.Errorf("hold what came of %s: %w", chat, err)
		}
		if _, err := tx.ExecContext(ctx, `
			insert into bridge_held (session, chat, updates, held_at) values ($1, $2, $3, $4)`,
			r.session.key().String(), chat, raw.Buf, r.m.now().UnixMilli()); err != nil {
			return fmt.Errorf("hold what came of %s: %w", chat, err)
		}
	}
	return nil
}

// unhold drops the row the run was held in, if it was.
func (r *run) unhold(ctx context.Context, tx *sql.Tx) error {
	if r.heldIn == 0 {
		return nil
	}
	_, err := tx.ExecContext(ctx, `delete from bridge_held where id = $1`, r.heldIn)
	return err
}

// readHeld reads what is held of which chats, once a process. Whoever calls it holds
// session.taking.
func (m *Manager) readHeld(ctx context.Context, session *Session) error {
	if session.held != nil {
		return nil
	}
	return m.persist(ctx, "read of the chats with something held", func(ctx context.Context) error {
		rows, err := m.store.DB.QueryContext(ctx, `select chat, updates from bridge_held where session = $1`, session.key().String())
		if err != nil {
			return err
		}
		defer rows.Close()
		held := map[string]waiting{}
		for rows.Next() {
			var (
				chat string
				raw  []byte
			)
			if err := rows.Scan(&chat, &raw); err != nil {
				return err
			}
			if held[chat] == nil {
				held[chat] = waiting{}
			}
			if batch, err := readUpdates(raw); err == nil { // else takeOneHeld says so
				for _, update := range batch.Updates {
					held[chat].add(chatUpdate{chat, update})
				}
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		session.held = held
		return nil
	})
}

// readUpdates reads the updates of a row.
func readUpdates(raw []byte) (*tg.Updates, error) {
	class, err := tg.DecodeUpdates(&bin.Buffer{Buf: raw})
	if err != nil {
		return nil, err
	}
	batch, ok := class.(*tg.Updates)
	if !ok {
		return nil, fmt.Errorf("a %s is no batch of updates", class.TypeName())
	}
	return batch, nil
}

// heldChats are the chats a session has something held of, the one that waits longest first.
func (s *Store) heldChats(ctx context.Context, session string) ([]string, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select chat from bridge_held where session = $1 group by chat order by min(id)`, session)
	if err != nil {
		return nil, fmt.Errorf("read the chats with something held: %w", err)
	}
	defer rows.Close()
	var chats []string
	for rows.Next() {
		var chat string
		if err := rows.Scan(&chat); err != nil {
			return nil, err
		}
		chats = append(chats, chat)
	}
	return chats, rows.Err()
}

// judges wakes whoever takes in what is held.
func (s *Session) judges() {
	select {
	case s.unjudged <- struct{}{}:
	default:
	}
}

// takeHeldIn takes in what the session holds, now, whenever more is held and whenever its
// rule changes, until ctx ends.
func (m *Manager) takeHeldIn(ctx context.Context, session *Session) {
	for tries := 0; ; {
		var again <-chan time.Time
		if err := m.takeAllHeld(ctx, session); err != nil {
			if ctx.Err() != nil {
				return
			}
			wait := min(time.Second<<min(tries, 10), HELD_RETRY_MAX)
			if held, flood := heldBack(err); flood {
				wait = max(wait, held)
			}
			tries++
			m.log.Warn("a chat is not judged yet, and what comes of it is held", "session", session.key(), "in", wait, "error", err)
			again = time.After(wait)
		} else {
			tries = 0
		}
		select {
		case <-ctx.Done():
			return
		case <-session.unjudged:
		case <-again:
		}
	}
}

// sweepHeld lets go of what was held past its session's window, at once and every
// STREAM_SWEEP, until ctx ends: of every session, whether or not it has a line, since one
// that has none takes nothing in. A session that is long busy holds up no other.
func (m *Manager) sweepHeld(ctx context.Context) {
	for {
		for _, session := range m.Sessions("") {
			if !session.sweeping.CompareAndSwap(false, true) {
				continue
			}
			go func() {
				defer session.sweeping.Store(false)
				if err := m.expireHeld(ctx, session); err != nil && ctx.Err() == nil {
					m.log.Error("dropping what was held past the window", "session", session.key(), "error", err)
				}
			}()
		}
		if sleep(ctx, STREAM_SWEEP) != nil {
			return
		}
	}
}

// expireHeld drops what a session holds since before its window, and says so in the same
// write, with a gap that names the chats.
func (m *Manager) expireHeld(ctx context.Context, session *Session) error {
	session.taking.Lock()
	defer session.taking.Unlock()
	key := session.key().String()
	terms, err := m.stream.terms(ctx, key)
	if err != nil {
		return err
	}
	cutoff := m.now().Add(-terms.window).UnixMilli()
	lost, err := m.store.heldBefore(ctx, key, cutoff)
	if err != nil || lost.count == 0 {
		return err
	}
	err = m.stream.Say(ctx, session, session.word("gap", lost.extra(gapWindow)), func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `delete from bridge_held where session = $1 and held_at < $2`, key, cutoff)
		return err
	})
	session.held = nil // read again as the store has it now: a write that failed may have landed
	if err != nil {
		return err
	}
	m.log.Error("updates waited past the window for their chat to be judged: dropped, and said with a gap",
		"session", session.key(), "updates", lost.count, "since", stamp(lost.from))
	return nil
}

// heldBefore is what is lost with the rows a session holds since before cutoff.
func (s *Store) heldBefore(ctx context.Context, session string, cutoff int64) (lost loss, err error) {
	rows, err := s.DB.QueryContext(ctx, `
		select chat, updates, held_at from bridge_held where session = $1 and held_at < $2 order by id`, session, cutoff)
	if err != nil {
		return lost, fmt.Errorf("read what is held past the window: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			chat   string
			raw    []byte
			heldAt int64
		)
		if err := rows.Scan(&chat, &raw, &heldAt); err != nil {
			return lost, err
		}
		updates := 1
		if batch, err := readUpdates(raw); err == nil {
			updates = len(batch.Updates)
		}
		lost.count += updates
		lost.span(time.UnixMilli(heldAt), time.UnixMilli(heldAt))
		lost.chat(chat)
	}
	return lost, rows.Err()
}

// takeAllHeld takes in what is held of every chat that can be judged, but for what is past
// the window: an error is that some cannot yet.
func (m *Manager) takeAllHeld(ctx context.Context, session *Session) error {
	if err := m.expireHeld(ctx, session); err != nil {
		return err
	}
	chats, err := m.store.heldChats(ctx, session.key().String())
	if err != nil {
		return err
	}
	var failed []error
	for _, chat := range chats {
		if err := m.takeHeld(ctx, session, chat); err != nil {
			failed = append(failed, err)
			if ctx.Err() != nil {
				break
			}
		}
	}
	return errors.Join(failed...)
}

// takeHeld takes in what is held of a chat, oldest first. Telegram is asked what the rule
// wants of it before anything else, and with the session's intake left alone.
func (m *Manager) takeHeld(ctx context.Context, session *Session, chat string) error {
	kind, name, members, err := m.newRun(session, nil, nil).chatFacts(ctx, chat)
	if err != nil {
		return err
	}
	if _, err := m.judgeChat(ctx, session, sighting{chat: chat, kind: kind, line: lineTraffic, name: name, members: members}); err != nil {
		return err
	}
	for more := true; more; {
		if more, err = m.takeOneHeld(ctx, session, chat); err != nil {
			return err
		}
	}
	return nil
}

// takeOneHeld takes in the oldest row held of a chat, as intake would have, and answers
// whether there was one.
func (m *Manager) takeOneHeld(ctx context.Context, session *Session, chat string) (bool, error) {
	session.taking.Lock()
	defer session.taking.Unlock()
	if err := m.readHeld(ctx, session); err != nil {
		return false, err
	}
	var (
		id  int64
		raw []byte
	)
	err := m.store.DB.QueryRowContext(ctx, `
		select id, updates from bridge_held where session = $1 and chat = $2 order by id limit 1`, session.key().String(), chat).Scan(&id, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		delete(session.held, chat)
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read what is held of %s: %w", chat, err)
	}
	batch, err := readUpdates(raw)
	if err != nil { // held by a version that knew another Telegram
		m.log.Error("what was held of a chat does not read: let go with a gap", "session", session.key(), "chat", chat, "error", err)
		r := m.newRun(session, nil, nil)
		r.heldIn = id
		lost := loss{from: m.now(), to: m.now(), count: 1}
		lost.chat(chat)
		return true, m.sayGap(ctx, session, gapIntake, lost, r.unhold)
	}
	r := m.newRun(session, batch.Users, batch.Chats)
	r.heldIn = id
	for _, update := range batch.Updates {
		if err := m.takeIn(ctx, r, chatUpdate{chat, update}); err != nil {
			return false, err
		}
		if len(r.held) > 0 {
			return false, &unread{chat: chat, cause: errUnjudged}
		}
	}
	return true, m.landRun(ctx, r)
}
