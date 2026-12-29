package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/gotd/td/tg"
)

// Telegram says a message's reactions as the whole set each time, and never what
// moved. So the bridge remembers who had what on each message, and says the
// difference: a line for each emoji somebody added, and for each one they took
// back.
//
// It says them with an update of their own (updateMessageReactions), or, outside the
// `-100` chats, with an edit of the message they are on; and a message the bridge missed
// comes with those it has by then. Whichever brings a set, it is one set, taken in once and
// in the session's order, that of the answer to a reaction the account sent among them: a
// set is the whole of it, so an older one taken in after a newer would undo it.
//
// An edit may bring no more than counts. One Telegram hides has the second its message was
// last touched, which is that of the reaction it comes for; one it shows, as any of a
// message its author edited, may have that of the author's edit.
//
// A chat of two needs no names: what the account chose is its own, and the rest is the
// other side's. In a group where many reacted, the set comes as counts with a few people
// named, and is read whole. Where even that cannot be had, those it does name are news, and
// nobody is said to have taken anything back: the ones it leaves out may only not be named.
// Nor is anybody but the account by the answer to a reaction it sent, which may come after
// the set somebody else's made since.

// REACTION_PAGES and REACTION_PAGE bound the read of a message's reactions.
const (
	REACTION_PAGES = 3
	REACTION_PAGE  = 100
)

// reactionSet is who has what on a message: by address, each one's emojis, a
// custom one as `custom:<id>`.
type reactionSet map[string][]string

// reacted is one person's emoji, and when.
type reacted struct {
	who   string
	emoji string
	at    int
}

// key names it among those of its message.
func (one reacted) key() string { return one.who + " " + one.emoji }

// customEmoji is how a reaction Telegram draws itself is named.
const customEmoji = "custom:"

// emojiOf is a reaction's name, "" for one that is no glyph (a payment).
func emojiOf(class tg.ReactionClass) string {
	switch reaction := class.(type) {
	case *tg.ReactionEmoji:
		return reaction.Emoticon
	case *tg.ReactionCustomEmoji:
		return customEmoji + strconv.FormatInt(reaction.DocumentID, 10)
	}
	return ""
}

// reactors are who has what in a set of chat's, and whether that is everybody in it: the
// people it names, and in a chat of two, Saved Messages among them, whoever it does not
// name, by what the account chose. One that leaves that out (`min`) tells only what both
// have.
func (r *run) reactors(chat string, set tg.MessageReactions) (named []reacted, whole bool) {
	has := func(who, emoji string) bool {
		return slices.ContainsFunc(named, func(one reacted) bool { return one.who == who && one.emoji == emoji })
	}
	for _, one := range set.RecentReactions {
		if emoji := emojiOf(one.Reaction); emoji != "" {
			named = append(named, reacted{who: peerAddress(one.PeerID), emoji: emoji, at: one.Date})
		}
	}
	own, counted := r.session.Address, 0
	for _, result := range set.Results {
		emoji := emojiOf(result.Reaction)
		if emoji == "" {
			continue
		}
		counted += result.Count
		if !positive(chat) {
			continue
		}
		if _, chosen := result.GetChosenOrder(); (chosen || result.Count > 1) && !has(own, emoji) {
			named = append(named, reacted{who: own, emoji: emoji})
		}
		if (result.Count > 1 || !set.Min && !has(own, emoji)) && !has(chat, emoji) {
			named = append(named, reacted{who: chat, emoji: emoji})
		}
	}
	return named, !set.Min && len(named) >= counted
}

// whoReacted is reactors, read from Telegram where the set does not say it whole.
func (r *run) whoReacted(ctx context.Context, at messageKey, set tg.MessageReactions) (named []reacted, whole bool, err error) {
	named, whole = r.reactors(at.chat, set)
	if !whole && set.CanSeeList {
		read, all, err := r.readReactors(ctx, at)
		if err != nil {
			return nil, false, err
		}
		if len(read) > 0 {
			return read, all, nil
		}
	}
	return named, whole, nil
}

// reactionsChanged takes in a message's reactions, told on their own.
func (r *run) reactionsChanged(ctx context.Context, at messageKey, set tg.MessageReactions) error {
	if ok, err := r.admits(ctx, lineTraffic, at.chat, r.m.now(), 0); !ok || err != nil {
		return err
	}
	return r.reactionsNow(ctx, at, set, 0)
}

// touched is when a message last moved with no edit of its author's, 0 when Telegram does not
// say.
func touched(msg *tg.Message) int {
	if !msg.EditHide {
		return 0
	}
	return msg.EditDate
}

// reactionsNow says what moved in the reactions of a message, which now has set. moved is
// when the message was last touched, which dates what the set does not, 0 when Telegram does
// not say.
func (r *run) reactionsNow(ctx context.Context, at messageKey, set tg.MessageReactions, moved int) error {
	was, err := r.reactionsOn(ctx, at)
	if err != nil || len(was) == 0 && len(set.Results) == 0 {
		return err
	}
	named, whole, err := r.whoReacted(ctx, at, set)
	if err != nil {
		return err
	}
	dated, err := r.datesOn(ctx, at)
	if err != nil {
		return err
	}
	f, err := r.factsOf(ctx, at.chat, r.m.now())
	if err != nil {
		return err
	}
	is := make(reactionSet)
	when := make(map[string]int)
	for _, one := range named {
		if !slices.Contains(is[one.who], one.emoji) {
			is[one.who] = append(is[one.who], one.emoji)
			when[one.key()] = one.at
		}
	}
	for who, emojis := range was {
		if whole && (who == r.session.Address || r.answered == 0) {
			continue
		}
		for _, emoji := range emojis {
			if !slices.Contains(is[who], emoji) {
				is[who] = append(is[who], emoji)
			}
		}
	}
	r.letGo(at.chat, f.kind, set, is)
	dates := make(map[string]int)
	maps.Copy(dates, dated)
	say := func(one reacted, action string) {
		undated := cmp.Or(one.at, moved) == 0
		one.at = saidAt(cmp.Or(one.at, moved, r.answered, int(r.m.now().Unix())), dated[one.key()], action)
		dates[one.key()] = one.at
		line := r.reactionLine(ctx, at, f, one, action)
		line.undated = undated
		r.message(line)
	}
	// Taken back before added: a consumer that keeps one reaction a person has reads
	// one emoji changed for another as that, and not as the person left with none.
	for _, who := range sortedKeys(was) {
		since := 0 // when they put another in its place, if they did
		for _, emoji := range is[who] {
			if !slices.Contains(was[who], emoji) {
				since = max(since, when[who+" "+emoji])
			}
		}
		for _, emoji := range was[who] {
			if !slices.Contains(is[who], emoji) {
				say(reacted{who, emoji, since}, "removed")
			}
		}
	}
	for _, who := range sortedKeys(is) {
		for _, emoji := range is[who] {
			if one := (reacted{who: who, emoji: emoji}); !slices.Contains(was[who], emoji) {
				one.at = when[one.key()]
				say(one, "added")
			}
		}
	}
	r.reacted(at, is, dates)
	return nil
}

// saidAt is the second a reaction made at one is said with, last being the one it was last
// said with, 0 for none. A line's id has the second alone, and one emoji may come, go and
// come again in it: put again, it is said past when it was taken back, and taken back no
// sooner than put.
func saidAt(at, last int, action string) int {
	if action == "added" {
		last++
	}
	return max(at, last)
}

// letGo logs that a set has reactions nobody can tell whose they are, by their number and
// the kind of chat, once for each chat since the bridge started. A channel's are counted by
// design, and are none.
func (r *run) letGo(chat string, kind chatKind, set tg.MessageReactions, is reactionSet) {
	counted, told := 0, 0
	for _, result := range set.Results {
		if emoji := emojiOf(result.Reaction); emoji != "" {
			have := 0
			for _, emojis := range is {
				if slices.Contains(emojis, emoji) {
					have++
				}
			}
			counted, told = counted+result.Count, told+min(have, result.Count)
		}
	}
	if told < counted && kind != chatChannel && !r.session.letGo[chat] {
		if r.session.letGo == nil {
			r.session.letGo = make(map[string]bool)
		}
		r.session.letGo[chat] = true
		r.m.log.Info("reactions are let go: Telegram does not say whose they are", "kind", kind, "counted", counted, "told", told, "min", set.Min, "can_see_list", set.CanSeeList)
	}
}

// reacted remembers who has what on a message from here on, and the second each was last
// said with, one taken back since among them.
func (r *run) reacted(at messageKey, set reactionSet, dates map[string]int) {
	if r.reactions == nil {
		r.reactions, r.dates = make(map[messageKey]reactionSet), make(map[messageKey]map[string]int)
	}
	r.reactions[at], r.dates[at] = set, dates
}

// reactionID is a reaction's external id: its message's, who, what and when.
func (s *Session) reactionID(at messageKey, one reacted, action string) string {
	id := fmt.Sprintf("%s/reaction/%s/%s/%d", s.messageID(at.chat, at.id), one.who, one.emoji, one.at)
	if action == "removed" {
		id += "/removed"
	}
	return id
}

// reactionLine is somebody adding an emoji to a message, or taking it back.
func (r *run) reactionLine(ctx context.Context, at messageKey, f facts, one reacted, action string) WebhookMessage {
	when := unix(one.at)
	content := reactionPart(one.emoji, action)
	content.ReMessageID = r.session.messageID(at.chat, at.id)
	line := WebhookMessage{
		ExternalID: r.session.reactionID(at, one, action), ConversationAddress: at.chat,
		Content: content, Timestamp: stamp(when),
	}
	r.author(ctx, &line, one.who)
	f.on(&line)
	switch {
	case one.who == r.session.Address:
		line.Status = sentStatus(when)
	case r.history:
		line.Status = map[string]any{"read": stamp(when)}
	}
	return line
}

// readReactors reads a message's reactions whole, answering whether it did. A read
// Telegram refuses answers what it has.
func (r *run) readReactors(ctx context.Context, at messageKey) (named []reacted, whole bool, err error) {
	api, err := r.session.api()
	if err != nil {
		return nil, false, nil
	}
	peer, err := r.session.peers.input(ctx, at.chat)
	if err != nil {
		if errors.Is(err, errUnknownPeer) {
			return nil, false, nil
		}
		return nil, false, err
	}
	offset := ""
	for range REACTION_PAGES {
		req := &tg.MessagesGetMessageReactionsListRequest{Peer: peer, ID: at.id, Limit: REACTION_PAGE}
		if offset != "" {
			req.SetOffset(offset)
		}
		var page *tg.MessagesMessageReactionsList
		under := r.under
		if under == nil {
			under = r.m.limited
		}
		if err := under(ctx, r.session, familyMembers, func(ctx context.Context) error {
			page, err = api.MessagesGetMessageReactionsList(ctx, req)
			return err
		}); err != nil {
			if ctx.Err() != nil {
				return nil, false, ctx.Err()
			}
			r.m.log.Warn("a message's reactions are not read whole", "session", r.session.key(), "chat", at.chat, "error", err)
			return named, false, nil
		}
		if err := r.session.peers.meet(ctx, page.Users, page.Chats); err != nil {
			return nil, false, err
		}
		r.name(page.Users, page.Chats)
		for _, one := range page.Reactions {
			if emoji := emojiOf(one.Reaction); emoji != "" {
				named = append(named, reacted{who: peerAddress(one.PeerID), emoji: emoji, at: one.Date})
			}
		}
		if offset = page.NextOffset; offset == "" {
			return named, true, nil
		}
	}
	return named, false, nil
}

// reactionsOn is who had what on a message as of this run.
func (r *run) reactionsOn(ctx context.Context, at messageKey) (reactionSet, error) {
	return r.setOn(ctx, tableReactions, at, func(up *run) map[messageKey]reactionSet { return up.reactions })
}

// datesOn is the second each reaction on a message was said with, by its key, as of this
// run: what its id has, which nothing else tells of one Telegram does not date.
func (r *run) datesOn(ctx context.Context, at messageKey) (dates map[string]int, err error) {
	for up := r; up != nil; up = up.parent {
		if dates, ok := up.dates[at]; ok {
			return dates, nil
		}
	}
	var raw string
	err = r.m.store.DB.QueryRowContext(ctx, `
		select dates from bridge_reactions where session = $1 and chat = $2 and id = $3`,
		r.session.key().String(), at.chat, at.id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) || err == nil && raw == "" {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read when a message was reacted to: %w", err)
	}
	return dates, json.Unmarshal([]byte(raw), &dates)
}

// writeDates keeps the second each reaction on a message was said with, over what was, or
// only when nothing was.
func writeDates(ctx context.Context, tx *sql.Tx, session string, at messageKey, dates map[string]int, over bool) error {
	_, err := tx.ExecContext(ctx, `
		update bridge_reactions set dates = $4 where session = $1 and chat = $2 and id = $3 and ($5 or dates = '')`,
		session, at.chat, at.id, string(encoded(dates)), over)
	return err
}

// The tables a set each is kept in: the reactions on a message, and the votes on a
// poll (polls.go).
const (
	tableReactions = "bridge_reactions"
	tableVotes     = "bridge_poll_votes"
)

// setOn is the set a message has in table as of this run, which holds those it changed
// in of.
func (r *run) setOn(ctx context.Context, table string, at messageKey, of func(*run) map[messageKey]reactionSet) (reactionSet, error) {
	for up := r; up != nil; up = up.parent {
		if set, ok := of(up)[at]; ok {
			return set, nil
		}
	}
	var raw string
	err := r.m.store.DB.QueryRowContext(ctx, `
		select who from `+table+` where session = $1 and chat = $2 and id = $3`,
		r.session.key().String(), at.chat, at.id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", table, err)
	}
	var set reactionSet
	return set, json.Unmarshal([]byte(raw), &set)
}

// writeSet keeps a message's set in table, over what was, or only when nothing was. One
// everybody took theirs back from is kept, as empty.
func writeSet(ctx context.Context, tx *sql.Tx, table, session string, at messageKey, set reactionSet, now time.Time, over bool) error {
	raw, err := json.Marshal(set)
	if err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `
		insert into `+table+` (session, chat, id, who, at) values ($1, $2, $3, $4, $5)
		on conflict (session, chat, id) do update set who = excluded.who, at = excluded.at where $6`,
		session, at.chat, at.id, string(raw), millis(now), over)
	return err
}

func sortedKeys[V any](of map[string]V) []string {
	keys := make([]string, 0, len(of))
	for key := range of {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	return keys
}
