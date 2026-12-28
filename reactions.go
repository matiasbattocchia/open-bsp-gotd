package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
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
// Where many reacted, the set comes as counts with a few people named, and is read
// whole. Where even that cannot be had, those it does name are news, and nobody is
// said to have taken anything back: the ones it leaves out may only not be named.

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

// reactors are the people a set names, and whether that is everybody in it.
func (r *run) reactors(set tg.MessageReactions) (named []reacted, whole bool) {
	counted, people := 0, 0
	for _, result := range set.Results {
		if emojiOf(result.Reaction) != "" {
			counted += result.Count
		}
	}
	for _, one := range set.RecentReactions {
		if emoji := emojiOf(one.Reaction); emoji != "" {
			named = append(named, reacted{who: peerAddress(one.PeerID), emoji: emoji, at: one.Date})
			people++
		}
	}
	// in a direct chat, and on tags, the set says which are the account's own and
	// names nobody
	if set.ReactionsAsTags && len(named) == 0 {
		for _, result := range set.Results {
			if emoji := emojiOf(result.Reaction); emoji != "" {
				named = append(named, reacted{who: r.session.Address, emoji: emoji})
			}
		}
		return named, true
	}
	return named, !set.Min && people >= counted
}

// reactionsChanged says what moved in a message's reactions.
func (r *run) reactionsChanged(ctx context.Context, chat string, id int, set tg.MessageReactions) error {
	if ok, err := r.admits(ctx, lineTraffic, chat, r.m.now(), 0); !ok || err != nil {
		return err
	}
	at := messageKey{chat, id}
	named, whole := r.reactors(set)
	if !whole && set.CanSeeList {
		read, all, err := r.readReactors(ctx, at)
		if err != nil {
			return err
		}
		if len(read) > 0 {
			named, whole = read, all
		}
	}
	was, err := r.reactionsOn(ctx, at)
	if err != nil {
		return err
	}
	f, err := r.factsOf(ctx, chat, r.m.now())
	if err != nil {
		return err
	}
	is := make(reactionSet)
	when := make(map[string]int)
	for _, one := range named {
		if !slices.Contains(is[one.who], one.emoji) {
			is[one.who] = append(is[one.who], one.emoji)
			when[one.who+" "+one.emoji] = one.at
		}
	}
	if !whole {
		for who, emojis := range was {
			for _, emoji := range emojis {
				if !slices.Contains(is[who], emoji) {
					is[who] = append(is[who], emoji)
				}
			}
		}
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
				r.message(r.reactionLine(ctx, at, f, reacted{who, emoji, since}, "removed"))
			}
		}
	}
	for _, who := range sortedKeys(is) {
		for _, emoji := range is[who] {
			if !slices.Contains(was[who], emoji) {
				r.message(r.reactionLine(ctx, at, f, reacted{who, emoji, when[who+" "+emoji]}, "added"))
			}
		}
	}
	r.reacted(at, is)
	return nil
}

// reacted remembers who has what on a message from here on.
func (r *run) reacted(at messageKey, set reactionSet) {
	if r.reactions == nil {
		r.reactions = make(map[messageKey]reactionSet)
	}
	r.reactions[at] = set
}

// reactionID is a reaction's external id: its message's, who, what and when.
func (s *Session) reactionID(at messageKey, one reacted, action string) string {
	id := fmt.Sprintf("%s/reaction/%s/%s/%d", s.messageID(at.chat, at.id), one.who, one.emoji, one.at)
	if action == "removed" {
		id += "/removed"
	}
	return id
}

// reactionLine is somebody adding an emoji to a message, or taking it back: now,
// when Telegram does not say when.
func (r *run) reactionLine(ctx context.Context, at messageKey, f facts, one reacted, action string) WebhookMessage {
	undated := one.at == 0
	if undated {
		one.at = int(r.m.now().Unix())
	}
	when := unix(one.at)
	content := reactionPart(one.emoji, action)
	content.ReMessageID = r.session.messageID(at.chat, at.id)
	line := WebhookMessage{
		ExternalID: r.session.reactionID(at, one, action), ConversationAddress: at.chat,
		Content: content, Timestamp: stamp(when), undated: undated,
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

// writeSet keeps a message's set in table, over what was, or only when nothing was.
func writeSet(ctx context.Context, tx *sql.Tx, table, session string, at messageKey, set reactionSet, now time.Time, over bool) error {
	if len(set) == 0 {
		_, err := tx.ExecContext(ctx, `
			delete from `+table+` where session = $1 and chat = $2 and id = $3`, session, at.chat, at.id)
		return err
	}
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
