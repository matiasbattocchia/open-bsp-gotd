package main

import (
	"cmp"
	"context"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/gotd/td/tg"
)

// A chat's history (API.md, History). Telegram's server keeps it whole, and serves
// it a page at a time from any message back, so the bridge answers a consumer's
// page itself (history.read: "page"), and serves a request through the stream from
// the same pages (historyrequest.go).
//
// A message of the past is the line it would have been live, under `history: true`,
// with what only the past says: a status on each, and the reactions it carries,
// each as its own line. A service message is its room line.

// HISTORY_PAGE is how many messages Telegram answers a call at most.
const HISTORY_PAGE = 100

// stretch is a run of a chat's history as Telegram answered it, newest first.
type stretch struct {
	messages []tg.MessageClass
	users    []tg.UserClass
	chats    []tg.ChatClass
	// The message to go on before, and why there is nothing more to read, "" while
	// there may be.
	next int
	end  string
}

// stretchBefore reads at most most messages of a chat before one (its newest ones,
// for none), back to since when it is set.
func (m *Manager) stretchBefore(
	ctx context.Context, session *Session, chat string, under calls, before, most int, since time.Time,
) (*stretch, error) {
	read := &stretch{next: before}
	for len(read.messages) < most {
		page, err := m.history(ctx, session, chat, under, tg.MessagesGetHistoryRequest{
			OffsetID: read.next, Limit: min(most-len(read.messages), HISTORY_PAGE),
		})
		if err != nil {
			return nil, err
		}
		found := slices.Clone(page.GetMessages())
		slices.SortFunc(found, func(a, b tg.MessageClass) int { return b.GetID() - a.GetID() })
		moved := false
		for _, msg := range found {
			if read.next != 0 && msg.GetID() >= read.next {
				continue
			}
			if dated, ok := msg.(interface{ GetDate() int }); ok && !since.IsZero() && unix(dated.GetDate()).Before(since) {
				read.end = doneSince
				break
			}
			read.messages, read.next, moved = append(read.messages, msg), msg.GetID(), true
		}
		read.users, read.chats = append(read.users, page.GetUsers()...), append(read.chats, page.GetChats()...)
		if !moved && read.end == "" { // only an empty page says the chat starts there: Telegram answers short ones
			read.end = doneStart
		}
		if read.end != "" {
			break
		}
	}
	return read, session.peers.meet(ctx, read.users, read.chats)
}

// past converts messages of a chat's history, newest first as they were read, into
// a run of their lines, oldest first, for the request that asked for them, one with no
// id for a page. The caller judged the chat.
func (m *Manager) past(ctx context.Context, session *Session, req historyRequest, under calls, read *stretch) (*run, error) {
	r := m.newRun(session, read.users, read.chats)
	r.history, r.request, r.under, r.fileless = true, req.id, under, req.pairing
	if len(read.messages) > 0 {
		seen, err := m.seenThrough(ctx, session, req.chat, under)
		if err != nil {
			return nil, err
		}
		r.seen = seen
	}
	for _, msg := range slices.Backward(read.messages) {
		if err := m.takeIn(ctx, r, chatUpdate{req.chat, &tg.UpdateNewChannelMessage{Message: msg}}); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// seenThrough is the account's newest message the other side of a chat has read, 0
// when Telegram does not say.
func (m *Manager) seenThrough(ctx context.Context, session *Session, chat string, under calls) (int, error) {
	api, err := session.api()
	if err != nil {
		return 0, err
	}
	peer, err := session.peers.input(ctx, chat)
	if err != nil {
		return 0, err
	}
	var answer *tg.MessagesPeerDialogs
	if err := under(ctx, session, familyChats, func(ctx context.Context) (err error) {
		answer, err = api.MessagesGetPeerDialogs(ctx, []tg.InputDialogPeerClass{&tg.InputDialogPeer{Peer: peer}})
		return err
	}); refusedForGood(err) {
		return 0, nil // its messages are sent, as far as the account is told
	} else if err != nil {
		return 0, err
	}
	for _, class := range answer.Dialogs {
		if dialog, ok := class.(*tg.Dialog); ok && peerAddress(dialog.Peer) == chat {
			return dialog.ReadOutboxMaxID, nil
		}
	}
	return 0, nil
}

// pastStatus is a message of the past's status. What came in is read: it is news to
// nobody. What the account sent is as far as the other side has read.
func (r *run) pastStatus(own bool, id int, at time.Time) map[string]any {
	if own && id > r.seen {
		return sentStatus(at)
	}
	return map[string]any{"read": stamp(at)}
}

// carried are the reactions a message of the past carries, each as the line it was
// live.
func (r *run) carried(ctx context.Context, msg *tg.Message) error {
	set, reacted := msg.GetReactions()
	if !reacted {
		return nil
	}
	at := messageKey{peerAddress(msg.PeerID), msg.ID}
	named, _, err := r.whoReacted(ctx, at, set)
	if err != nil {
		return err
	}
	known, err := r.reactionsOn(ctx, at)
	if err != nil {
		return err
	}
	dated, err := r.datesOn(ctx, at)
	if err != nil {
		return err
	}
	f, err := r.factsOf(ctx, at.chat, unix(msg.Date))
	if err != nil {
		return err
	}
	is, dates := make(reactionSet), make(map[string]int)
	for _, one := range named {
		if slices.Contains(is[one.who], one.emoji) {
			continue
		}
		is[one.who] = append(is[one.who], one.emoji)
		if slices.Contains(known[one.who], one.emoji) { // under the id it was said with
			one.at = cmp.Or(dated[one.key()], one.at)
		}
		one.at = cmp.Or(one.at, msg.Date)
		dates[one.key()] = one.at
		r.message(r.reactionLine(ctx, at, f, one, "added"))
	}
	if known == nil && len(is) > 0 {
		r.reacted(at, is, dates)
	}
	return nil
}

// handleHistoryPage is GET /sessions/{session}/chats/{chat}/messages: a page of the
// chat's history, from its newest message back to since, or to its start. It is
// answered whatever the session's rule says of the chat, and nothing of it is kept
// but where its media are.
func (s *Server) handleHistoryPage(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	after, limit, ok := pageOf(w, r)
	if !ok {
		return
	}
	before := 0
	if after != "" {
		id, err := strconv.Atoi(after)
		if err != nil || id <= 0 {
			apiError(w, http.StatusBadRequest, "", "a cursor is the next_cursor a page answered", nil)
			return
		}
		before = id
	}
	var since time.Time
	if raw := r.URL.Query().Get("since"); raw != "" {
		at, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			apiError(w, http.StatusBadRequest, "", fmt.Sprintf("since %q is no RFC 3339 time", raw), nil)
			return
		}
		since = at
	}
	chat, ok := s.chatOf(w, r, session)
	if !ok {
		return
	}
	manager := s.manager()
	read, err := manager.stretchBefore(r.Context(), session, chat, manager.limited, before, limit, since)
	if err != nil {
		chatRefused(w, chat, err)
		return
	}
	lines, err := manager.past(r.Context(), session, historyRequest{chat: chat}, manager.limited, read)
	if err != nil {
		chatRefused(w, chat, err)
		return
	}
	batch := WebhookBatch{
		Session: session.key().String(), OrganizationAddress: session.Address, History: true,
		Messages: []WebhookMessage{},
	}
	var media []StreamMedium
	for _, item := range lines.items {
		if item.word == nil {
			item.put(&batch)
			media = append(media, item.media...)
		}
	}
	if err := manager.stream.KeepMedia(r.Context(), session.key().String(), media); err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	var next *string
	if read.end == "" {
		next = cursorOf(strconv.Itoa(read.next))
	}
	writeJSON(w, map[string]any{"batch": batch, "next_cursor": next})
}
