package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/gotd/td/tg"
)

// History requests (API.md, History): a chat's history through the stream, from its
// newest message back to the request's since, its count or the chat's start. Each
// page goes out as history batches that name the request, and a history_done word
// ends it.
//
// Where a request stands is kept with each page, in the write that lands it, and
// its end with its word. So one a process stopped in the middle of goes on at the
// next start from the page after the last that landed. A session's requests wait out
// whatever flood Telegram answers.
//
// The history a pairing asks for (history_since) is served as requests too, which the
// bridge makes: one for each chat with traffic since then, once the chat list says which
// they are (askPast). They differ from a consumer's in four things. They bring nothing the
// index says was delivered (untold), and no files, as WhatsApp's pairing brings none; they
// come after every one of the consumer's; and they go no faster than the consumer reads
// (HISTORY_AHEAD), nor on while it is away.

const (
	// HISTORY_RETRY is the wait before a request whose page failed is taken up again.
	HISTORY_RETRY = time.Minute
	// HISTORY_AHEAD is how many items the stream may owe when a pairing's history adds a
	// page: a live message is read after what is owed, so it never waits for more than these
	// and the page.
	HISTORY_AHEAD = 4
)

var (
	// HISTORY_PACE is the wait between two pages of a session's requests.
	HISTORY_PACE = time.Second
	// HISTORY_AHEAD_WAIT is the wait before a consumer that is behind is looked at again.
	HISTORY_AHEAD_WAIT = 2 * time.Second
)

// The reasons a request ends for, history_done's reason.
const (
	doneSince = "since" // its since was reached
	doneStart = "start" // the chat's first message was
	doneCount = "count" // its count was
	// Telegram refuses the chat's history, or the rule refuses the chat by now:
	// nothing more of it is delivered.
	doneRefused = "refused"
)

// historyRequest is one request as it stands.
type historyRequest struct {
	id, chat string
	since    time.Time
	count    int // 0: no count
	// The message to read on before, 0 for the chat's newest; and how many were delivered.
	before, messages int
	pairing          bool // the session's pairing asked for it
}

// errInFlight is a request on a chat that already has one running.
var errInFlight = errors.New("a history request is running on this chat")

func startHistoryRequest(ctx context.Context, db execer, session string, req historyRequest, at time.Time) error {
	result, err := db.ExecContext(ctx, `
		insert into bridge_history_requests (session, chat, id, since_at, count, before_message, messages, started_at, pairing)
		values ($1, $2, $3, $4, $5, $6, 0, $7, $8) on conflict (session, chat) do nothing`,
		session, req.chat, req.id, millis(req.since), req.count, req.before, millis(at), req.pairing)
	if err != nil {
		return fmt.Errorf("keep the request: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return errors.Join(errInFlight, err)
	}
	return nil
}

// owePast keeps the history a pairing asked for, none for a zero since, in place of what
// the pairing before it asked for and is not served yet. It is asked for chat by chat once
// the chat list is read, which with no read on record is as the session connects.
func owePast(ctx context.Context, db execer, session string, since time.Time) error {
	if _, err := db.ExecContext(ctx, `delete from bridge_history_requests where session = $1 and pairing`, session); err != nil {
		return fmt.Errorf("let go of the history asked for before: %w", err)
	}
	return writeChatState(ctx, db, session, chatListKey, &chatState{HistorySince: millis(since)})
}

// askPast asks for the history a pairing is owed, since a time in milliseconds: a request
// for each chat of the list just read that has had traffic since and that the rule admits,
// the latest first, so what was said last is there first. newest is each chat on the list,
// and the message its history begins at: whatever is newer comes live.
func (m *Manager) askPast(ctx context.Context, r *run, states map[string]*chatState, newest map[string]int, since int64) {
	var chats []string
	for chat, state := range states {
		// The list's read keeps no time for a chat it could not judge (listed).
		if _, listed := newest[chat]; !listed || handsOutCodes(chat) || (state.LastAt > 0 && state.LastAt < since) {
			continue
		}
		// One that cannot be judged now either is judged as its turn comes.
		if admitted, err := m.admitsChat(ctx, r.session, chat); admitted || err != nil {
			chats = append(chats, chat)
		}
	}
	slices.SortFunc(chats, func(a, b string) int {
		return cmp.Or(cmp.Compare(states[b].LastAt, states[a].LastAt), cmp.Compare(a, b))
	})
	r.writes = append(r.writes, func(ctx context.Context, tx *sql.Tx) error {
		for i, chat := range chats {
			req := historyRequest{id: randomID(), chat: chat, since: fromMillis(since), before: newest[chat] + 1, pairing: true}
			at := m.now().Add(time.Duration(i) * time.Millisecond) // which is the order they are served in
			if err := startHistoryRequest(ctx, tx, r.session.key().String(), req, at); err != nil && !errors.Is(err, errInFlight) {
				return err
			}
		}
		return nil
	})
	r.then = append(r.then, r.session.asksHistory)
	m.log.Info("a pairing's history is asked for", "session", r.session.key(), "since", stamp(fromMillis(since)), "chats", len(chats))
}

// asksHistory wakes serveHistory for a request just made.
func (session *Session) asksHistory() {
	select {
	case session.asked <- struct{}{}:
	default:
	}
}

// historyRequests are the requests a session has running, the consumer's before a pairing's
// and the oldest first.
func (s *Store) historyRequests(ctx context.Context, session string) ([]historyRequest, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select id, chat, since_at, count, before_message, messages, pairing from bridge_history_requests
		where session = $1 order by pairing, started_at, chat`, session)
	if err != nil {
		return nil, fmt.Errorf("read the history requests: %w", err)
	}
	defer rows.Close()
	var running []historyRequest
	for rows.Next() {
		var (
			req   historyRequest
			since int64
		)
		if err := rows.Scan(&req.id, &req.chat, &since, &req.count, &req.before, &req.messages, &req.pairing); err != nil {
			return nil, err
		}
		req.since = fromMillis(since)
		running = append(running, req)
	}
	return running, rows.Err()
}

// handleHistoryRequest is POST /sessions/{session}/chats/{chat}/history
// {since, count}, one of them at least: it answers 202 {request} at once, and the
// messages and the history_done word follow on the stream. A chat the rule refuses
// is 409 outside_filter, one with a request running 409 in_flight {request}.
func (s *Server) handleHistoryRequest(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	var body struct {
		Since *time.Time `json:"since"`
		Count *int       `json:"count"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		badBody(w, fmt.Errorf("the request cannot be read: %w", err), nil)
		return
	}
	req := historyRequest{id: randomID()}
	if body.Since != nil {
		req.since = *body.Since
	}
	if body.Count != nil {
		if req.count = *body.Count; req.count <= 0 {
			apiError(w, http.StatusUnprocessableEntity, "invalid", "count is a number of messages, at least 1", nil)
			return
		}
	}
	if req.since.IsZero() && req.count == 0 {
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a history request names since, count or both", nil)
		return
	}
	if req.chat, ok = s.chatOf(w, r, session); !ok {
		return
	}
	manager := s.manager()
	admitted, err := manager.admitsChat(r.Context(), session, req.chat)
	if err != nil {
		ruleUnavailable(w, err, nil)
		return
	}
	if !admitted {
		apiError(w, http.StatusConflict, "outside_filter",
			fmt.Sprintf("%s is outside session %s's filter: watch it first", req.chat, session.key()), nil)
		return
	}
	defer session.asksHistory() // whatever the write answers: one that failed may have landed
	err = startHistoryRequest(r.Context(), manager.store.DB, session.key().String(), req, manager.now())
	if errors.Is(err, errInFlight) {
		running, err := manager.store.historyRequests(r.Context(), session.key().String())
		if err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		extra := map[string]any{}
		for _, other := range running { // none by now, when it ended meanwhile
			if other.chat == req.chat {
				extra["request"] = other.id
			}
		}
		apiError(w, http.StatusConflict, "in_flight", "a history request is running on "+req.chat+", a consumer's or its pairing's", extra)
		return
	}
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]string{"request": req.id})
}

// admitsChat judges a chat a consumer names, as its traffic would be, noting
// nothing of it.
func (m *Manager) admitsChat(ctx context.Context, session *Session, chat string) (bool, error) {
	kind, name, members, err := m.newRun(session, nil, nil).chatFacts(ctx, chat)
	if err != nil {
		return false, err
	}
	verdict, err := m.judgeChat(ctx, session, sighting{chat: chat, kind: kind, line: lineTraffic, name: name, members: members})
	return err == nil && verdict.admits(), err
}

// serveHistory serves a session's requests, now and whenever one is made, until ctx
// ends.
func (m *Manager) serveHistory(ctx context.Context, session *Session) {
	for {
		again := make(<-chan time.Time)
		if err := m.serveRequests(ctx, session); err != nil {
			if ctx.Err() != nil {
				return
			}
			m.log.Warn("a history request waits", "session", session.key(), "again_in", HISTORY_RETRY, "error", err)
			again = time.After(HISTORY_RETRY)
		}
		select {
		case <-ctx.Done():
			return
		case <-session.asked:
		case <-again:
		}
	}
}

// serveRequests serves a session's requests until none is left, or every one that is
// failed. The consumer's take turns, a page each. A pairing's have one when none of those
// did and the consumer is not behind: a page of the first, looked at anew after it, so that
// a chat is brought whole before the next. An error leaves a request where it was, for
// HISTORY_RETRY.
func (m *Manager) serveRequests(ctx context.Context, session *Session) error {
	type failure struct {
		err error
		at  time.Time
	}
	failed := make(map[string]failure)
	for {
		running, err := m.store.historyRequests(ctx, session.key().String())
		if err != nil {
			return err
		}
		served, behind := false, false
		for _, req := range running {
			if last, ok := failed[req.id]; ok && m.now().Sub(last.at) < HISTORY_RETRY {
				continue
			}
			if req.pairing {
				if served {
					break
				}
				if behind, err = m.stream.Behind(ctx, session.key().String(), HISTORY_AHEAD); err != nil {
					return err
				}
				if behind {
					break
				}
			}
			delete(failed, req.id)
			if err := m.serveRequest(ctx, session, req); err != nil {
				if ctx.Err() == nil {
					m.log.Warn("a page of a chat's history failed: again shortly", "session", session.key(), "chat", req.chat, "error", err)
				}
				failed[req.id] = failure{fmt.Errorf("history of %s: %w", req.chat, err), m.now()}
			}
			served = true
			if err := m.limits.wait(ctx, HISTORY_PACE); err != nil {
				return err
			}
			if req.pairing {
				break
			}
		}
		if behind {
			if err := m.limits.wait(ctx, HISTORY_AHEAD_WAIT); err != nil {
				return err
			}
		} else if !served {
			var errs []error
			for _, last := range failed {
				errs = append(errs, last.err)
			}
			return errors.Join(errs...)
		}
	}
}

// serveRequest delivers a request's next page, and its end when that is it. The
// chat is judged again with each: a consumer that stopped watching it wants no more.
func (m *Manager) serveRequest(ctx context.Context, session *Session, req historyRequest) error {
	admitted, err := m.admitsChat(ctx, session, req.chat)
	if err != nil {
		return err
	}
	if !admitted {
		return m.endRequest(ctx, m.newRun(session, nil, nil), req, doneRefused)
	}
	read, err := m.stretchBefore(ctx, session, req.chat, m.patient, req.before, HISTORY_PAGE, req.since)
	if err == nil && req.pairing {
		read.messages, err = m.untold(ctx, session, req.chat, read.messages)
	}
	var r *run
	reason := ""
	if err == nil {
		if reason = read.end; req.count > 0 {
			for i, msg := range read.messages {
				if _, said := msg.(*tg.Message); said {
					req.messages++
				}
				if req.messages == req.count {
					read.messages, reason = read.messages[:i+1], doneCount
					break
				}
			}
		} else {
			req.messages += saidIn(read.messages)
		}
		req.before = read.next
		r, err = m.past(ctx, session, req, m.patient, read)
	}
	if errors.Is(err, errUnknownPeer) || refusedForGood(err) {
		m.log.Warn("a chat's history is refused", "session", session.key(), "chat", req.chat, "error", err)
		return m.endRequest(ctx, m.newRun(session, nil, nil), req, doneRefused)
	}
	if err != nil {
		return err
	}
	if reason != "" {
		return m.endRequest(ctx, r, req, reason)
	}
	r.writes = append(r.writes, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			update bridge_history_requests set before_message = $1, messages = $2 where session = $3 and id = $4`,
			req.before, req.messages, session.key().String(), req.id)
		return err
	})
	return r.write(ctx, req.mark)
}

// untold is a page of a chat's messages, newest first, but for those its consumer was told
// already: live, unread and with their files, by a request of its own, or by the pairing
// before. Once is enough, as in a read-back (landReadBack).
func (m *Manager) untold(ctx context.Context, session *Session, chat string, page []tg.MessageClass) ([]tg.MessageClass, error) {
	if len(page) == 0 {
		return nil, nil
	}
	said, err := m.store.saidBetween(ctx, session.key().String(), chat, page[len(page)-1].GetID(), page[0].GetID())
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(page, func(msg tg.MessageClass) bool { return said[msg.GetID()] }), nil
}

func saidIn(messages []tg.MessageClass) int {
	return len(slices.DeleteFunc(slices.Clone(messages), func(msg tg.MessageClass) bool {
		_, said := msg.(*tg.Message)
		return !said
	}))
}

// mark names the request on a batch of the chat's lines. Whom they introduce is
// said as ever, on batches of its own.
func (req historyRequest) mark(batch *WebhookBatch) {
	if len(batch.Contacts) == 0 {
		batch.History, batch.Request = true, req.id
	}
}

// endRequest writes a request's last lines, its history_done word, and lets it go.
func (m *Manager) endRequest(ctx context.Context, r *run, req historyRequest, reason string) error {
	r.say(r.session.word("history_done", map[string]any{
		"request": req.id, "chat": req.chat, "messages": req.messages, "reason": reason,
	}))
	r.writes = append(r.writes, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `delete from bridge_history_requests where session = $1 and id = $2`,
			r.session.key().String(), req.id)
		return err
	})
	if err := r.write(ctx, req.mark); err != nil {
		return err
	}
	m.log.Info("a history request ended", "session", r.session.key(), "chat", req.chat, "messages", req.messages, "reason", reason)
	return nil
}
