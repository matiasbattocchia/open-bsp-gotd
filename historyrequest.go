package main

import (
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
// next start from the page after the last that landed. A session's requests take
// turns, a page each, and wait out whatever flood Telegram answers.

const (
	// HISTORY_RETRY is the wait before a request whose page failed is taken up again.
	HISTORY_RETRY = time.Minute
)

// HISTORY_PACE is the wait between two pages of a session's requests.
var HISTORY_PACE = time.Second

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
	// The oldest message read, 0 before the first page; and how many were delivered.
	before, messages int
}

// errInFlight is a request on a chat that already has one running.
var errInFlight = errors.New("a history request is running on this chat")

func (s *Store) startHistoryRequest(ctx context.Context, session string, req historyRequest) error {
	result, err := s.DB.ExecContext(ctx, `
		insert into bridge_history_requests (session, chat, id, since_at, count, before_message, messages, started_at)
		values ($1, $2, $3, $4, $5, 0, 0, $6) on conflict (session, chat) do nothing`,
		session, req.chat, req.id, millis(req.since), req.count, millis(s.now()))
	if err != nil {
		return fmt.Errorf("keep the request: %w", err)
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return errors.Join(errInFlight, err)
	}
	return nil
}

// historyRequests are the requests a session has running, the oldest first.
func (s *Store) historyRequests(ctx context.Context, session string) ([]historyRequest, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select id, chat, since_at, count, before_message, messages from bridge_history_requests
		where session = $1 order by started_at, chat`, session)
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
		if err := rows.Scan(&req.id, &req.chat, &since, &req.count, &req.before, &req.messages); err != nil {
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
// is 409 outside_filter, one with a request running 409 in_flight.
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
		apiError(w, http.StatusBadRequest, "", "the request cannot be read: "+err.Error(), nil)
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
		ruleUnavailable(w, err)
		return
	}
	if !admitted {
		apiError(w, http.StatusConflict, "outside_filter",
			fmt.Sprintf("%s is outside session %s's filter: watch it first", req.chat, session.key()), nil)
		return
	}
	err = manager.store.startHistoryRequest(r.Context(), session.key().String(), req)
	if errors.Is(err, errInFlight) {
		apiError(w, http.StatusConflict, "in_flight", "a history request is running on "+req.chat, nil)
		return
	}
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	select {
	case session.asked <- struct{}{}:
	default:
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

// serveRequests gives each of a session's requests a page in turn until none is
// left, or every one of them failed: an error leaves a request where it was.
func (m *Manager) serveRequests(ctx context.Context, session *Session) error {
	failed := make(map[string]error)
	for {
		running, err := m.store.historyRequests(ctx, session.key().String())
		if err != nil {
			return err
		}
		turns := 0
		for _, req := range running {
			if failed[req.id] != nil {
				continue
			}
			if err := m.serveRequest(ctx, session, req); err != nil {
				failed[req.id] = fmt.Errorf("history of %s: %w", req.chat, err)
			}
			turns++
			if err := m.limits.wait(ctx, HISTORY_PACE); err != nil {
				return err
			}
		}
		if turns == 0 {
			var errs []error
			for _, err := range failed {
				errs = append(errs, err)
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
		r, err = m.past(ctx, session, req.chat, req.id, m.patient, read)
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
