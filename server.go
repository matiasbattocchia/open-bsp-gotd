package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/gotd/td/rpc"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tgerr"
)

// Server answers the bridge's consumers: API.md, contract 2.5, bearer
// BRIDGE_TOKEN on every call.
type Server struct {
	cfg *Config
	log *slog.Logger

	// The sessions, once this process holds the store (One process per store,
	// API.md). Until then every call answers 503 standby: another process may be
	// running them, and two clients on one auth key revoke it.
	held atomic.Pointer[Manager]

	// The keyed dispatches this process is sending (dispatches.go).
	keys dispatchKeys
}

func NewServer(cfg *Config, log *slog.Logger) *Server {
	return &Server{cfg: cfg, log: log}
}

// hold gives the server the sessions of a store this process holds: the bridge
// serves from here on.
func (s *Server) hold(manager *Manager) {
	s.held.Store(manager)
}

// manager is what holds the sessions; auth lets no call through before it is
// there.
func (s *Server) manager() *Manager {
	return s.held.Load()
}

// routes is the whole HTTP surface, every route of API.md. A route this build
// does not serve answers 501 naming the capability that will declare it.
//
// A route under a session, /sessions/{session}/<leaf>, overlaps
// /sessions/pending/{id} on the path "/sessions/pending/<leaf>", and the mux
// refuses two patterns neither of which is the more specific. So the session's
// routes are one family with a mux of their own, reached through a single
// pattern that every pairing route is more specific than.
func (s *Server) routes() http.Handler {
	session := http.NewServeMux()
	for pattern, handler := range map[string]http.HandlerFunc{
		"POST /sessions/{session}/pull":      s.handlePull,
		"POST /sessions/{session}/start":     s.handleStart,
		"GET /sessions/{session}/filter":     s.handleFilter,
		"PUT /sessions/{session}/filter":     s.handleWriteFilter,
		"GET /sessions/{session}/media/{id}": s.handleMedium,
		"POST /sessions/{session}/dispatch":  s.handleDispatch,

		"GET /sessions/{session}/people/{peer}":           s.handlePerson,
		"GET /sessions/{session}/people/{peer}/picture":   s.handlePersonPicture,
		"GET /sessions/{session}/contacts":                s.handleContacts,
		"GET /sessions/{session}/chats":                   s.handleChatList,
		"POST /sessions/{session}/chats":                  s.handleChatCreate,
		"POST /sessions/{session}/chats/join":             s.handleChatJoin,
		"GET /sessions/{session}/chats/{chat}":            s.handleChat,
		"GET /sessions/{session}/chats/{chat}/picture":    s.handleChatPicture,
		"PATCH /sessions/{session}/chats/{chat}":          s.handleChatRename,
		"DELETE /sessions/{session}/chats/{chat}":         s.handleChatLeave,
		"GET /sessions/{session}/chats/{chat}/members":    s.handleMembers,
		"POST /sessions/{session}/chats/{chat}/members":   s.handleChatAdd,
		"DELETE /sessions/{session}/chats/{chat}/members": s.handleChatRemove,
		"GET /sessions/{session}/chats/{chat}/messages":   s.handleHistoryPage,
		"POST /sessions/{session}/chats/{chat}/history":   s.handleHistoryRequest,
	} {
		session.HandleFunc(pattern, s.auth(handler))
	}

	mux := http.NewServeMux()
	for pattern, handler := range map[string]http.HandlerFunc{
		"GET /capabilities":           s.handleCapabilities,
		"GET /sessions":               s.handleSessions,
		"GET /sessions/{session}":     s.handleSession,
		"PATCH /sessions/{session}":   s.handleSessionUpdate,
		"POST /sessions":              s.handleCreateSession,
		"POST /sessions/import":       s.handleImport,
		"GET /sessions/pending/{id}":  s.handlePendingState,
		"POST /sessions/pending/{id}": s.handlePairingStep,
		"DELETE /sessions/{session}":  s.handleLogout,
	} {
		mux.HandleFunc(pattern, s.auth(handler))
	}
	mux.Handle("/sessions/{session}/{leaf...}", s.answering(session))
	return withContract(s.answering(mux))
}

// answering is mux, which refuses a route it does not have as every call is refused:
// behind the bearer, and in JSON.
func (s *Server) answering(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refuses, pattern := mux.Handler(r)
		if pattern != "" {
			mux.ServeHTTP(w, r)
			return
		}
		s.auth(func(w http.ResponseWriter, r *http.Request) {
			said := muxRefusal{header: http.Header{}}
			refuses.ServeHTTP(&said, r)
			if said.status != http.StatusMethodNotAllowed {
				apiError(w, http.StatusNotFound, "", "the bridge has no route "+r.URL.Path, nil)
				return
			}
			w.Header().Set("Allow", said.header.Get("Allow"))
			apiError(w, said.status, "", r.Method+" is not for this route, which takes "+said.header.Get("Allow"), nil)
		})(w, r)
	})
}

// muxRefusal takes a mux's own answer, for its status and the methods it names.
type muxRefusal struct {
	header http.Header
	status int
}

func (r *muxRefusal) Header() http.Header         { return r.header }
func (r *muxRefusal) WriteHeader(status int)      { r.status = status }
func (r *muxRefusal) Write(b []byte) (int, error) { return len(b), nil }

// auth guards every route: a panic answers 500 rather than a dropped
// connection; a bearer other than BRIDGE_TOKEN answers 401; and while the bridge
// starts, or another process holds the store, every call answers 503 standby.
func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec == http.ErrAbortHandler {
				panic(rec) // an answer cut short on purpose
			} else if rec != nil {
				s.log.Error("panic", "route", r.Pattern, "panic", rec, "stack", string(debug.Stack()))
				apiError(w, http.StatusInternalServerError, "", fmt.Sprintf("panic: %v", rec), nil)
			}
		}()
		if !bearerMatches(r.Header.Get("Authorization"), s.cfg.BridgeToken) {
			apiError(w, http.StatusUnauthorized, "unauthorized", "unauthorized", nil)
			return
		}
		if s.held.Load() == nil {
			apiError(w, http.StatusServiceUnavailable, "standby",
				"this process does not serve yet: it is starting, or another one holds the store", nil)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, BODY_MAX)
		next(w, r)
	}
}

// bearerMatches compares the Authorization header with the bridge's token in
// constant time: both are hashed first, so neither the length nor any prefix of
// the token shows in how long a refusal takes.
func bearerMatches(header, token string) bool {
	got := sha256.Sum256([]byte(header))
	want := sha256.Sum256([]byte("Bearer " + token))
	return subtle.ConstantTimeCompare(got[:], want[:]) == 1
}

// SHUTDOWN_WAIT is how long the calls running when the process stops have to end. A read
// of a stream that waits for an item ends at once (Stream.Read).
var SHUTDOWN_WAIT = 10 * time.Second

// Serve answers on the configured address until ctx ends, then stops taking calls and
// lets those in flight finish, for at most SHUTDOWN_WAIT.
func (s *Server) Serve(ctx context.Context) error {
	ln, err := listen(s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), SHUTDOWN_WAIT)
		defer cancel()
		stopped <- server.Shutdown(shutdown)
	}()
	s.log.Info("listening", "addr", s.cfg.ListenAddr)
	if err := server.Serve(ln); err != http.ErrServerClosed {
		return err
	}
	if err := <-stopped; errors.Is(err, context.DeadlineExceeded) {
		s.log.Warn("calls still running are cut", "after", SHUTDOWN_WAIT)
	} else if err != nil {
		return err
	}
	return nil
}

// resolve answers the session a route names, `<address>@<owner>`, whatever its
// state: its stream, its rule and its window need no keys. ok is false once the
// 404 of one the bridge does not hold is written.
func (s *Server) resolve(w http.ResponseWriter, r *http.Request) (*Session, bool) {
	ref := r.PathValue("session")
	key, _ := parseSessionKey(ref)
	session := s.manager().Get(key)
	if session == nil {
		s.unknownSession(w, r, ref)
		return nil, false
	}
	return session, true
}

// callRefused answers a call the bridge could not make of Telegram, by why: no
// link, keys that do not open, a rate, nobody the account can address, or what
// Telegram said. What clears on its own is 503, for the consumer to try again: the
// link, or, with the link up, no answer or Telegram saying it is busy (link.whose);
// anything else is 422, since the same call fails the same way.
func callRefused(w http.ResponseWriter, err error) {
	refuse(w, err, nil)
}

// refuse is callRefused with more in its answer.
func refuse(w http.ResponseWriter, err error, extra map[string]any) {
	var lost *unconfirmed
	switch {
	case errors.As(err, &lost): // whatever extra says of nothing having been sent
		extra = maps.Clone(extra)
		delete(extra, "sent")
		apiError(w, http.StatusGatewayTimeout, "unconfirmed", err.Error(), extra)
	case errors.Is(err, errKeysUnavailable):
		apiError(w, http.StatusServiceUnavailable, "keys_unavailable", err.Error(), extra)
	case errors.Is(err, errNotConnected), telegram.IsAuthLost(err):
		apiError(w, http.StatusServiceUnavailable, "not_connected", err.Error(), extra)
	case errors.Is(err, errUnjudged):
		ruleUnavailable(w, err, extra)
	case errors.Is(err, errUnknownPeer), errors.Is(err, errNobody):
		apiError(w, http.StatusNotFound, "unknown_peer", err.Error(), extra)
	case limitedAnswer(w, err, extra):
	case telegram.IsFrozen(err):
		frozen(w, extra)
	case refusedForGood(err):
		apiError(w, http.StatusUnprocessableEntity, "refused", err.Error(), extra)
	case errors.Is(err, errUpstream):
		apiError(w, http.StatusServiceUnavailable, "upstream", err.Error(), extra)
	default: // the bridge's own store
		apiError(w, http.StatusServiceUnavailable, "", err.Error(), extra)
	}
}

// transient is whether a call failed for what clears by itself: a line cut or too slow,
// or Telegram too busy to answer.
func transient(err error) bool {
	var network net.Error
	if said, ok := tgerr.As(err); ok {
		return said.Code >= 500 || said.Code < 0
	}
	return errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.As(err, &network) ||
		errors.Is(err, rpc.ErrEngineClosed) || errors.Is(err, rpc.ErrResultLost)
}

// keysOpen answers whether the session's keys open, or writes the refusal of one whose
// keys do not: nothing of a locked session's chats is read.
func (s *Server) keysOpen(w http.ResponseWriter, session *Session) bool {
	if session.link.locked.Load() {
		callRefused(w, errKeysUnavailable)
		return false
	}
	return true
}

// refusedForGood is whether Telegram answered a call with a refusal of its own,
// which the same call meets again. Its 500s, and the negative codes a data center
// too busy to answer gives, clear by themselves.
func refusedForGood(err error) bool {
	var limited *rateLimited // which wraps what Telegram said, a 420
	refused, ok := tgerr.As(err)
	return ok && refused.Code >= 400 && refused.Code < 500 && !errors.As(err, &limited) && !telegram.IsAuthLost(err)
}

// handleLogout logs a session out and forgets it; with ?logout=false, it releases
// it to another holder instead. One Telegram ended is forgotten, its keys with it.
func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	keep := r.URL.Query().Get("logout") == "false"
	key, _ := parseSessionKey(r.PathValue("session"))
	if s.manager().settle(r.Context(), key); s.manager().Get(key) == nil {
		switch err := s.manager().Discard(context.WithoutCancel(r.Context()), key, keep); {
		case err == nil:
			writeJSON(w, map[string]any{})
			return
		case errors.Is(err, errKeysUnavailable):
			callRefused(w, err)
			return
		case !errors.Is(err, errSessionGone):
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
	}
	if keep {
		s.handleRelease(w, r)
		return
	}
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	if err := s.manager().Logout(r.Context(), session); err != nil {
		callRefused(w, err)
		return
	}
	writeJSON(w, map[string]any{})
}

// pullRequest is a read of a session's stream. After is the cursor the last read
// answered, which acknowledges everything through it; empty, or one its stream
// never handed out, nothing, and the read starts at the oldest item still owed. Wait is
// how many seconds to wait for an item when none is owed: absent, STREAM_WAIT, which is
// also the most; 0 answers at once. Limit is how many items to answer at most.
type pullRequest struct {
	After string   `json:"after"`
	Wait  *float64 `json:"wait"`
	Limit int      `json:"limit"`
}

// pullAnswer is what a read answers, and what a push posts (push.go): the session's
// name, the items, oldest first, and the cursor to send as the next read's after, the
// last item's, or after itself when there was none. FilterRevision is the session's
// rule's revision as stored now, null with no rule.
type pullAnswer struct {
	Session        string       `json:"session"`
	Items          []StreamItem `json:"items"`
	Cursor         string       `json:"cursor"`
	FilterRevision *string      `json:"filter_revision"`
}

// pulled reads the stream of key past after (Stream.Read), waiting until done at most,
// and answers what its consumer is told, whoever started the conversation.
func (m *Manager) pulled(done context.Context, key, after string, limit int, wait time.Duration) (pullAnswer, error) {
	answer := pullAnswer{Session: key, Cursor: after}
	from, err := streamCursor(after)
	if err != nil {
		return answer, err
	}
	if answer.Items, err = m.stream.Read(done, key, from, limit, wait); err != nil {
		return answer, err
	}
	if n := len(answer.Items); n > 0 {
		answer.Cursor = answer.Items[n-1].Cursor
	} else {
		answer.Items = []StreamItem{}
	}
	answer.FilterRevision, err = m.store.FilterRevision(context.WithoutCancel(done), key)
	return answer, err
}

// handlePull is a consumer reading its session's stream: it acknowledges what the
// consumer got through, which leaves the bridge, and answers what follows. A
// session the bridge no longer holds is still read for what it owes (its
// logout's word, the batches before it); one that owes nothing is a 404, the end
// of that stream. A stream the bridge posts is not read beside the posts.
func (s *Server) handlePull(w http.ResponseWriter, r *http.Request) {
	ref := r.PathValue("session")
	var req pullRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		badBody(w, err, nil)
		return
	}
	if _, err := streamCursor(req.After); err != nil {
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	wait := STREAM_WAIT
	if req.Wait != nil {
		wait = min(max(time.Duration(*req.Wait*float64(time.Second)), 0), STREAM_WAIT)
	}

	manager := s.manager()
	if manager.pushing(ref) {
		apiError(w, http.StatusConflict, "push_session", "session "+ref+" delivers by push: its traffic is posted, not pulled", nil)
		return
	}
	if key, _ := parseSessionKey(ref); manager.Get(key) == nil {
		switch holds, err := manager.stream.Holds(r.Context(), ref); {
		case err != nil:
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		case !holds:
			s.unknownSession(w, r, ref)
			return
		}
		wait = 0 // nothing lands in a stream no session feeds: there is nothing to wait for
	}

	answer, err := manager.pulled(r.Context(), ref, req.After, streamLimit(req.Limit), wait)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, answer)
}

// handleSession answers a session.
func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	s.answerSession(w, r, session)
}

func (s *Server) answerSession(w http.ResponseWriter, r *http.Request, session *Session) {
	status, err := s.manager().statusOf(r.Context(), session)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, status)
}

// handleSessions answers every session the bridge holds, or the owner's, and beside them
// those Telegram ended whose keys it keeps.
func (s *Server) handleSessions(w http.ResponseWriter, r *http.Request) {
	owner := r.URL.Query().Get("owner")
	ended, err := s.manager().store.Ended(r.Context(), owner)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	sessions := s.manager().Sessions(owner)
	answer := make([]SessionStatus, len(sessions))
	for i, session := range sessions {
		status, err := s.manager().statusOf(r.Context(), session)
		if err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		answer[i] = status
	}
	writeJSON(w, map[string]any{"sessions": answer, "ended": ended})
}

// checkWindow refuses a window no session may ask: past WINDOW_MAX_HOURS, or less
// than none. 0 asks none.
func (s *Server) checkWindow(hours int) error {
	if hours < 0 || hours > s.cfg.WindowMaxHours {
		return fmt.Errorf("window_hours must be from 1 to %d, or 0 for the bridge's %d", s.cfg.WindowMaxHours, s.cfg.WindowHours)
	}
	return nil
}

// handleSessionUpdate changes what a session asks of the bridge: its window and its
// delivery, from now on, the items it already owes included. What the call leaves out
// stays as it is. It answers the session. A locked session changes too: it needs no keys.
func (s *Server) handleSessionUpdate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WindowHours *int `json:"window_hours"`
		deliveryAsk
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		badBody(w, err, nil)
		return
	}
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	if req.WindowHours != nil {
		if err := s.checkWindow(*req.WindowHours); err != nil {
			apiError(w, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
			return
		}
	}
	var bad badDelivery
	switch err := s.manager().Update(r.Context(), session, req.WindowHours, req.deliveryAsk); {
	case errors.As(err, &bad):
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
		return
	case errors.Is(err, errSessionGone):
		s.unknownSession(w, r, session.key().String())
		return
	case err != nil:
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	s.answerSession(w, r, session)
}
