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
	"net/http"
	"runtime/debug"
	"sync/atomic"
	"time"
)

// Server answers the bridge's consumers: API.md, contract 2.1, bearer
// BRIDGE_TOKEN on every call.
type Server struct {
	cfg *Config
	log *slog.Logger

	// The sessions, once this process holds the store (One process per store,
	// API.md). Until then every call answers 503 standby: another process may be
	// running them, and two clients on one auth key revoke it.
	held atomic.Pointer[Manager]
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
		"POST /sessions/{session}/pull":  s.handlePull,
		"GET /sessions/{session}/filter": s.handleFilter,
		"PUT /sessions/{session}/filter": s.handleWriteFilter,
	} {
		session.HandleFunc(pattern, s.auth(handler))
	}
	for pattern, capability := range map[string]string{
		"GET /sessions/{session}/media/{id}":              "media",
		"POST /sessions/{session}/start":                  "sessions.import",
		"POST /sessions/{session}/dispatch":               "dispatch",
		"GET /sessions/{session}/people/{peer}":           "people",
		"GET /sessions/{session}/people/{peer}/picture":   "people",
		"GET /sessions/{session}/contacts":                "people",
		"GET /sessions/{session}/chats":                   "chats.list",
		"POST /sessions/{session}/chats":                  "chats",
		"POST /sessions/{session}/chats/join":             "chats.join",
		"GET /sessions/{session}/chats/{chat}":            "chats",
		"PATCH /sessions/{session}/chats/{chat}":          "chats",
		"DELETE /sessions/{session}/chats/{chat}":         "chats",
		"GET /sessions/{session}/chats/{chat}/members":    "members",
		"POST /sessions/{session}/chats/{chat}/members":   "members",
		"DELETE /sessions/{session}/chats/{chat}/members": "members",
		"GET /sessions/{session}/chats/{chat}/messages":   "history.read",
		"POST /sessions/{session}/chats/{chat}/history":   "history.request",
	} {
		session.HandleFunc(pattern, s.auth(notYet(capability)))
	}

	mux := http.NewServeMux()
	for pattern, handler := range map[string]http.HandlerFunc{
		"GET /capabilities":           s.handleCapabilities,
		"GET /sessions":               s.handleSessions,
		"GET /sessions/{session}":     s.handleSession,
		"PATCH /sessions/{session}":   s.handleSessionUpdate,
		"POST /sessions":              s.handleCreateSession,
		"GET /sessions/pending/{id}":  s.handlePendingState,
		"POST /sessions/pending/{id}": s.handlePairingStep,
		"DELETE /sessions/{session}":  s.handleLogout,
	} {
		mux.HandleFunc(pattern, s.auth(handler))
	}
	mux.HandleFunc("POST /sessions/import", s.auth(notYet("sessions.import")))
	mux.Handle("/sessions/{session}/{leaf...}", session)
	return withContract(mux)
}

// auth guards every route: a panic answers 500 rather than a dropped
// connection; a bearer other than BRIDGE_TOKEN answers 401; and while another
// process holds the store, every call answers 503 standby.
func (s *Server) auth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.log.Error("panic", "method", r.Method, "path", r.URL.Path, "panic", rec, "stack", string(debug.Stack()))
				apiError(w, http.StatusInternalServerError, "", fmt.Sprintf("panic: %v", rec), nil)
			}
		}()
		if !bearerMatches(r.Header.Get("Authorization"), s.cfg.BridgeToken) {
			apiError(w, http.StatusUnauthorized, "unauthorized", "unauthorized", nil)
			return
		}
		if s.held.Load() == nil {
			apiError(w, http.StatusServiceUnavailable, "standby",
				"another process holds the store: this one serves once it holds it", nil)
			return
		}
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

// Serve answers on the configured address until ctx ends, then stops taking
// calls and lets those in flight finish, for at most 10 seconds.
func (s *Server) Serve(ctx context.Context) error {
	ln, err := listen(s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: s.routes(), ReadHeaderTimeout: 10 * time.Second}
	stopped := make(chan error, 1)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		stopped <- server.Shutdown(shutdown)
	}()
	s.log.Info("listening", "addr", s.cfg.ListenAddr)
	if err := server.Serve(ln); err != http.ErrServerClosed {
		return err
	}
	return <-stopped
}

// resolve answers the session a route names, `<address>@<owner>`, whatever its
// state: its stream, its rule and its window need no keys. ok is false once the
// 404 of one the bridge does not hold is written.
func (s *Server) resolve(w http.ResponseWriter, r *http.Request) (*Session, bool) {
	ref := r.PathValue("session")
	key, _ := parseSessionKey(ref)
	session := s.manager().Get(key)
	if session == nil {
		apiError(w, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
		return nil, false
	}
	return session, true
}

// callRefused answers a call the bridge could not make of Telegram, by why: no
// link, keys that do not open, a rate, or what Telegram said.
func callRefused(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, errKeysUnavailable):
		apiError(w, http.StatusServiceUnavailable, "keys_unavailable", err.Error(), nil)
	case errors.Is(err, errNotConnected):
		apiError(w, http.StatusServiceUnavailable, "not_connected", err.Error(), nil)
	case limitedAnswer(w, err, nil):
	default:
		apiError(w, http.StatusBadGateway, "", err.Error(), nil)
	}
}

// handleLogout logs a session out and forgets it; with ?logout=false, it releases
// it to another holder instead.
func (s *Server) handleLogout(w http.ResponseWriter, r *http.Request) {
	if r.URL.Query().Get("logout") == "false" {
		notYet("sessions.release")(w, r)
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
// answered, which acknowledges everything through it; empty, nothing, and the
// read starts at the oldest item still owed. Wait is how many seconds to wait
// for an item when none is owed: absent, STREAM_WAIT, which is also the most; 0
// answers at once. Limit is how many items to answer at most.
type pullRequest struct {
	After string   `json:"after"`
	Wait  *float64 `json:"wait"`
	Limit int      `json:"limit"`
}

// pullAnswer is what a read answers: the items, oldest first, and the cursor
// to send as the next read's after, the last item's, or after itself when there
// was none. FilterRevision is the session's rule's revision as stored now, null
// with no rule.
type pullAnswer struct {
	Items          []StreamItem `json:"items"`
	Cursor         string       `json:"cursor"`
	FilterRevision *string      `json:"filter_revision"`
}

// handlePull is a consumer reading its session's stream: it acknowledges what the
// consumer got through, which leaves the bridge, and answers what follows. A
// session the bridge no longer holds is still read for what it owes (its
// logout's word, the batches before it); one that owes nothing is a 404, the end
// of that stream.
func (s *Server) handlePull(w http.ResponseWriter, r *http.Request) {
	ref := r.PathValue("session")
	var req pullRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil && !errors.Is(err, io.EOF) {
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	after, err := streamCursor(req.After)
	if err != nil {
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	limit := req.Limit
	if limit <= 0 {
		limit = STREAM_LIMIT
	}
	limit = min(limit, STREAM_LIMIT_MAX)
	wait := STREAM_WAIT
	if req.Wait != nil {
		wait = min(max(time.Duration(*req.Wait*float64(time.Second)), 0), STREAM_WAIT)
	}

	manager := s.manager()
	if key, _ := parseSessionKey(ref); manager.Get(key) == nil {
		holds, err := manager.stream.Holds(r.Context(), ref)
		if err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		if !holds {
			apiError(w, http.StatusNotFound, "unknown_session", "unknown session "+ref, nil)
			return
		}
		// Nothing lands in a stream no session feeds: there is nothing to wait for.
		wait = 0
	}

	items, err := manager.stream.Read(r.Context(), ref, after, limit, wait)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	answer := pullAnswer{Items: items, Cursor: req.After}
	if len(items) > 0 {
		answer.Cursor = items[len(items)-1].Cursor
	} else {
		answer.Items = []StreamItem{}
	}
	if answer.FilterRevision, err = manager.store.FilterRevision(r.Context(), ref); err != nil {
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

// handleSessions answers every session the bridge holds, or the owner's.
func (s *Server) handleSessions(w http.ResponseWriter, r *http.Request) {
	sessions := s.manager().Sessions(r.URL.Query().Get("owner"))
	answer := make([]SessionStatus, len(sessions))
	for i, session := range sessions {
		status, err := s.manager().statusOf(r.Context(), session)
		if err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		answer[i] = status
	}
	writeJSON(w, map[string]any{"sessions": answer})
}

// checkWindow refuses a window no session may ask: past WINDOW_MAX_HOURS, or less
// than none. 0 asks none.
func (s *Server) checkWindow(hours int) error {
	if hours < 0 || hours > s.cfg.WindowMaxHours {
		return fmt.Errorf("window_hours must be from 1 to %d, or 0 for the bridge's %d", s.cfg.WindowMaxHours, s.cfg.WindowHours)
	}
	return nil
}

// handleSessionUpdate changes what a session asks of the bridge: its window,
// from now on, the items it already owes included. It answers the session. A
// locked session's window changes too: it needs no keys.
func (s *Server) handleSessionUpdate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WindowHours *int `json:"window_hours"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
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
		if err := s.manager().SetWindow(r.Context(), session, *req.WindowHours); err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
	}
	s.answerSession(w, r, session)
}
