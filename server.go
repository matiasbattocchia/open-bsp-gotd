package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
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

	// The store, once this process holds it (One process per store, API.md).
	// Until then every call answers 503 standby: another process may be
	// running the sessions, and two clients on one auth key revoke it.
	store atomic.Pointer[Store]
}

func NewServer(cfg *Config, log *slog.Logger) *Server {
	return &Server{cfg: cfg, log: log}
}

// hold marks the store held: the bridge serves from here on.
func (s *Server) hold(store *Store) {
	s.store.Store(store)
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
	for pattern, capability := range map[string]string{
		"POST /sessions/{session}/pull":                   "delivery",
		"GET /sessions/{session}/media/{id}":              "media",
		"GET /sessions/{session}/filter":                  "filter",
		"PUT /sessions/{session}/filter":                  "filter",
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
	mux.HandleFunc("GET /capabilities", s.auth(s.handleCapabilities))
	for pattern, capability := range map[string]string{
		"POST /sessions":              "pairing",
		"GET /sessions":               "sessions",
		"POST /sessions/import":       "sessions.import",
		"GET /sessions/pending/{id}":  "pairing",
		"POST /sessions/pending/{id}": "pairing.steps",
		"GET /sessions/{session}":     "sessions",
		"PATCH /sessions/{session}":   "window",
	} {
		mux.HandleFunc(pattern, s.auth(notYet(capability)))
	}
	mux.HandleFunc("DELETE /sessions/{session}", s.auth(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("logout") == "false" {
			notYet("sessions.release")(w, r)
			return
		}
		notYet("sessions")(w, r)
	}))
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
		if s.store.Load() == nil {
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
