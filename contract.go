package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// The bridge serves contract 2.2 (API.md), and only contract 2: a bridge born
// on contract 2 serves no contract 1. Every response says the contract served;
// a request may name the major it speaks with the same header, and one naming
// another is refused before anything reads it.
const (
	contractHeader = "Bridge-Contract"
	// What every response says: the highest contract the bridge serves.
	contractServed = "2.2"
	// What GET /capabilities' bridge says, the same in a binary, an image or a
	// go build. A release's tag must name it (.github/workflows/release.yml).
	bridgeVersion = "0.2.0-dev"
)

// contractsServed are the majors a request may name.
var contractsServed = []string{"2"}

// contractMajor reads the header's value, `<major>` or `<major>.<minor>`, and
// answers whether it names a major the bridge serves. A minor only adds, so any
// minor of a served major is served.
func contractMajor(raw string) bool {
	major, _, _ := strings.Cut(strings.TrimSpace(raw), ".")
	for _, served := range contractsServed {
		if major == served {
			return true
		}
	}
	return false
}

// withContract is the outermost layer: every response says the contract the
// bridge serves, and a request that names one it does not is refused.
func withContract(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set(contractHeader, contractServed)
		if raw := r.Header.Get(contractHeader); raw != "" && !contractMajor(raw) {
			apiError(w, http.StatusBadRequest, "contract_unsupported",
				fmt.Sprintf("this bridge serves contract %s, not %q", strings.Join(contractsServed, " and "), raw),
				map[string]any{"supported": contractsServed})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// apiError answers a refusal in contract 2's words: JSON, with the code that
// says what it is and a message for people. An empty code is the one the status
// stands for (statusCode). extra adds its fields.
func apiError(w http.ResponseWriter, status int, code, message string, extra map[string]any) {
	if code == "" {
		code = statusCode(status)
	}
	body := make(map[string]any, len(extra)+2)
	for key, value := range extra {
		body[key] = value
	}
	body["code"] = code
	body["message"] = message
	w.Header().Del("Content-Length")
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(plainWriter{w}).Encode(body)
}

// BODY_MAX is the largest body a call may bring, a rule that names every chat of a large
// account included.
const BODY_MAX = 4 << 20

// badBody refuses a body that does not read: 413 for one over BODY_MAX, else 400.
func badBody(w http.ResponseWriter, err error, extra map[string]any) {
	var large *http.MaxBytesError
	if errors.As(err, &large) {
		apiError(w, http.StatusRequestEntityTooLarge, "too_large", fmt.Sprintf("the body is over %d bytes", large.Limit), extra)
		return
	}
	apiError(w, http.StatusBadRequest, "", err.Error(), extra)
}

// statusCode is the code a refusal carries when its caller names none: the one
// API.md gives the status, or a plain word for a status it gives none.
func statusCode(status int) string {
	switch status {
	case http.StatusBadRequest:
		return "bad_request"
	case http.StatusUnauthorized:
		return "unauthorized"
	case http.StatusForbidden:
		return "forbidden"
	case http.StatusNotFound:
		return "not_found"
	case http.StatusMethodNotAllowed:
		return "method_not_allowed"
	case http.StatusConflict:
		return "conflict"
	case http.StatusNotAcceptable:
		return "refused"
	case http.StatusUnprocessableEntity:
		return "invalid"
	case http.StatusTooManyRequests:
		return "rate_limited"
	case http.StatusInternalServerError:
		return "internal"
	case http.StatusNotImplemented:
		return "unsupported"
	case http.StatusBadGateway:
		return "upstream"
	case http.StatusServiceUnavailable:
		return "unavailable"
	}
	return "error"
}

// capabilities is GET /capabilities: what the bridge does, for every session it
// holds, as API.md's Telegram declaration has it. A missing key means unsupported.
func (s *Server) capabilities() map[string]any {
	return map[string]any{
		"contract": contractServed,
		"platform": "telegram",
		"bridge":   "open-bsp-gotd/" + bridgeVersion,
		"delivery": []string{deliveryPush, deliveryPull},
		"pairing":  map[string][]string{"methods": {"qr", "phone"}, "steps": {"code", "password"}},
		"window":   map[string]int{"default_hours": s.cfg.WindowHours, "max_hours": s.cfg.WindowMaxHours},
		"filter":   map[string]any{"watch_only": []string{"broadcast", "min_members"}, "followed_channels": "watched"},
		"chats":    map[string]any{"list": "all", "join": []string{"link", "handle"}, "create": []string{"group", "channel"}, "picture": true},
		"history":  map[string]any{"at_pairing": false, "read": "page", "request": "since"},
		"members": map[string]any{
			"roles": []string{roleCreator, roleAdmin, roleMember}, "joined_at": true, "invited_by": true, "paged": true,
		},
		"people":     map[string]any{"kinds": []string{"id", "username", "phone"}, "about": true, "picture_visibility": true},
		"media":      map[string]any{"fetch": "lazy", "until": "ack", "max_bytes": MEDIA_MAX},
		"formatting": "entities",
		"dispatch":   map[string]bool{"sends": true, "idempotency": true},
		"revokes":    map[string]bool{"chatless": true},
		"sessions":   map[string]bool{"import": s.cfg.AllowImport, "release": true},
		"feeds": []string{
			"messages", "statuses", "contacts", "rooms", "edits", "revokes", "typing", "chat_seen",
		},
		"words": []string{
			"connected", "disconnected", "logged_out", "banned", "restricted", "profile", "gap", "history_done",
		},
	}
}

// unsupported answers a call no capability this bridge declares serves: 501,
// naming the capability that would.
func unsupported(w http.ResponseWriter, capability, message string) {
	apiError(w, http.StatusNotImplemented, "unsupported", message, map[string]any{"capability": capability})
}

// frozen answers a write for an account Telegram froze, which only reads: what its
// session's own capabilities say (dispatch.sends false).
func frozen(w http.ResponseWriter, extra map[string]any) {
	body := map[string]any{"capability": "dispatch.sends"}
	for key, value := range extra {
		body[key] = value
	}
	apiError(w, http.StatusNotImplemented, "unsupported", "Telegram froze the account: it reads, and sends nothing", body)
}

func (s *Server) handleCapabilities(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, s.capabilities())
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(plainWriter{w}).Encode(v)
}
