package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"
)

// A dispatch that carries an Idempotency-Key is sent once per session and key
// (API.md, Idempotency). Its answer is kept for IDEMPOTENCY_KEEP:
//
//   - a key not seen, or not seen within the keep: sent, and the answer kept;
//   - a key still being sent: 409 in_flight, Retry-After: 1;
//   - a key answered 2xx or 422: the same answer, Idempotent-Replayed, nothing
//     sent;
//   - a key answered anything else (a 429 or a 503 among them, and nothing went out;
//     or 504 unconfirmed, and something may have): sent again;
//   - a key sent with another body: 422 key_reused.
//
// The random id Telegram knows a send by is derived from the session, the key and when
// it was first sent, so a send again after a crash between the send and its answer, or
// after an answer that was lost, carries the id the first one did: Telegram refuses the
// second, and the bridge answers the first one's message (sending.go). A button's press
// has no such id: one that may have been made goes on answering 504.
const (
	IDEMPOTENCY_KEEP    = 24 * time.Hour
	IDEMPOTENCY_KEY_MAX = 128
	// how often the keys past their keep are dropped
	IDEMPOTENCY_PRUNE = 10 * time.Minute
)

// The states of a key's row: being sent, by this process or by one that ended
// before its answer, or answered for good, or answered and to be sent again.
const (
	keySending  = "sending"
	keyAnswered = "answered"
	keyOpen     = "open"
)

// dispatchKeys is what this process is sending, by session and key: a row in the
// sending state that is not here was left by a process that ended.
type dispatchKeys struct {
	mu      sync.Mutex
	sending map[string]bool
	pruned  time.Time
}

// keptAnswer is a dispatch's answer as it was written. forGood is one its key goes on
// answering, whatever its status.
type keptAnswer struct {
	status      int
	contentType string
	body        string
	forGood     bool
}

// sentID is the external id the answer gives what it made, "" when it gives none.
func (a keptAnswer) sentID() string {
	var made struct {
		ID string `json:"external_id"`
	}
	if a.status != http.StatusOK || json.Unmarshal([]byte(a.body), &made) != nil {
		return ""
	}
	return made.ID
}

// claim is what a key says of a dispatch: send it, first tried at since, by a process
// that ended over it when interrupted; or answer what is kept; or refuse it.
type claim struct {
	send        bool
	since       time.Time
	interrupted bool
	replay      *keptAnswer
	running     bool
	reused      bool
}

func keyOf(session, key string) string { return session + "\x00" + key }

// claim looks the key up and, when the dispatch is to be sent, claims it for
// this process.
func (k *dispatchKeys) claim(ctx context.Context, db *sql.DB, session, key, hash string, now time.Time) (claim, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	cutoff := millis(now.Add(-IDEMPOTENCY_KEEP))
	if now.Sub(k.pruned) > IDEMPOTENCY_PRUNE {
		if _, err := db.ExecContext(ctx, `delete from bridge_dispatches where at < $1`, cutoff); err != nil {
			return claim{}, err
		}
		k.pruned = now
	}

	var (
		kept      keptAnswer
		keptHash  string
		state     string
		at, first int64
	)
	since, interrupted := now, false
	err := db.QueryRowContext(ctx, `
		select body_hash, state, status, content_type, answer, at, first_at from bridge_dispatches
		where session = $1 and idem_key = $2`, session, key,
	).Scan(&keptHash, &state, &kept.status, &kept.contentType, &kept.body, &at, &first)
	switch {
	case errors.Is(err, sql.ErrNoRows) || (err == nil && at < cutoff):
		// not seen, or not within the keep: sent
	case err != nil:
		return claim{}, err
	case keptHash != hash:
		return claim{reused: true}, nil
	case state == keyAnswered:
		return claim{replay: &kept}, nil
	case k.sending[keyOf(session, key)]:
		return claim{running: true}, nil
	default:
		since, interrupted = fromMillis(first), state == keySending
	}
	if _, err := db.ExecContext(ctx, `
		insert into bridge_dispatches (session, idem_key, body_hash, state, status, content_type, answer, at, first_at)
		values ($1, $2, $3, $4, 0, '', '', $5, $6)
		on conflict (session, idem_key) do update set
			body_hash = excluded.body_hash, state = excluded.state, status = 0,
			content_type = '', answer = '', at = excluded.at, first_at = excluded.first_at`,
		session, key, hash, keySending, millis(now), millis(since),
	); err != nil {
		return claim{}, err
	}
	if k.sending == nil {
		k.sending = make(map[string]bool)
	}
	k.sending[keyOf(session, key)] = true
	return claim{send: true, since: since, interrupted: interrupted}, nil
}

// settle keeps a sent dispatch's answer, when it is one the same send would
// meet again: a 2xx, a 422, or one kept for good. Any other leaves the key to be sent
// again, and so does a send that answered nothing (it panicked).
func (k *dispatchKeys) settle(ctx context.Context, db *sql.DB, session, key string, answer keptAnswer, now time.Time) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.sending, keyOf(session, key))
	state := keyOpen
	if (answer.status >= 200 && answer.status < 300) || answer.status == http.StatusUnprocessableEntity || answer.forGood {
		state = keyAnswered
	} else {
		answer = keptAnswer{}
	}
	_, err := db.ExecContext(ctx, `
		update bridge_dispatches set state = $1, status = $2, content_type = $3, answer = $4, at = $5, sent_id = $6
		where session = $7 and idem_key = $8`,
		state, answer.status, answer.contentType, answer.body, millis(now), answer.sentID(), session, key)
	return err
}

// keepUnkeyed remembers what a dispatch with no key was answered with, so that no other
// is answered with the same (answeredWith). It is kept under a key no header can carry.
func (s *Store) keepUnkeyed(ctx context.Context, session, id string, now time.Time) error {
	_, err := s.DB.ExecContext(ctx, `
		insert into bridge_dispatches (session, idem_key, body_hash, state, sent_id, at, first_at)
		values ($1, $2, '', $3, $4, $5, $5) on conflict (session, idem_key) do nothing`,
		session, "\n"+id, keyAnswered, id, millis(now))
	return err
}

// answeredWith is whether a dispatch other than key's was answered with a message.
func (s *Store) answeredWith(ctx context.Context, session, id, key string) (bool, error) {
	var n int
	err := s.DB.QueryRowContext(ctx, `
		select count(*) from bridge_dispatches where session = $1 and sent_id = $2 and idem_key <> $3`, session, id, key).Scan(&n)
	return n > 0, err
}

// keepingWriter keeps what a send answers, as it passes it on, and Telegram's own word for
// a refusal of its own.
type keepingWriter struct {
	http.ResponseWriter
	answer   keptAnswer
	body     strings.Builder
	telegram string
}

// code is the code of a refusal it kept.
func (w *keepingWriter) code() string {
	var refusal struct {
		Code string `json:"code"`
	}
	_ = json.Unmarshal([]byte(w.body.String()), &refusal)
	return refusal.Code
}

func (w *keepingWriter) WriteHeader(status int) {
	if w.answer.status == 0 {
		w.answer.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *keepingWriter) Write(b []byte) (int, error) {
	if w.answer.status == 0 {
		w.answer.status = http.StatusOK
	}
	w.body.Write(b)
	return w.ResponseWriter.Write(b)
}

// bodyHash is what a dispatch asks for, as the bridge reads it: two bodies that
// differ in their spelling alone ask for the same. So do two that differ in the link
// their file is fetched from, which is signed anew for each try, or in how long the
// account stays online after, which is counted from it: neither is what is sent.
func bodyHash(req dispatchRequest) (string, error) {
	req.MediaURL, req.EngagedUntil = "", ""
	canonical, err := json.Marshal(req)
	if err != nil {
		return "", err
	}
	// a text with no entities is markdown, one with an empty list is plain
	if req.Record.Content.Entities != nil && len(req.Record.Content.Entities) == 0 {
		canonical = append(canonical, " plain"...)
	}
	sum := sha256.Sum256(canonical)
	return hex.EncodeToString(sum[:]), nil
}

// keyedRandomID is the random id Telegram knows a keyed dispatch's message by: the
// session's, the key's and its first try's. A key used again past its keep is another
// message, and Telegram may remember the first one still.
func keyedRandomID(session, key string, first time.Time) int64 {
	sum := sha256.Sum256(fmt.Appendf(nil, "open-bsp-gotd/dispatch\x00%s\x00%s\x00%d", session, key, millis(first)))
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

// handleDispatch is POST /sessions/{session}/dispatch: contract 1's body, the
// session named by the path, sent once per its Idempotency-Key when it has one. A
// record naming another number of its own is refused: what it asks is the other
// number's.
func (s *Server) handleDispatch(rw http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(rw, r)
	if !ok {
		return
	}
	var req dispatchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		badBody(rw, err, unsent)
		return
	}
	// The log says which record was refused, and why in the contract's word and in
	// Telegram's: the answer itself may quote what the dispatch says and whom it is for.
	w := &keepingWriter{ResponseWriter: rw}
	defer func() {
		if w.answer.status >= http.StatusBadRequest {
			s.log.Warn("a dispatch is refused", "session", session.key(), "record", req.Record.ID,
				"status", w.answer.status, "code", w.code(), "telegram", w.telegram)
		}
	}()
	if from := req.Record.OrganizationAddress; from != "" && from != session.Address {
		apiError(w, http.StatusUnprocessableEntity, "invalid",
			fmt.Sprintf("the record's organization_address %s is not session %s's number", from, session.key()), unsent)
		return
	}

	key := r.Header.Get("Idempotency-Key")
	if key == "" {
		s.send(w, r, session, req, once{})
		w.answer.body = w.body.String()
		if id := w.answer.sentID(); id != "" {
			manager := s.manager()
			if err := manager.store.keepUnkeyed(context.WithoutCancel(r.Context()), session.key().String(), id, manager.now()); err != nil {
				s.log.Error("what a dispatch was answered with is not kept", "session", session.key(), "error", err)
			}
		}
		return
	}
	if len(key) > IDEMPOTENCY_KEY_MAX {
		apiError(w, http.StatusBadRequest, "", fmt.Sprintf("Idempotency-Key is %d bytes, at most %d", len(key), IDEMPOTENCY_KEY_MAX), unsent)
		return
	}
	hash, err := bodyHash(req)
	if err != nil {
		apiError(w, http.StatusBadRequest, "", err.Error(), unsent)
		return
	}
	manager := s.manager()
	db, name := manager.store.DB, session.key().String()
	claimed, err := s.keys.claim(r.Context(), db, name, key, hash, manager.now())
	switch {
	case err != nil:
		apiError(w, http.StatusInternalServerError, "", "idempotency key: "+err.Error(), unsent)
	case claimed.reused:
		apiError(w, http.StatusUnprocessableEntity, "key_reused", "Idempotency-Key "+key+" was sent with another body", unsent)
	case claimed.running:
		w.Header().Set("Retry-After", "1")
		apiError(w, http.StatusConflict, "in_flight", "a dispatch with Idempotency-Key "+key+" is being sent", unsent)
	case claimed.replay != nil:
		if claimed.replay.contentType != "" {
			w.Header().Set("Content-Type", claimed.replay.contentType)
		}
		w.Header().Set("Idempotent-Replayed", "true")
		w.WriteHeader(claimed.replay.status)
		_, _ = w.Write([]byte(claimed.replay.body))
	default:
		defer func() {
			w.answer.contentType, w.answer.body = w.Header().Get("Content-Type"), w.body.String()
			if err := s.keys.settle(context.WithoutCancel(r.Context()), db, name, key, w.answer, manager.now()); err != nil {
				s.log.Error("a dispatch's answer is not kept: sent again, Telegram refuses it", "session", name, "key", key, "error", err)
			}
		}()
		s.send(w, r, session, req, once{
			key: key, randomID: keyedRandomID(name, key, claimed.since), since: claimed.since, interrupted: claimed.interrupted,
		})
	}
}
