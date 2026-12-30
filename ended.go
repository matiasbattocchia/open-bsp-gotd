package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gotd/td/session"
)

// A session Telegram ended is over for its consumer: it hears so, and every route
// answers that the bridge holds no such session. What the bridge keeps is its keys, and
// where it was. Nothing Telegram says is proof that they are worth nothing: a data center
// that lost track of a key answers as it would of a session ended from the phone, and
// keys dropped by mistake are an account signed in again by hand. So they stay in the
// store, dialled by nobody, until the owner says what becomes of them: the session is
// started again (POST /sessions/{session}/start), paired again, or deleted.
//
// open-bsp-whatsmeow has no such state. Its library drops a device's keys the moment
// WhatsApp unlinks it, before the bridge hears of it.

// endedSession is a session Telegram ended, as GET /sessions lists it.
type endedSession struct {
	Session  string  `json:"session"`
	Owner    string  `json:"owner"`
	Address  string  `json:"address"`
	AgentID  string  `json:"agent_id"`
	PairedAt *string `json:"paired_at"`
	endedBy
}

// endedBy is the word its consumer heard, and when.
type endedBy struct {
	Event  string `json:"event"`
	Cause  string `json:"cause,omitempty"`
	Reason string `json:"reason,omitempty"`
	At     string `json:"at"`
}

// ended is the session being over, on Telegram's word or for want of the account's keys:
// its consumer is told, and its row says so, in one write, so that neither happens without
// the other. The session's client is closed by now.
func (m *Manager) ended(ctx context.Context, session *Session, cause error) {
	session.ending.Store(true)
	defer session.ending.Store(false)
	event, extra := ending(cause)
	m.log.Warn("a session ended: nothing dials for it, and what the store holds of it is kept", "session", session.key(), "word", event, "extra", extra, "error", cause)
	by := endedBy{Event: event, At: stamp(m.now())}
	by.Cause, _ = extra["cause"].(string)
	by.Reason, _ = extra["reason"].(string)
	said, _ := json.Marshal(by)
	if err := m.persist(ctx, "word", func(ctx context.Context) error {
		return m.stream.Say(ctx, session, session.word(event, extra), func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `update bridge_sessions set ended = $1 where session = $2`, string(said), session.key().String())
			return err
		})
	}); err != nil {
		return // stopping: the next start finds the session, and hears it refused again
	}
	if err := m.writeChats(ctx, session); err != nil {
		m.log.Error("writing the chats a session saw", "session", session.key(), "error", err)
	}
	m.letGo(session)
}

// settle waits while the session under key is being ended. Its consumer may have heard
// that it is over a moment before the bridge holds it no more, and what its owner says of
// it then is said of the one that ended.
func (m *Manager) settle(ctx context.Context, key sessionKey) {
	for session := m.Get(key); session != nil && session.ending.Load(); session = m.Get(key) {
		if sleep(ctx, 10*time.Millisecond) != nil {
			return
		}
	}
}

// letGo has the bridge hold session no more, unless another took its place.
func (m *Manager) letGo(session *Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sessions[session.key()] == session {
		delete(m.sessions, session.key())
	}
}

// Ended are the sessions Telegram ended whose keys the store keeps, the owner's when one
// is named.
func (s *Store) Ended(ctx context.Context, owner string) ([]endedSession, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select session, owner, address, agent_id, paired_at, ended from bridge_sessions
		where ended <> '' and (owner = $1 or $1 = '') order by session`, owner)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	found := []endedSession{}
	for rows.Next() {
		var (
			one      endedSession
			pairedAt int64
			by       string
		)
		if err := rows.Scan(&one.Session, &one.Owner, &one.Address, &one.AgentID, &pairedAt, &by); err != nil {
			return nil, err
		}
		one.PairedAt = pairedStamp(fromMillis(pairedAt))
		if err := json.Unmarshal([]byte(by), &one.endedBy); err != nil {
			return nil, fmt.Errorf("session %s: %w", one.Session, err)
		}
		found = append(found, one)
	}
	return found, rows.Err()
}

// endedBy is how Telegram ended the session under key, nil when the store has none that it
// did.
func (s *Store) endedBy(ctx context.Context, key sessionKey) (*endedBy, error) {
	row, err := s.session(ctx, key)
	if err != nil || row == nil || row.ended == "" {
		return nil, err
	}
	by := &endedBy{}
	return by, json.Unmarshal([]byte(row.ended), by)
}

// Revive starts a session the store has and the bridge does not hold, on the keys it had,
// from where it was. Telegram ended it, and its owner says the end was not one: Telegram
// that says it again ends it again. Or it was imported, or started again like this, by a
// write that landed and whose answer was lost.
func (m *Manager) Revive(ctx context.Context, key sessionKey) (*Session, error) {
	m.pairing.Lock()
	defer m.pairing.Unlock()
	if session := m.Get(key); session != nil {
		return session, nil // paired again meanwhile
	}
	row, err := m.store.session(ctx, key)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, errSessionGone
	}
	if _, err := m.store.DB.ExecContext(ctx, `
		update bridge_sessions set ended = '', stopped = false where session = $1`, key.String()); err != nil {
		return nil, fmt.Errorf("keep the session started: %w", err)
	}
	row.ended, row.stopped = "", false
	m.pushTo(key.String(), row.posted) // as an import does, whose answer was lost before it
	session := m.register(*row)
	session.link.noteSaid(wordDisconnected)
	session.link.dial()
	m.run(session, 0)
	m.log.Info("a session the bridge did not hold is started", "session", key)
	return session, nil
}

// Discard forgets a session the store has and the bridge does not hold (Revive), keys and
// all, and logs its login out (leaveUnheld) in case Telegram knows it after all. With keep,
// the keys are another holder's to use, and nothing is logged out. Without, keys that
// cannot be read are kept, and so is the session, as a locked one is that is deleted.
func (m *Manager) Discard(ctx context.Context, key sessionKey, keep bool) error {
	m.pairing.Lock()
	defer m.pairing.Unlock()
	row, err := m.store.session(ctx, key)
	if err != nil {
		return err
	}
	if row == nil || m.Get(key) != nil {
		return errSessionGone
	}
	if _, err := m.store.Session(key.owner, key.address).LoadSession(ctx); err != nil && !keep && !errors.Is(err, session.ErrNotFound) {
		return err
	}
	var left string
	if err := m.forget(ctx, m.newSession(*row), func(ctx context.Context, tx *sql.Tx) (err error) {
		if !keep {
			left, err = m.store.leaveUnheld(ctx, tx, key)
		}
		return err
	}); err != nil {
		return err
	}
	if left != "" {
		m.endUnheld(left)
	}
	return nil
}

// unknownSession answers a call into a session the bridge does not hold: 404, and how it
// ended when Telegram ended it.
func (s *Server) unknownSession(w http.ResponseWriter, r *http.Request, ref string) {
	var extra map[string]any
	key, _ := parseSessionKey(ref)
	by, err := s.manager().store.endedBy(r.Context(), key)
	switch {
	case err != nil:
		s.log.Warn("reading how a session ended", "session", ref, "error", err)
	case by != nil:
		extra = map[string]any{"ended": by}
	}
	apiError(w, http.StatusNotFound, "unknown_session", "unknown session "+ref, extra)
}
