package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/gotd/td/crypto"
	"github.com/gotd/td/session"
	"github.com/gotd/td/tg"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// A live session moves between holders without its account signing in again (API.md,
// Moving a session): its keys, and where its holder was in Telegram's updates.
// Telegram revokes a key two clients use, so neither end of a move ever dials while
// the other may: an imported session is stopped, on every start of the bridge,
// until its consumer says the other holder's client is closed; and a released one
// is answered only once this bridge's is.

// stateStopped is a session imported and not started: its keys are kept, and nothing
// dials with them.
const stateStopped = "stopped"

// errStopped is a call into a session that was not started.
var errStopped = fmt.Errorf("%w: it was imported, and POST /sessions/{session}/start starts it", errNotConnected)

// importRequest is POST /sessions/import.
type importRequest struct {
	Owner       string         `json:"owner"`
	Address     string         `json:"address"`
	AgentID     string         `json:"agent_id"`
	Delivery    string         `json:"delivery"`
	WebhookURL  string         `json:"webhook_url"`
	WindowHours int            `json:"window_hours"`
	Filter      *filterRule    `json:"filter"`
	Auth        importedAuth   `json:"auth"`
	State       *importedState `json:"state"`
}

// importedAuth is the session's keys, one of the four: gotd's session as a whole, or
// the auth key of the account's data center and which one it is; sealed to this
// bridge, or in the clear for a bridge that seals nothing.
type importedAuth struct {
	Session       []byte `json:"session"`
	SessionSealed []byte `json:"session_sealed"`
	AuthKey       []byte `json:"auth_key"`
	AuthKeySealed []byte `json:"auth_key_sealed"`
	DC            int    `json:"dc"`
}

// importedState is where the last holder was in Telegram's updates: the account's
// sequence, and that of each `-100` chat, with the hash the account names it by.
type importedState struct {
	Pts      int `json:"pts"`
	Qts      int `json:"qts"`
	Date     int `json:"date"`
	Seq      int `json:"seq"`
	Channels []struct {
		ID         int64 `json:"id"`
		Pts        int   `json:"pts"`
		AccessHash int64 `json:"access_hash,string"`
	} `json:"channels"`
}

func (s *importedState) check() error {
	if s == nil {
		return nil
	}
	if s.Pts <= 0 || s.Date <= 0 || s.Qts < 0 || s.Seq < 0 {
		return errors.New("state: pts and date say where the session was, and are positive")
	}
	for _, chat := range s.Channels {
		if channelAddress(chat.ID) == "" || chat.Pts <= 0 {
			return fmt.Errorf("state: channel %d has an id, in Telegram's bare form, and a pts", chat.ID)
		}
	}
	return nil
}

// badImport is an import refused for what it brings.
type badImport struct{ message string }

func (e *badImport) Error() string { return e.message }

// DATA_CENTERS is how many data centers hold Telegram's accounts, numbered from 1.
const DATA_CENTERS = 5

// opened is an import's keys as gotd keeps a session, in the clear: badImport for
// ones that are no session's, errKeysUnavailable while the sealer opens nothing.
func (a importedAuth) opened(ctx context.Context, store *Store, key sessionKey) (keys []byte, data *session.Data, err error) {
	var given []byte
	named, whole, sealed := 0, false, false
	for _, one := range []struct {
		data          []byte
		whole, sealed bool
	}{{a.Session, true, false}, {a.SessionSealed, true, true}, {a.AuthKey, false, false}, {a.AuthKeySealed, false, true}} {
		if len(one.data) > 0 {
			named++
			given, whole, sealed = one.data, one.whole, one.sealed
		}
	}
	switch {
	case named != 1:
		return nil, nil, &badImport{"auth holds one of session_sealed and auth_key_sealed, or of session and auth_key for a bridge that seals nothing"}
	case sealed && store.sealer == nil:
		return nil, nil, &badImport{"auth is sealed, and this bridge has no SEALER to open it"}
	case !sealed && store.sealer != nil:
		return nil, nil, &badImport{"auth is in the clear, and this bridge takes keys sealed to its SEALER"}
	}
	if sealed {
		aad := sealAAD(key.owner, key.address)
		if keys, err = store.sealer.Open(ctx, given, aad); err != nil {
			// A sealer that seals can open: these keys are not its, or not this
			// session's. One that does not seal either is out of reach.
			if _, sealErr := store.sealer.Seal(ctx, []byte("?"), aad); sealErr != nil {
				return nil, nil, fmt.Errorf("%w: %w", errKeysUnavailable, sealErr)
			}
			return nil, nil, &badImport{fmt.Sprintf("auth is not sealed to this bridge for %s: %v", aad, err)}
		}
		given = keys
	}

	data = &session.Data{DC: a.DC, AuthKey: given}
	if whole {
		if data, err = readSession(ctx, given); err != nil {
			return nil, nil, &badImport{"auth is no gotd session: " + err.Error()}
		}
	}
	var home crypto.Key
	switch {
	case len(data.AuthKey) != len(home):
		return nil, nil, &badImport{fmt.Sprintf("an auth key is %d bytes, and this one is %d", len(home), len(data.AuthKey))}
	case data.DC < 1 || data.DC > DATA_CENTERS:
		return nil, nil, &badImport{fmt.Sprintf("dc is the account's data center, 1 to %d", DATA_CENTERS)}
	}
	copy(home[:], data.AuthKey)
	id := home.ID()
	if whole && !bytes.Equal(data.AuthKeyID, id[:]) {
		return nil, nil, &badImport{"auth is a gotd session whose key is not the one its id names"}
	}
	data.AuthKeyID = id[:]
	keys, err = writeSession(ctx, data)
	return keys, data, err
}

var (
	// errSessionExists is an import of a session the bridge holds.
	errSessionExists = errors.New("the bridge holds this session already")
	// errKeyHeld is an import of a key another session here runs on.
	errKeyHeld = errors.New("another session of this bridge has this auth key, and Telegram revokes a key two clients use")
	// errSessionGone is a session that left while a call into it waited its turn.
	errSessionGone = errors.New("the bridge holds the session no more")
)

// Import keeps a session another holder ran, stopped: its keys, its rule, and where
// it was, at once, so that a bridge that stops here has all of it or none.
func (m *Manager) Import(ctx context.Context, ask importRequest) (*Session, error) {
	key := sessionKey{owner: ask.Owner, address: ask.Address}
	keys, data, err := ask.Auth.opened(ctx, m.store, key)
	if err != nil {
		return nil, err
	}
	// Whose a bare auth key is, Telegram says, and is not asked here: its last holder may be
	// on it yet. The session's first connection asks (itsAccount).
	if data.UserID != 0 && userAddress(data.UserID) != key.address {
		return nil, &badImport{"auth holds the keys of another account than address names"}
	}
	kind, sealed, err := m.store.seal(ctx, keys, sealAAD(key.owner, key.address))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errKeysUnavailable, err)
	}
	row := sessionRow{
		key: key, agentID: ask.AgentID, device: hex.EncodeToString(data.AuthKeyID), windowHours: ask.WindowHours,
		stopped: true, claimed: data.UserID == 0, webhookURL: ask.WebhookURL,
	}

	m.pairing.Lock() // a pairing of the account, or another import of it, comes before or after
	defer m.pairing.Unlock()
	if m.Get(key) != nil {
		return nil, errSessionExists
	}
	var others int
	if err := m.store.DB.QueryRowContext(ctx, `
		select count(*) from bridge_sessions where device = $1 and session <> $2`, row.device, key.String()).Scan(&others); err != nil {
		return nil, fmt.Errorf("look for another session on the key: %w", err)
	}
	if others > 0 {
		return nil, errKeyHeld
	}
	if row.claimed {
		hushed.add(key.address)
	}
	// The rule first: a session held without the rule its consumer gave would let
	// everything through.
	if ask.Filter != nil {
		err = m.store.SaveFilter(ctx, key.String(), ask.Filter, nil)
	} else {
		err = m.store.ForgetFilter(ctx, key.String())
	}
	if err != nil {
		return nil, fmt.Errorf("keep the session's rule: %w", err)
	}
	drop := m.store.dropSession(key)
	if err := m.store.write(ctx, func(tx *sql.Tx) error {
		if err := drop(ctx, tx); err != nil {
			return err
		}
		if err := errors.Join(m.store.writeAuth(ctx, tx, key.String(), kind, sealed), m.store.SaveSession(ctx, tx, row)); err != nil {
			return err
		}
		return ask.State.keep(ctx, tx, key.String())
	}); err != nil {
		return nil, err
	}
	m.pushTo(key.String(), row.webhookURL) // what an earlier session of the account left in the stream
	m.log.Info("a session is imported, and waits to be started", "session", key)
	return m.register(row), nil
}

// errOthersKeys is a session whose keys turned out to be another account's than its
// import said.
var errOthersKeys = errors.New("its keys are another account's than its import said, and nothing of that one is read")

// itsAccount takes in whose Telegram says the session's keys are, as its client connects:
// errOthersKeys when they are another account's.
func (m *Manager) itsAccount(ctx context.Context, session *Session, self *tg.User) error {
	if !session.learnSelf(self) {
		return errOthersKeys
	}
	return m.persist(ctx, "whose an import's keys are", func(ctx context.Context) error {
		_, err := m.store.DB.ExecContext(ctx, `update bridge_sessions set claimed = false where claimed and session = $1`, session.key().String())
		return err
	})
}

// keep writes where an imported session was, in its import's write. One that brings
// nothing starts from the moment it is started.
func (s *importedState) keep(ctx context.Context, tx *sql.Tx, session string) error {
	if s == nil {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `
		insert into bridge_sync (session, pts, qts, date, seq) values ($1, $2, $3, $4, $5)`,
		session, s.Pts, s.Qts, s.Date, s.Seq); err != nil {
		return fmt.Errorf("keep the update state: %w", err)
	}
	for _, chat := range s.Channels {
		if _, err := tx.ExecContext(ctx, `
			insert into bridge_sync_chats (session, channel, pts, at) values ($1, $2, $3, $4)
			on conflict (session, channel) do update set pts = excluded.pts, at = excluded.at`,
			session, chat.ID, chat.Pts, millis(unix(s.Date))); err != nil {
			return fmt.Errorf("keep a chat's update state: %w", err)
		}
		// Whether it is a group or a channel is said with its first update.
		if _, err := tx.ExecContext(ctx, `
			insert into bridge_peers (session, peer, kind, access_hash) values ($1, $2, $3, $4)
			on conflict (session, peer) do update set access_hash = excluded.access_hash`,
			session, channelAddress(chat.ID), peerBig, chat.AccessHash); err != nil {
			return fmt.Errorf("keep a chat's access hash: %w", err)
		}
	}
	return nil
}

// Begin starts an imported session: the other holder's client is closed, says who
// asks. One already started is left as it is.
func (m *Manager) Begin(ctx context.Context, session *Session) error {
	m.pairing.Lock()
	defer m.pairing.Unlock()
	if !m.holds(session) {
		return errSessionGone
	}
	if !session.stopped.Load() {
		return nil
	}
	if _, err := m.store.DB.ExecContext(ctx, `
		update bridge_sessions set stopped = false where session = $1`, session.key().String()); err != nil {
		return fmt.Errorf("keep the session started: %w", err)
	}
	session.link.dial()
	session.stopped.Store(false)
	m.run(session, 0)
	m.log.Info("an imported session is started", "session", session.key())
	return nil
}

// Release lets a session go to another holder: its client is closed, and the bridge
// keeps nothing of it but the stream it still owes. The account is not logged out. A
// store that does not take it leaves the session here, connected again, since a row
// left behind would be dialled at the next start, beside its new holder.
func (m *Manager) Release(ctx context.Context, session *Session) error {
	m.pairing.Lock()
	defer m.pairing.Unlock()
	session.halt()
	if !m.holds(session) { // logged out, ended or released already
		return errSessionGone
	}
	if err := m.store.ForgetSession(ctx, session.key()); err != nil {
		if !session.stopped.Load() {
			m.run(session, 0)
		}
		return fmt.Errorf("forget the session: %w", err)
	}
	if err := m.forget(ctx, session); err != nil {
		m.log.Error("forgetting what is left of a released session", "session", session.key(), "error", err)
	}
	m.log.Info("a session is released", "session", session.key())
	return nil
}

// handleImport is POST /sessions/import.
func (s *Server) handleImport(w http.ResponseWriter, r *http.Request) {
	if !s.cfg.AllowImport {
		apiError(w, http.StatusForbidden, "import_disabled", "this bridge takes no sessions: its operator has not set ALLOW_IMPORT", nil)
		return
	}
	var ask importRequest
	if err := json.NewDecoder(r.Body).Decode(&ask); err != nil {
		badBody(w, err, nil)
		return
	}
	if kind, _, err := mapping.ParseChatAddress(ask.Address); ask.Owner == "" || err != nil || kind != mapping.User {
		apiError(w, http.StatusBadRequest, "", "owner is required, and address, the account's user id", nil)
		return
	}
	if !s.takesSession(w, ask.WindowHours, ask.Filter, ask.Delivery, ask.WebhookURL) {
		return
	}
	if err := ask.State.check(); err != nil {
		apiError(w, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return
	}
	session, err := s.manager().Import(r.Context(), ask)
	var bad *badImport
	switch {
	case errors.As(err, &bad):
		apiError(w, http.StatusUnprocessableEntity, "invalid", bad.message, nil)
	case errors.Is(err, errKeysUnavailable):
		apiError(w, http.StatusServiceUnavailable, "keys_unavailable", err.Error(), nil)
	case errors.Is(err, errSessionExists), errors.Is(err, errKeyHeld):
		apiError(w, http.StatusConflict, "session_exists", err.Error(), nil)
	case err != nil:
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
	default:
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		writeJSON(w, map[string]string{"session": session.key().String(), "state": session.state()})
	}
}

// handleStart is POST /sessions/{session}/start, of an imported session, or of one
// Telegram ended: it answers the session, and the stream says when it is connected.
func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	key, _ := parseSessionKey(r.PathValue("session"))
	if s.manager().settle(r.Context(), key); s.manager().Get(key) == nil {
		switch session, err := s.manager().Revive(r.Context(), key); {
		case err == nil:
			s.answerSession(w, r, session)
			return
		case !errors.Is(err, errSessionGone):
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
	}
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	if err := s.manager().Begin(r.Context(), session); err != nil {
		moveRefused(w, r, err)
		return
	}
	s.answerSession(w, r, session)
}

// handleRelease is DELETE /sessions/{session}?logout=false. It is carried through
// whether or not its caller waits: a session half released is held by nobody.
func (s *Server) handleRelease(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	if err := s.manager().Release(context.WithoutCancel(r.Context()), session); err != nil {
		moveRefused(w, r, err)
		return
	}
	writeJSON(w, map[string]any{})
}

func moveRefused(w http.ResponseWriter, r *http.Request, err error) {
	if errors.Is(err, errSessionGone) {
		apiError(w, http.StatusNotFound, "unknown_session", "unknown session "+r.PathValue("session"), nil)
		return
	}
	apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
}
