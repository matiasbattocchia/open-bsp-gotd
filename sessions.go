package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/clock"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"golang.org/x/sync/semaphore"
)

// Session is one owner's pairing of one Telegram account. Address is the account's
// user id, which is its own chat's address too. Two owners may pair one account, each
// a session of its own, with its own authorization and its own stream.
type Session struct {
	Owner   string
	Address string
	// Empty for a shared account; set, the member whose personal session this is.
	AgentID string
	// The authorization the pairing made, as the account's list of sessions names
	// it, "" when it was never read.
	Device string
	// It was imported and not started: nothing dials with its keys (moving.go).
	stopped atomic.Bool

	// When it was made here, by a pairing or an import; the zero time for one from before
	// the bridge noted it.
	pairedAt time.Time

	// How its stream reaches its consumer (push.go), and its delivery window in hours, 0
	// the bridge's. Its row keeps them too, and the stream reads the window there.
	posted      atomic.Pointer[posting]
	windowHours atomic.Int32

	// The chats it has seen, admitted or refused (chats.go).
	chats chatRecords

	// Its keys, its place in Telegram's updates, and whom it has met.
	keys  *sessionStorage
	sync  *syncStore
	peers *peerStore
	// Its Telegram client (link.go), and whether it is being ended (ended.go).
	link   link
	ending atomic.Bool
	// What Telegram last said of the account itself.
	self atomic.Pointer[tg.User]
	// Signalled when a chat is owed a read-back (catchup.go).
	owed chan struct{}

	// Held while something of the session is converted and written, so that no two
	// runs move what is known of one chat at once.
	taking sync.Mutex
	// The chats with something held until they can be judged, and what, nil until it is
	// read; signalled when there is one more or the rule changes (held.go). held is taking's.
	// sweeping is set while what was held too long is let go.
	held     map[string]waiting
	unjudged chan struct{}
	sweeping atomic.Bool
	// The chats it was logged of that Telegram does not say who reacts there (reactions.go).
	// taking's.
	letGo map[string]bool
	// The updates a call waits to see taken in, and where each says what became of it
	// (link.go).
	awaited sync.Map
	// The groups whose name was said since the bridge started (messages.go).
	namedMu sync.Mutex
	named   map[string]bool
	// What is known of its chats (chatstate.go), and whom it met (profiles.go).
	states chatStates
	people profileQueue
	// When its own profile was last said, and where its updates stood when its
	// client last started, both in milliseconds, 0 for never.
	ownRead       atomic.Int64
	connectedFrom atomic.Int64
	// Held while its chat list is read (chatlist.go).
	listing sync.Mutex
	// Whom handles and numbers name (resolve.go), and its address book (reads.go).
	resolved resolutions
	book     addressBook
	// Signalled when a history request is made (historyrequest.go).
	asked chan struct{}
	// What it is sending, and until when it shows itself online (dispatches.go,
	// presence.go).
	online onlineHold
	// Its one large file at a time (sending_media.go).
	largeFile *semaphore.Weighted
}

// sessionKey names a session: its owner and its account. Written
// `<address>@<owner>`, it is what a consumer names a session by in a path (the
// owner percent-encoded there), what the bridge answers as `session` on the
// pairing and on every batch and word, and what the session's rows in the store
// are kept under.
type sessionKey struct {
	owner, address string
}

func (k sessionKey) String() string {
	return k.address + "@" + k.owner
}

// parseSessionKey reads `<address>@<owner>`. An address is digits and holds no @,
// so the first one splits.
func parseSessionKey(raw string) (sessionKey, bool) {
	address, owner, found := strings.Cut(raw, "@")
	if !found {
		return sessionKey{}, false
	}
	return sessionKey{owner: owner, address: address}, true
}

func (s *Session) key() sessionKey {
	return sessionKey{owner: s.Owner, address: s.Address}
}

// word is a lifecycle word about the session.
func (s *Session) word(event string, extra map[string]any) SessionEvent {
	return keyWord(s.key().String(), s.AgentID, event, extra)
}

// groupNamed answers whether the group's name was said since the bridge started, and
// nameGroup notes that it was.
func (s *Session) groupNamed(chat string) bool {
	s.namedMu.Lock()
	defer s.namedMu.Unlock()
	return s.named[chat]
}

func (s *Session) nameGroup(chat string) {
	s.namedMu.Lock()
	defer s.namedMu.Unlock()
	if s.named == nil {
		s.named = make(map[string]bool)
	}
	s.named[chat] = true
}

// Manager owns every session of this bridge.
type Manager struct {
	cfg    *Config
	store  *Store
	stream *Stream
	pushes pushes
	log    *slog.Logger

	mu       sync.RWMutex
	sessions map[sessionKey]*Session
	pending  map[string]*PendingSession
	pairing  sync.Mutex // held while a session takes a key, or leaves one
	// Everything that runs for a session ends with life, and at its end stop says so
	// (Stop).
	life context.Context
	stop context.CancelFunc

	// What may not be cut halfway as life ends, and until when it may run (finish).
	late       context.Context
	enough     context.CancelFunc
	unfinished int // guarded by mu
	finished   *sync.Cond

	// What Telegram said of each account's rate (limits.go).
	limits limits

	// What the files being sent may take in memory (sending_media.go).
	sendRoom *sendRoom

	// How a group's member count is read when a rule needs it and nothing says it: 0
	// when Telegram will not tell, an error while it may yet; nil reads none.
	readGroupSize func(ctx context.Context, session *Session, chat string) (members int, err error)

	// The manager's clock.
	clock func() time.Time

	// A test's: the machine's clock, the Telegram servers its clients dial, how long a
	// session resumed at start waits, how long a pairing asks, how long a stop takes, and
	// how long a locked session or a doubted key waits. Zero, or nil, is the bridge's own.
	machine      clock.Clock
	servers      func(*telegram.Options)
	jitter       func() time.Duration
	pairingTTL   time.Duration
	stopWait     time.Duration
	keysRetry    time.Duration
	keyDoubtWait time.Duration
}

func NewManager(cfg *Config, store *Store, log *slog.Logger) *Manager {
	life, stop := context.WithCancel(context.Background())
	late, enough := context.WithCancel(context.Background())
	m := &Manager{
		cfg:      cfg,
		store:    store,
		stream:   NewStream(store.DB, time.Duration(cfg.WindowHours)*time.Hour, store.now, log.With("part", "stream")),
		log:      log,
		sessions: make(map[sessionKey]*Session),
		pending:  make(map[string]*PendingSession),
		life:     life,
		stop:     stop,
		late:     late,
		enough:   enough,
		clock:    store.now,
		machine:  clock.System,
		jitter:   startJitter,

		pairingTTL: PAIRING_TTL,
		stopWait:   SHUTDOWN_WAIT,
		sendRoom:   newSendRoom(),
	}
	m.finished = sync.NewCond(&m.mu)
	m.stream.ending = life.Done()
	m.readGroupSize = m.sizeForRule
	return m
}

func (m *Manager) now() time.Time {
	return m.clock()
}

// finish runs do in the background, to its end: an account that signs in is a login in
// its list, which is to be kept as a session or logged out, whatever stops the bridge
// meanwhile. Stop waits for it, and ends late, which do runs by, after SHUTDOWN_WAIT.
func (m *Manager) finish(do func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unfinished++
	go func() {
		defer func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			m.unfinished--
			m.finished.Broadcast()
		}()
		do()
	}()
}

func randomID() string {
	buf := make([]byte, 8)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

// Start registers every session the store holds and resumes them, but the imported
// ones nobody started, and logs out the logins an earlier process left with no session
// (unheld.go). What that one still owes stays in the stream, read from where the consumer
// was, or posted on.
func (m *Manager) Start(ctx context.Context) error {
	claimed, err := m.store.Claimed(ctx)
	if err != nil {
		return fmt.Errorf("load the addresses nobody confirmed: %w", err)
	}
	hushed.add(claimed...)
	rows, err := m.store.Sessions(ctx)
	if err != nil {
		return fmt.Errorf("load the sessions: %w", err)
	}
	unheld, err := m.store.Unheld(ctx)
	if err != nil {
		return fmt.Errorf("load the logins to end: %w", err)
	}
	for _, row := range rows {
		if session := m.register(row); !row.stopped {
			m.run(session, m.jitter())
		}
	}
	for _, device := range unheld {
		m.endUnheld(device)
	}
	m.stream.Start(ctx)
	if err := m.startPushes(ctx); err != nil {
		return fmt.Errorf("resume the streams posted: %w", err)
	}
	go m.writeChatsBehind(ctx)
	go m.sweepIndex(ctx)
	go m.sweepHeld(ctx)
	return nil
}

// Stop closes every session, while what may not be cut finishes (finish), and gives all of
// it SHUTDOWN_WAIT: what it cuts then, the next start does (unheld.go). The store may be
// let go after it, and not before: whoever holds it next opens the same keys, and posts
// what is still owed.
func (m *Manager) Stop() {
	m.stop()
	defer time.AfterFunc(m.stopWait, m.enough).Stop()
	m.closeSessions()
	m.mu.Lock()
	for m.unfinished > 0 {
		m.finished.Wait()
	}
	m.mu.Unlock()
	m.closeSessions() // one that a pairing finished meanwhile
	m.stopPushes()
}

// closeSessions closes every session's client, all at once, and waits until each is; says
// in each stream that its link is down, and writes what is still held in memory.
func (m *Manager) closeSessions() {
	var closing sync.WaitGroup
	for _, session := range m.Sessions("") {
		closing.Go(func() {
			session.halt()
			if word := session.link.due(); word != "" {
				if err := m.stream.Say(m.late, session, session.word(word, nil)); err != nil {
					m.log.Error("a word is not written", "session", session.key(), "word", word, "error", err)
				} else {
					session.link.noteSaid(word)
				}
			}
			if err := m.writeChats(m.late, session); err != nil {
				m.log.Error("writing the chats a session saw", "session", session.key(), "error", err)
			}
		})
	}
	closing.Wait()
}

// register makes the session a row names one the bridge holds.
func (m *Manager) register(row sessionRow) *Session {
	session := m.newSession(row)
	m.mu.Lock()
	m.sessions[session.key()] = session
	m.mu.Unlock()
	return session
}

// newSession is the session a row names, not held yet.
func (m *Manager) newSession(row sessionRow) *Session {
	session := &Session{
		Owner:   row.key.owner,
		Address: row.key.address,
		AgentID: row.agentID,
		Device:  row.device,

		pairedAt: row.pairedAt,

		owed:     make(chan struct{}, 1),
		asked:    make(chan struct{}, 1),
		unjudged: make(chan struct{}, 1),

		largeFile: semaphore.NewWeighted(1),
	}
	session.stopped.Store(row.stopped)
	session.posted.Store(&row.posted)
	session.windowHours.Store(int32(row.windowHours))
	session.link.changed = make(chan struct{}, 1)
	session.people.own = make(chan struct{}, 1)
	key := session.key().String()
	session.keys = m.store.Session(row.key.owner, row.key.address)
	session.keys.paired = true
	session.sync = &syncStore{m: m, session: key}
	session.peers = &peerStore{m: m, session: key, self: row.key.address}
	return session
}

// Get is the session key names, nil when the bridge holds none.
func (m *Manager) Get(key sessionKey) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[key]
}

// holds answers whether session is still the one the bridge holds under its key:
// not logged out, and not replaced by a pairing of its owner since.
func (m *Manager) holds(session *Session) bool {
	return m.Get(session.key()) == session
}

// Sessions is every session the bridge holds, or the owner's when one is named,
// in the order of their keys.
func (m *Manager) Sessions(owner string) []*Session {
	m.mu.RLock()
	found := make([]*Session, 0, len(m.sessions))
	for key, session := range m.sessions {
		if owner == "" || key.owner == owner {
			found = append(found, session)
		}
	}
	m.mu.RUnlock()
	slices.SortFunc(found, func(a, b *Session) int { return strings.Compare(a.key().String(), b.key().String()) })
	return found
}

// SessionStatus is GET /sessions/{session}. Phone is the account's number, once Telegram
// has said it; WebhookURL and Limit are a posted session's alone; WindowHours is the
// session's window, the bridge's when it asked none; FilterRevision is null while no rule
// is stored. Capabilities hold only what differs for this session.
type SessionStatus struct {
	Session        string         `json:"session"`
	Owner          string         `json:"owner"`
	Address        string         `json:"address"`
	Phone          string         `json:"phone,omitempty"`
	AgentID        string         `json:"agent_id"`
	PairedAt       *string        `json:"paired_at"`
	Delivery       string         `json:"delivery"`
	WebhookURL     string         `json:"webhook_url,omitempty"`
	Limit          int            `json:"limit,omitempty"`
	State          string         `json:"state"`
	Connected      bool           `json:"connected"`
	LoggedIn       bool           `json:"logged_in"`
	WindowHours    int            `json:"window_hours"`
	FilterRevision *string        `json:"filter_revision"`
	Capabilities   map[string]any `json:"capabilities"`
}

// What a session's state says (API.md, A session).
const (
	stateConnected    = "connected"
	stateConnecting   = "connecting"
	stateDisconnected = "disconnected"
	stateLocked       = "locked"     // its keys do not open
	stateRestricted   = "restricted" // connected, and Telegram froze the account
)

// statusOf is a session's status, with its rule's revision.
func (m *Manager) statusOf(ctx context.Context, session *Session) (SessionStatus, error) {
	state := session.state()
	up := state == stateConnected || state == stateRestricted
	posted := *session.posted.Load()
	status := SessionStatus{
		Session:      session.key().String(),
		Owner:        session.Owner,
		Address:      session.Address,
		Phone:        session.phone(),
		AgentID:      session.AgentID,
		PairedAt:     pairedStamp(session.pairedAt),
		Delivery:     posted.delivery(),
		WebhookURL:   posted.url,
		Limit:        posted.limit,
		State:        state,
		Connected:    up,
		LoggedIn:     up,
		WindowHours:  int(m.windowOf(int(session.windowHours.Load())).Hours()),
		Capabilities: map[string]any{},
	}
	if state == stateRestricted {
		status.Capabilities["dispatch"] = map[string]any{"sends": false}
	}
	var err error
	status.FilterRevision, err = m.store.FilterRevision(ctx, status.Session)
	return status, err
}

// pairedStamp is when a session was made as its consumer is told, nil when nobody noted it.
// It is there to be told before or after another time, and so is whole to the millisecond.
func pairedStamp(at time.Time) *string {
	if at.IsZero() {
		return nil
	}
	said := at.UTC().Format("2006-01-02T15:04:05.000Z07:00")
	return &said
}

// Update gives the session the window, 0 the bridge's and nil the one it has, and the
// delivery it asks from now on, what it owes already included: its rows first, which the
// stream and the next start read. A pairing of the account comes before or after, and one
// that took the session's place is errSessionGone.
func (m *Manager) Update(ctx context.Context, session *Session, window *int, ask deliveryAsk) error {
	m.pairing.Lock()
	defer m.pairing.Unlock()
	if !m.holds(session) {
		return errSessionGone
	}
	to, err := ask.over(*session.posted.Load()).posting()
	if err != nil {
		return err
	}
	hours := int(session.windowHours.Load())
	if window != nil {
		hours = *window
	}
	key := session.key().String()
	if err := m.store.write(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `
			update bridge_sessions set window_hours = $2 where session = $1`, key, hours); err != nil {
			return err
		}
		return savePush(ctx, tx, key, to)
	}); err != nil {
		return err
	}
	session.windowHours.Store(int32(hours))
	session.posted.Store(&to)
	m.pushTo(key, to)
	return nil
}

// forget drops everything the bridge keeps about a session that ended: the live
// entry, so a dispatch into it is answered "unknown", which it now is; its row
// and its keys, so a start looks for it no more; its rule, the chats it has seen,
// and its rows in every other table. Its stream stays, and where it is posted: it is
// what its consumer is still owed, the word of its end among it.
//
// It drops them by key, so its caller holds m.pairing: a pairing of the account that ends
// meanwhile would lose what it has just kept. What first writes goes with its row, at once.
func (m *Manager) forget(ctx context.Context, session *Session, first ...storeWrite) error {
	m.letGo(session)
	return errors.Join(
		m.store.ForgetSession(ctx, session.key(), first...),
		m.store.ForgetFilter(ctx, session.key().String()),
		m.forgetChats(ctx, session),
	)
}

// sessionRow is a session as the store keeps it.
type sessionRow struct {
	key         sessionKey
	agentID     string
	device      string
	windowHours int
	stopped     bool
	claimed     bool // its address is its import's word, and not Telegram's yet
	posted      posting
	pairedAt    time.Time
	// What ended it, when Telegram did (endedBy); "" for a session the bridge holds.
	ended string
}

// SaveSession keeps a session's row, and how its stream is delivered from here on.
func (s *Store) SaveSession(ctx context.Context, db execer, row sessionRow) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_sessions (session, owner, address, agent_id, device, window_hours, stopped, claimed, ended, paired_at, paired_as)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $5)
		on conflict (session) do update set
			agent_id = excluded.agent_id, device = excluded.device,
			window_hours = excluded.window_hours, stopped = excluded.stopped, claimed = excluded.claimed,
			ended = excluded.ended, paired_at = excluded.paired_at, paired_as = excluded.paired_as`,
		row.key.String(), row.key.owner, row.key.address, row.agentID, row.device, row.windowHours, row.stopped, row.claimed,
		row.ended, millis(row.pairedAt))
	if err == nil {
		err = savePush(ctx, db, row.key.String(), row.posted)
	}
	if err != nil {
		return fmt.Errorf("keep session %s: %w", row.key, err)
	}
	return nil
}

// Sessions reads every session the bridge is to hold: those Telegram ended are not.
func (s *Store) Sessions(ctx context.Context) ([]sessionRow, error) {
	return s.sessionRows(ctx, `where ended = '' order by session`)
}

// Claimed are the addresses that are an import's word alone.
func (s *Store) Claimed(ctx context.Context) (addresses []string, err error) {
	rows, err := s.sessionRows(ctx, `where claimed`)
	for _, row := range rows {
		addresses = append(addresses, row.key.address)
	}
	return addresses, err
}

// session is the row under key, nil when there is none.
func (s *Store) session(ctx context.Context, key sessionKey) (*sessionRow, error) {
	rows, err := s.sessionRows(ctx, `where session = $1`, key.String())
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	return &rows[0], nil
}

// kept answers whether the store has the session row names, on the login it names.
func (s *Store) kept(ctx context.Context, row sessionRow) (bool, error) {
	has, err := s.session(ctx, row.key)
	return has != nil && has.device == row.device, err
}

func (s *Store) sessionRows(ctx context.Context, which string, args ...any) ([]sessionRow, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select owner, address, agent_id, device, window_hours, stopped, claimed, coalesce(url, ''), coalesce(items, 0), ended, paired_at
		from bridge_sessions left join bridge_pushes using (session) `+which, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var found []sessionRow
	for rows.Next() {
		var (
			row      sessionRow
			pairedAt int64
		)
		if err := rows.Scan(&row.key.owner, &row.key.address, &row.agentID, &row.device, &row.windowHours, &row.stopped,
			&row.claimed, &row.posted.url, &row.posted.limit, &row.ended, &pairedAt); err != nil {
			return nil, err
		}
		row.pairedAt = fromMillis(pairedAt)
		found = append(found, row)
	}
	return found, rows.Err()
}

// ForgetSession drops a session's row, its keys, and its rows in each table that
// ends with it (sessionTables), at once, and with it what first writes.
func (s *Store) ForgetSession(ctx context.Context, key sessionKey, first ...storeWrite) error {
	return s.write(ctx, func(tx *sql.Tx) error {
		for _, do := range append(slices.Clone(first), s.dropSession(key)) {
			if err := do(ctx, tx); err != nil {
				return err
			}
		}
		return nil
	})
}

// dropSession is ForgetSession inside a write of its caller's.
func (s *Store) dropSession(key sessionKey) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		for _, table := range append([]string{"bridge_sessions", "bridge_auth"}, sessionTables...) {
			if _, err := tx.ExecContext(ctx, `delete from `+table+` where session = $1`, key.String()); err != nil {
				return fmt.Errorf("forget %s: %w", table, err)
			}
		}
		return nil
	}
}

// write runs do in a transaction, committed unless it fails.
func (s *Store) write(ctx context.Context, do func(tx *sql.Tx) error) error {
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := do(tx); err != nil {
		return err
	}
	return tx.Commit()
}
