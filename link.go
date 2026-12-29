package main

import (
	"context"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// A session's link is its Telegram client, from the moment the bridge holds the
// session until it ends: opened once its keys open, redialled by gotd whenever it
// drops, made again when gotd gives up, and never two at once: Telegram revokes a
// key two clients use (AUTH_KEY_DUPLICATED), so whoever takes a session over waits
// until its client is closed (Session.halt).
//
// What the link does its consumer hears as words, in the session's own stream:
// connected and disconnected as it comes and goes, and one word for its end, which
// Telegram never pushes: it is the refusal of the bridge's next call.
const (
	// START_JITTER bounds the wait before each session a start resumes is dialled,
	// so a restart does not dial Telegram for every session at once.
	START_JITTER = 5 * time.Second
	// KEYS_RETRY is how often a locked session's keys are tried again.
	KEYS_RETRY = 5 * time.Minute
	// KEY_DOUBTS is how many times in a row a session is dialled again with its own key
	// when Telegram said it does not know the key, before that is believed;
	// KEY_DOUBT_WAIT the wait before each.
	KEY_DOUBTS     = 3
	KEY_DOUBT_WAIT = 20 * time.Second
	// REDIAL_MAX is the longest wait before a client gotd gave up on is made again.
	REDIAL_MAX = 5 * time.Minute
	// CHATS_CAUGHT_UP is how many chats are caught up at once.
	CHATS_CAUGHT_UP = 4
)

// The words a link says of itself.
const (
	wordConnected    = "connected"
	wordDisconnected = "disconnected"
)

// updateSink is where a link's updates go in: gotd's update manager. HandleAffected
// moves its place past what a call of the account's own did, which it says no more
// of.
type updateSink interface {
	Handle(ctx context.Context, u tg.UpdatesClass) error
	HandleAffected(ctx context.Context, channelID int64, pts, ptsCount int) error
}

// link is a session's client and what is known of it.
type link struct {
	// The session's keys do not open.
	locked atomic.Bool
	// Telegram froze the account: it reads, and sends nothing.
	restricted atomic.Bool

	mu      sync.Mutex
	api     *tg.Client
	client  *telegram.Client
	updates updateSink
	ready   bool // the client's updates are being applied
	up      bool
	opened  bool // it was up since takeOpened was last asked
	dialing bool
	// Which line its clients are on: it moves at every one they open or lose.
	lines atomic.Int64
	// The last word of its own the session's stream holds.
	said    string
	changed chan struct{}
	stop    context.CancelFunc
	done    chan struct{}
}

// errNotConnected is a call into a session that has no link right now.
var errNotConnected = errors.New("the session is not connected")

// errUpstream is a call that Telegram failed on, or left unanswered, on a session that
// has its link: it says nothing of the session, nor of any other call.
var errUpstream = errors.New("Telegram did not do it")

// whose says whose fault a call to Telegram that failed is, when that clears by itself:
// the link's, errNotConnected, if it is down by now, else Telegram's, errUpstream. Any
// other failure is as it came, a change that may have been made (unconfirmed) among them.
func (l *link) whose(err error) error {
	var unsure *unconfirmed
	if err == nil || !transient(err) || errors.Is(err, errNotConnected) || errors.As(err, &unsure) {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.up {
		return fmt.Errorf("%w: %w", errNotConnected, err)
	}
	return fmt.Errorf("%w: %w", errUpstream, err)
}

// api is Telegram for a call on the session's behalf: errStopped before it is
// started, errKeysUnavailable while its keys do not open, errNotConnected while it
// has no link.
func (s *Session) api() (*tg.Client, error) {
	if s.stopped.Load() {
		return nil, errStopped
	}
	if s.link.locked.Load() {
		return nil, errKeysUnavailable
	}
	l := &s.link
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.up {
		return nil, errNotConnected
	}
	return l.api, nil
}

// heard hands the session's updates the answer to a call it made. Telegram tells the
// client that makes a change of it there alone, so it is an update like any other,
// in its turn: what was sent or changed comes out on the stream as the account's
// own. An answer that says less than what happened (a short one, or none) has the
// session ask for what it missed instead, in the chat's own sequence for a `-100`
// chat.
func (m *Manager) heard(session *Session, chat string, answer tg.UpdatesClass) {
	l := &session.link
	l.mu.Lock()
	updates := l.updates
	l.mu.Unlock()
	if updates == nil {
		return
	}
	switch answer.(type) {
	case *tg.Updates, *tg.UpdatesCombined, *tg.UpdateShort:
	default:
		answer = &tg.UpdatesTooLong{}
		if kind, id, err := mapping.ParseChatAddress(chat); err == nil && kind == mapping.Channel {
			answer = &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateChannelTooLong{ChannelID: id}}}
		}
	}
	go func() { _ = updates.Handle(m.life, answer) }()
}

// TURN_WAIT is how long a call waits for the session to take its answer in. An update that
// is late holds back those after it for half a second, and is then asked for.
const TURN_WAIT = time.Second

// ANSWER_KEPT is how long an update is known for an answer's once nobody waits for it. It is
// until its turn, however busy the session; but something else may bring what it says, and
// then its turn never comes.
const ANSWER_KEPT = 10 * time.Minute

// awaited is an answer's update that was not taken in yet: the second it was answered, which
// dates what Telegram does not, and where to say what it became.
type awaited struct {
	at   int
	said chan []WebhookMessage
}

// heardOut is heard, waiting until update, one of the answer's, was taken in: it answers the
// lines it became. None when something else brought what it says, as what was asked for in
// place of a late update does, nor when the session is busy past TURN_WAIT: it is taken in
// as the answer it is all the same.
func (m *Manager) heardOut(ctx context.Context, session *Session, chat string, answer tg.UpdatesClass, update tg.UpdateClass, at int) []WebhookMessage {
	said := make(chan []WebhookMessage, 1)
	session.awaited.Store(update, awaited{at, said})
	m.heard(session, chat, answer)
	select {
	case lines := <-said:
		return lines
	case <-ctx.Done():
	case <-time.After(TURN_WAIT):
	}
	time.AfterFunc(ANSWER_KEPT, func() { session.awaited.Delete(update) })
	return nil
}

// affected moves the session's place past what a call of its own did to its
// messages, which nobody needs told: a chat it marked read.
func (l *link) affected(ctx context.Context, done *tg.MessagesAffectedMessages) {
	l.mu.Lock()
	updates := l.updates
	l.mu.Unlock()
	if updates != nil {
		go func() { _ = updates.HandleAffected(ctx, 0, done.Pts, done.PtsCount) }()
	}
}

// open says the link is up: its connection, and its updates being applied. It
// answers whether it was not.
func (l *link) open() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dialing = false
	if !l.ready || l.up {
		return false
	}
	l.up, l.opened = true, true
	l.signal()
	return true
}

// takeOpened answers whether the link was up since it was last asked.
func (l *link) takeOpened() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	opened := l.opened
	l.opened = false
	return opened
}

func (l *link) dial() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dialing = !l.up
}

func (l *link) down() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.up, l.dialing = false, false
	l.signal()
}

// signal wakes whoever says the link's words, the lock held.
func (l *link) signal() {
	select {
	case l.changed <- struct{}{}:
	default:
	}
}

// due is the word the link has yet to say: connected when it is up and was not
// said to be, disconnected when it went down after it was. A link that dropped and
// came back before anybody was told says nothing.
func (l *link) due() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case l.up && l.said != wordConnected:
		return wordConnected
	case !l.up && l.said == wordConnected:
		return wordDisconnected
	}
	return ""
}

func (l *link) noteSaid(word string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.said = word
}

// state is the session's state (API.md, A session).
func (s *Session) state() string {
	l := &s.link
	l.mu.Lock()
	defer l.mu.Unlock()
	switch {
	case s.stopped.Load():
		return stateStopped
	case l.locked.Load():
		return stateLocked
	case l.up && l.restricted.Load():
		return stateRestricted
	case l.up:
		return stateConnected
	case l.dialing:
		return stateConnecting
	}
	return stateDisconnected
}

// run gives a session its link, for as long as the bridge holds it: in the
// background, after wait.
func (m *Manager) run(session *Session, wait time.Duration) {
	ctx, cancel := context.WithCancel(m.life)
	done := make(chan struct{})
	l := &session.link
	l.mu.Lock()
	l.stop, l.done = cancel, done
	l.mu.Unlock()
	go func() {
		defer close(done)
		defer cancel()
		if sleep(ctx, wait) == nil {
			m.live(ctx, session)
		}
	}()
}

// halt closes the session's client and waits until it, and everything it was
// doing, is over: only then may anything else use the session's keys.
func (s *Session) halt() {
	l := &s.link
	l.mu.Lock()
	stop, done := l.stop, l.done
	l.mu.Unlock()
	if stop == nil {
		return
	}
	stop()
	<-done
}

// live is the life of a session's link.
func (m *Manager) live(ctx context.Context, session *Session) {
	if !m.unlock(ctx, session) {
		return
	}

	// The link's own words are said apart, so that a slow store never holds up the
	// connection; and stopped before the word of its end, which is the last.
	speaking, hush := context.WithCancel(ctx)
	silent := make(chan struct{})
	go func() {
		defer close(silent)
		m.sayLink(speaking, session)
	}()
	quiet := func() {
		hush()
		<-silent
	}
	defer quiet()

	doubts, failed := 0, 0
	for {
		err := m.runClient(ctx, session)
		session.link.close()
		if ctx.Err() != nil {
			return
		}
		// A session that was connected is known to Telegram: what went wrong before it
		// was says nothing of what goes wrong now.
		if session.link.takeOpened() {
			doubts, failed = 0, 0
		}
		if telegram.IsAuthLost(err) {
			// gotd says the same of a key it made itself, when Telegram did not know the
			// session's or sent it to another data center: that is no word on the
			// session's own. One it did not say it made (takeMinted) may have been, a
			// moment before it said so.
			minted := session.keys.takeMinted()
			if tgerr.Is(err, "AUTH_KEY_UNREGISTERED") && doubts < KEY_DOUBTS && (minted || doubts == 0) {
				doubts++
				m.log.Warn("Telegram did not know a session's key: trying it again before believing it",
					"session", session.key(), "try", doubts)
				if sleep(ctx, m.doubtWait()) != nil {
					return
				}
				continue
			}
			quiet()
			m.ended(ctx, session, err)
			return
		}
		if errors.Is(err, errOthersKeys) {
			quiet()
			m.ended(ctx, session, err)
			return
		}
		failed++
		wait := min(time.Second<<min(failed, 10), REDIAL_MAX)
		if held, flood := floodWait(err); flood { // what a client asks first is held back too
			wait = max(wait, held)
		}
		m.log.Error("a session's client stopped, and is made again", "session", session.key(), "in", wait, "error", err)
		if sleep(ctx, wait) != nil {
			return
		}
	}
}

func (m *Manager) doubtWait() time.Duration {
	if m.keyDoubtWait > 0 {
		return m.keyDoubtWait
	}
	return KEY_DOUBT_WAIT
}

func (m *Manager) keysEvery() time.Duration {
	if m.keysRetry > 0 {
		return m.keysRetry
	}
	return KEYS_RETRY
}

// errNoKeys is a session whose store was read and holds no keys for it.
var errNoKeys = errors.New("the store holds no keys for it")

// unlock waits until the session's keys open, answering whether they did before
// ctx ended. A session whose keys do not is locked: said once, tried every
// KEYS_RETRY, and never connected, since a client told it has no keys makes new
// ones. One the store holds none for will never open: it is over, and its consumer
// hears so. A store or a sealer that cannot be read says nothing of the sort.
func (m *Manager) unlock(ctx context.Context, held *Session) bool {
	for {
		_, err := held.keys.LoadSession(ctx)
		if err == nil {
			if held.link.locked.Swap(false) {
				m.log.Info("a session's keys open", "session", held.key())
			}
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		if errors.Is(err, session.ErrNotFound) { // the store was read, and holds none
			m.ended(ctx, held, errNoKeys)
			return false
		}
		m.log.Error("a session is locked: its keys do not open", "session", held.key(), "again_in", m.keysEvery(), "error", err)
		if !held.link.locked.Swap(true) {
			word := held.word(wordDisconnected, map[string]any{"cause": "keys_unavailable"})
			if m.persist(ctx, "word", func(ctx context.Context) error { return m.stream.Say(ctx, held, word) }) != nil {
				return false
			}
			held.link.noteSaid(wordDisconnected)
		}
		if sleep(ctx, m.keysEvery()) != nil {
			return false
		}
	}
}

// sayLink says a session's link coming and going, in its stream.
func (m *Manager) sayLink(ctx context.Context, session *Session) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-session.link.changed:
		}
		for word := session.link.due(); word != ""; word = session.link.due() {
			m.log.Info("a session's link", "session", session.key(), "state", word)
			if m.persist(ctx, "word", func(ctx context.Context) error {
				return m.stream.Say(ctx, session, session.word(word, nil))
			}) != nil {
				return
			}
			session.link.noteSaid(word)
		}
	}
}

// runClient is one client's life: connected, its updates applied from where the
// session was, until ctx ends or gotd gives up, whose error it answers.
func (m *Manager) runClient(ctx context.Context, session *Session) error {
	l := &session.link
	gaps := updates.New(updates.Config{
		Handler: telegram.UpdateHandlerFunc(func(ctx context.Context, u tg.UpdatesClass) error {
			return m.intake(ctx, session, u)
		}),
		StopOnApplyError:                true, // intake fails only when it is stopping: what it did not write is not to be passed over
		BeforeRun:                       updates.BeforeRunDrop,
		Storage:                         session.sync,
		AccessHasher:                    session.peers,
		UserAccessHasher:                session.peers,
		MaxChannelDifferenceConcurrency: CHATS_CAUGHT_UP,
		OnChannelInaccessible:           func(channelID int64) { m.lostChannel(session, channelID) },
		Logger:                          newGotdLog(m.log.With("part", "updates", "session", session.key())),
	})
	var client *telegram.Client
	answers := func(self *tg.User) {
		if session.learnSelf(self) && l.open() { // it was down: whatever Telegram had to say meanwhile is asked for
			go func() { _ = gaps.Handle(ctx, &tg.UpdatesTooLong{}) }()
		}
	}
	client = m.newClient(session.keys, func(opts *telegram.Options) {
		opts.UpdateHandler = gaps
		opts.Middlewares = append(opts.Middlewares, overOneLine(&l.lines))
		opts.OnConnectionState = func(state telegram.ConnectionState) {
			switch state {
			case telegram.ConnectionStateConnecting:
				l.lines.Add(1)
				l.dial()
			case telegram.ConnectionStateDisconnected:
				l.lines.Add(1) // before gotd has a line to make a call again on
				l.down()
			}
		}
		opts.OnSelfSuccess = answers
		opts.OnSelfError = func(ctx context.Context, err error) error {
			return m.selfAgain(ctx, session, client, err, answers)
		}
		opts.OnAuthLost = func(_ context.Context, err error) error { return err }
		opts.OnFrozen = func(_ context.Context, state telegram.FreezeState) { m.froze(session, state) }
	})
	return client.Run(ctx, func(ctx context.Context) error {
		self, err := client.Self(ctx)
		if err != nil {
			return err
		}
		if err := m.itsAccount(ctx, session, self); err != nil {
			return err
		}

		// What runs beside the updates ends with the client.
		var beside sync.WaitGroup
		defer beside.Wait()
		api := client.API()
		since, err := session.sync.since(ctx)
		if err != nil {
			return err
		}
		session.connectedFrom.Store(millis(since))
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		return gaps.Run(ctx, &catchUp{m: m, session: session, api: api}, self.ID, updates.AuthOptions{
			OnStart: func(ctx context.Context) {
				l.mu.Lock()
				l.api, l.client, l.updates, l.ready = api, client, gaps, true
				l.mu.Unlock()
				l.open()
				beside.Go(func() { m.beside(ctx, session) })
			},
		})
	})
}

// SELF_RETRY_MAX is the longest wait before a connection is asked again whose account it
// is, unless Telegram says a longer one.
const SELF_RETRY_MAX = time.Minute

// selfAgain asks a connection again whose account it is, for as long as the connection
// lasts. gotd asks once as each comes up, and it is the answer that has the link open, and
// Telegram send the connection its updates: failed, the session would be connecting until
// the line dropped. ctx is the connection's, err what the last try failed with. It answers
// the error of an account that is lost, which ends the client.
func (m *Manager) selfAgain(ctx context.Context, session *Session, client *telegram.Client, err error, answers func(*tg.User)) error {
	for tries := 0; ; tries++ {
		if telegram.IsAuthLost(err) {
			return err
		}
		wait := min(time.Second<<min(tries, 10), SELF_RETRY_MAX)
		if held, flood := floodWait(err); flood {
			wait = max(wait, held)
		}
		m.log.Warn("a connection did not say whose account it is: asked again", "session", session.key(), "in", wait, "error", err)
		if sleep(ctx, wait) != nil {
			return nil
		}
		var self *tg.User
		if self, err = client.Self(ctx); err == nil {
			answers(self)
			return nil
		}
	}
}

// close forgets a client that ended.
func (l *link) close() {
	l.mu.Lock()
	l.api, l.client, l.updates, l.ready = nil, nil, nil, false
	l.mu.Unlock()
	l.down()
}

// beside is what a session does on its own while its link is open, apart from
// applying updates: it asks whether the account is frozen, and reads the chat
// list, the chats to be read back, the people it met and its own profile.
func (m *Manager) beside(ctx context.Context, session *Session) {
	l := &session.link
	l.mu.Lock()
	client := l.client
	l.mu.Unlock()
	if client == nil {
		return
	}
	var together sync.WaitGroup
	defer together.Wait()
	together.Go(func() { m.watchChatList(ctx, session) })
	together.Go(func() { m.readChatsBack(ctx, session) })
	together.Go(func() { m.takeHeldIn(ctx, session) })
	together.Go(func() { m.serveHistory(ctx, session) })
	together.Go(func() { m.readProfiles(ctx, session) })
	together.Go(func() { m.watchOwnProfile(ctx, session) })
	state, err := client.FreezeState(ctx)
	if err != nil {
		if ctx.Err() == nil {
			m.log.Warn("asking whether an account is frozen failed", "session", session.key(), "error", err)
		}
		return
	}
	m.froze(session, state)
}

// froze is Telegram saying whether the account is frozen: it reads, and every send
// is refused. Its consumer hears restricted once, and connected when it is over.
func (m *Manager) froze(session *Session, state telegram.FreezeState) {
	word := wordConnected
	if state.Frozen() {
		word = "restricted"
	}
	if session.link.restricted.Swap(state.Frozen()) == state.Frozen() {
		return
	}
	m.log.Warn("an account's freeze changed", "session", session.key(), "frozen", state.Frozen(), "until", state.Until)
	_ = m.persist(m.life, "word", func(ctx context.Context) error {
		return m.stream.Say(ctx, session, session.word(word, nil))
	})
}

// ending is the word for a session that ended, by what Telegram refused the bridge's
// call with, or for want of the account's keys.
func ending(err error) (event string, extra map[string]any) {
	if errors.Is(err, errNoKeys) || errors.Is(err, errOthersKeys) {
		return "logged_out", map[string]any{"cause": "unlinked"}
	}
	reason := "AUTH_KEY_UNREGISTERED"
	if refused, ok := tgerr.As(err); ok {
		reason = refused.Type
	}
	cause := "revoked"
	switch {
	case reason == "USER_DEACTIVATED_BAN":
		return "banned", map[string]any{"reason": reason}
	case reason == "USER_DEACTIVATED":
		cause = "deleted"
	case reason == "SESSION_EXPIRED":
		cause = "expired"
	case reason == "AUTH_KEY_DUPLICATED":
		cause = "duplicated"
	}
	return "logged_out", map[string]any{"cause": cause, "reason": reason}
}

// Logout logs the account out of Telegram and forgets the session. A refusal
// that is not Telegram's saying it is gone already leaves it as it was.
func (m *Manager) Logout(ctx context.Context, session *Session) error {
	api, err := session.api()
	if err != nil {
		return err // never logged out without its keys
	}
	if _, err := api.AuthLogOut(ctx); err != nil && !telegram.IsAuthLost(err) {
		return fmt.Errorf("log out: %w", session.link.whose(err))
	}
	m.pairing.Lock()
	defer m.pairing.Unlock()
	session.halt()
	switch held := m.Get(session.key()); held {
	case session:
		return m.forget(ctx, session)
	case nil: // its client heard of the logout first
		if row, _, err := m.store.endedRow(ctx, session.key()); err != nil || row == nil {
			return err
		}
		return m.forget(ctx, session)
	}
	return nil // paired again meanwhile
}

// logOut logs an authorization out by its keys alone, once the client that held
// them is closed. Keys that nobody signed in with, or that wait for a password still, are
// no login.
func (m *Manager) logOut(ctx context.Context, keys []byte) error {
	held := &session.StorageMemory{}
	if err := held.StoreSession(ctx, keys); err != nil {
		return err
	}
	client := m.newClient(held, func(opts *telegram.Options) { opts.NoUpdates = true })
	return client.Run(ctx, func(ctx context.Context) error {
		_, err := client.API().AuthLogOut(ctx)
		if telegram.IsAuthLost(err) || tgerr.Is(err, "SESSION_PASSWORD_NEEDED") {
			return nil
		}
		return err
	})
}

func startJitter() time.Duration {
	return mathrand.N(START_JITTER)
}
