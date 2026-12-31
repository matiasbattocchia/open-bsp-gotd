package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// Pairing signs an account in as a session (API.md, Pairing). Its client is one of
// its own, whose keys live in memory: until Telegram says whose account it is
// there is no session to keep them under. Once it does, that client is closed, the
// keys go to the store with the session's row and the word that says it is
// connected, and the session's own client opens on them.
//
// By phone, Telegram sends a code to the account, and the pairing waits for a
// person to bring it, and a password where the account has one. By QR, the person
// scans, and the password is the same.

// PAIRING_TTL is how long a pairing asks its person for a code, or shows one to be
// scanned; PAIRING_LAST how long past it one that came in time has to sign in, its
// password brought too; PAIRING_FIRST_WAIT how long the call that starts one waits for
// its first state.
const (
	PAIRING_TTL        = 10 * time.Minute
	PAIRING_LAST       = time.Minute
	PAIRING_FIRST_WAIT = 30 * time.Second
)

// Where a pairing stands.
const (
	pairPending       = "pending"
	pairNeedsCode     = "needs_code"
	pairNeedsPassword = "needs_password"
	pairPaired        = "paired"
	pairError         = "error"
)

// Why a pairing failed (API.md, When pairing fails), Telegram's own words beside
// it in error.
const (
	failTimeout       = "timeout"
	failPhone         = "phone_invalid"
	failCodeExpired   = "code_expired"
	failEmailCode     = "email_code_unsupported"
	failEmailSetup    = "email_setup_required"
	failPayment       = "payment_required"
	failCodeType      = "code_type_unsupported"
	failFlood         = "flood"
	failBanned        = "banned"
	failRejected      = "rejected"
	codeInvalid       = "code_invalid"
	passwordInvalid   = "password_invalid"
	stepNotAwaited    = "not_awaiting"
	pairingUnreadable = "Telegram answered a pairing with something the bridge does not read"
)

// PairingAsk is what a pairing asks for.
type PairingAsk struct {
	Owner, AgentID string
	// The number to pair by, in digits; "" pairs by QR.
	Phone       string
	WindowHours int
	Filter      *filterRule
	// How the session's stream is delivered.
	Posted posting
	// The history it asks for: every chat's from then on. Zero: none from before the pairing.
	HistorySince time.Time
}

// DEFAULT_HISTORY_DAYS is how many days back a pairing asks for when its consumer names
// no range.
const DEFAULT_HISTORY_DAYS = 60

// historySince is the history a pairing asks for by its two fields, from now when it
// names neither.
func historySince(since string, none bool, now time.Time) (time.Time, error) {
	switch {
	case since != "" && none:
		return time.Time{}, errors.New("history_since and no_history: one or the other")
	case none:
		return time.Time{}, nil
	case since == "":
		return now.AddDate(0, 0, -DEFAULT_HISTORY_DAYS), nil
	}
	at, err := time.Parse(time.RFC3339, since)
	if err != nil {
		return time.Time{}, errors.New("history_since must be an RFC 3339 time")
	}
	if first := time.UnixMilli(1); at.Before(first) { // all of it: kept in milliseconds, 0 is none
		return first, nil
	}
	return at, nil
}

// PairingCode is how a code was sent: what kind of message carries it, what kind a
// resend would be, how many characters it has when Telegram says, and in how many
// seconds a resend is taken.
type PairingCode struct {
	Type     string `json:"type"`
	NextType string `json:"next_type,omitempty"`
	Length   int    `json:"length,omitempty"`
	Timeout  int    `json:"timeout,omitempty"`
}

// PairingState is what a pairing answers. SessionID is contract 1's name for the
// pairing.
type PairingState struct {
	Pairing      string       `json:"pairing"`
	SessionID    string       `json:"session_id"`
	Status       string       `json:"status"`
	QRCode       string       `json:"qr_code,omitempty"`
	Code         *PairingCode `json:"code,omitempty"`
	PasswordHint string       `json:"password_hint,omitempty"`
	// Set once paired: the account's user id, its number when Telegram names one, the
	// session's key, and whether it replaced a session its owner held for the account.
	Address  string `json:"address,omitempty"`
	Phone    string `json:"phone,omitempty"`
	Session  string `json:"session,omitempty"`
	Replaced *bool  `json:"replaced,omitempty"`
	// Set on error: why, Telegram's words, and when a code may be asked for again.
	Reason     string `json:"reason,omitempty"`
	Error      string `json:"error,omitempty"`
	RetryAfter int    `json:"retry_after,omitempty"`
}

// PendingSession is a pairing under way.
type PendingSession struct {
	ID        string
	createdAt time.Time
	steps     chan pairingStep
	// The number it pairs by, "" by QR. It is the ask's, which another call may change
	// (join) in all but this.
	phone string
	// Somebody scanned the code it shows.
	scanned atomic.Bool
	// Its client and what gotd keeps of it, and the login they are, as the store has it
	// while no session does (unheld.go). Whether Telegram may hold the account signed in by
	// it, and whose account that is, by the answer that said so (signs). The pairing's own
	// goroutine's.
	client   *telegram.Client
	keys     *session.StorageMemory
	login    unheldLogin
	signedIn bool
	self     *tg.User

	mu    sync.Mutex
	ask   PairingAsk
	state PairingState
	// Closed and made anew at every change of state.
	changed chan struct{}
}

// pairingStep is what a person brought: a code, a password, or word that the code
// should be sent again. The pairing answers it once it knows what it did.
type pairingStep struct {
	Code     *string `json:"code"`
	Password *string `json:"password"`
	Resend   bool    `json:"resend"`

	answer chan error
}

// awaited says which state takes the step.
func (s pairingStep) awaited() string {
	if s.Password != nil {
		return pairNeedsPassword
	}
	return pairNeedsCode
}

// stepRefused is a step that left the pairing as it was.
type stepRefused struct {
	status     int
	code       string
	message    string
	retryAfter int
}

func (e *stepRefused) Error() string { return e.message }

// pairingFailed ends a pairing.
type pairingFailed struct {
	reason     string
	message    string
	retryAfter int
}

func (e *pairingFailed) Error() string { return e.message }

// errLapsed is a pairing whose person brought nothing in time.
var errLapsed = &pairingFailed{reason: failTimeout, message: "the pairing did not finish in time"}

// byQR is what the pairings that show a code are rated by.
const byQR = "qr"

// rated names the pairings Telegram rates this one with (signIn): its number's; or, by QR,
// every one that shows a code, and once its own is scanned, itself alone.
func (p *PendingSession) rated() string {
	switch {
	case p.phone != "":
		return p.phone
	case p.scanned.Load():
		return p.ID
	}
	return byQR
}

func (p *PendingSession) set(change func(*PairingState)) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.state.Status == pairPaired || p.state.Status == pairError {
		return
	}
	change(&p.state)
	close(p.changed)
	p.changed = make(chan struct{})
}

func (p *PendingSession) read() (PairingState, <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state, p.changed
}

// asks is what the pairing asks for now.
func (p *PendingSession) asks() PairingAsk {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.ask
}

// open answers whether the pairing goes on.
func (p *PendingSession) open() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state.Status != pairPaired && p.state.Status != pairError
}

// join has the pairing answer another call for its number, by the same owner and for the
// same agent: what that one asks for is what the pairing asks for from here on. No other
// joins it: whoever brings the code would sign in to a session that is somebody else's.
func (p *PendingSession) join(ask PairingAsk) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ask.Owner != ask.Owner || p.ask.AgentID != ask.AgentID {
		return false
	}
	p.ask = ask
	return true
}

// first waits for the pairing's first state: something to show, or its failure.
func (p *PendingSession) first(ctx context.Context) PairingState {
	ctx, cancel := context.WithTimeout(ctx, PAIRING_FIRST_WAIT)
	defer cancel()
	for {
		state, changed := p.read()
		if state.Status != pairPending || state.QRCode != "" {
			return state
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return state
		}
	}
}

// Pair starts a pairing, and answers it: it goes on by itself, for PAIRING_TTL, and
// PAIRING_LAST for what came in time. How it ends is final.
//
// A number has one pairing open at a time. Telegram counts the codes a number is sent,
// and past a few refuses it any for hours, whoever asks: so a call made again, by a
// consumer that did not wait for the first one's answer, is answered the pairing it
// opened, and no other code is asked for.
func (m *Manager) Pair(ask PairingAsk) *PendingSession {
	id := randomID()
	pending := &PendingSession{
		ID: id, phone: ask.Phone, ask: ask, createdAt: m.now(), steps: make(chan pairingStep), changed: make(chan struct{}),
		state: PairingState{Pairing: id, SessionID: id, Status: pairPending},
	}
	m.mu.Lock()
	var other *PendingSession // another owner's or agent's, open for the number
	for id, old := range m.pending {
		if m.now().Sub(old.createdAt) > 3*PAIRING_TTL { // long over, and asked about no more
			delete(m.pending, id)
		} else if ask.Phone != "" && old.phone == ask.Phone && old.open() {
			if old.join(ask) {
				m.mu.Unlock()
				return old
			}
			other = old
		}
	}
	m.pending[id] = pending
	m.mu.Unlock()

	fail := func(failed *pairingFailed) {
		pending.set(func(s *PairingState) {
			*s = PairingState{Pairing: id, SessionID: id, Status: pairError,
				Reason: failed.reason, Error: failed.message, RetryAfter: failed.retryAfter}
		})
	}
	if other != nil {
		fail(&pairingFailed{reason: failFlood, message: "another pairing of this number waits for its code",
			retryAfter: retryAfter(PAIRING_TTL - m.now().Sub(other.createdAt))})
		return pending
	}
	m.finish(func() {
		ctx, cancel := context.WithTimeout(m.life, m.pairingTTL+PAIRING_LAST)
		defer cancel()
		if err := m.pair(ctx, pending); err != nil {
			failed := failure(ctx, err)
			m.log.Warn("a pairing failed", "pairing", id, "reason", failed.reason, "error", err)
			fail(failed)
		}
	})
	return pending
}

// Pending is the pairing an id names, nil for one the bridge does not know.
func (m *Manager) Pending(id string) *PendingSession {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.pending[id]
}

// failure is why a pairing ended, by what ended it.
func failure(ctx context.Context, err error) *pairingFailed {
	var failed *pairingFailed
	if errors.As(err, &failed) {
		return failed
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return errLapsed
	}
	if wait, flood := heldBack(err); flood {
		return &pairingFailed{reason: failFlood, message: err.Error(), retryAfter: retryAfter(wait)}
	}
	reason := failRejected
	switch {
	case tgerr.Is(err, "PHONE_NUMBER_INVALID"):
		reason = failPhone
	case tgerr.Is(err, "PHONE_CODE_EXPIRED"):
		reason = failCodeExpired
	case telegram.IsAccountBanned(err):
		reason = failBanned
	}
	return &pairingFailed{reason: reason, message: err.Error()}
}

// pair is a pairing, start to end: signed in, its client closed, the session kept.
//
// An account that signed in and is no session's in the end is signed out again, and so is
// whoever may have scanned a code the pairing showed, once it can be scanned no more: its
// person would see a device nobody holds (unheld.go).
func (m *Manager) pair(ctx context.Context, pending *PendingSession) error {
	if err := m.signInHeld(pending.rated(), familyCodes); err != nil { // before a client is dialled for it
		return err
	}
	asking, enough := context.WithTimeout(ctx, m.pairingTTL)
	defer enough()
	scans, scanned := tg.NewUpdateDispatcher(), make(chan struct{}, 1)
	scans.OnLoginToken(func(context.Context, tg.Entities, *tg.UpdateLoginToken) error {
		pending.scanned.Store(true)
		select {
		case scanned <- struct{}{}:
		default: // told already
		}
		return nil
	})
	pending.keys = &session.StorageMemory{}
	pending.client = m.newClient(pending.keys, func(opts *telegram.Options) { opts.UpdateHandler = scans })
	var self *tg.User
	err := pending.client.Run(ctx, func(ctx context.Context) error {
		var err error
		if pending.phone == "" {
			err = m.signInByQR(ctx, asking, pending, scanned)
		} else {
			err = m.signInByPhone(ctx, asking, pending)
		}
		if err != nil {
			return err
		}
		if self, err = pending.client.Self(ctx); err != nil && pending.self != nil && !telegram.IsAuthLost(err) {
			// The answer that signed it in said whose account it is.
			m.log.Warn("an account that signed in is not read again", "pairing", pending.ID, "error", err)
			self, err = pending.self, nil
		}
		return err
	})
	switch {
	case self != nil && !telegram.IsAuthLost(err): // it is signed in, however its client closed
		err = nil
	case err == nil: // gotd answers no error for a client that was stopped
		err = errors.Join(ctx.Err(), errors.New("the pairing was cut short"))
	}
	if err == nil {
		// The account is signed in: from here on it is the session's, whatever becomes of
		// the pairing's time, or of the bridge's.
		var keys []byte
		if keys, err = pending.keys.Bytes(nil); err == nil {
			return m.completePairing(m.late, pending, self, keys)
		}
	}
	if pending.signedIn {
		m.endUnheld(pending.login.device)
	} else if err := m.store.dropUnheld(m.late, m.store.DB, pending.login.device); err != nil {
		m.log.Warn("the keys of a pairing nobody signed in to are kept until the next start", "pairing", pending.ID, "error", err)
	}
	return err
}

// signInHeld is the refusal of a call of a sign-in while Telegram holds back those rated
// with it, nil when it does not. No code is asked for while none may be brought.
func (m *Manager) signInHeld(rated string, family callFamily) error {
	wait := m.limits.flooded(rated, familySignIns)
	if family == familyCodes {
		wait = max(wait, m.limits.flooded(rated, familyCodes))
	}
	if wait <= 0 {
		return nil
	}
	return &rateLimited{family: family, wait: wait}
}

// signIn makes a call of a pairing's sign-in: a code asked for, or a code or a password
// brought. Telegram rates them by the number, whoever asks and from whatever client; a
// code to scan, which is nobody's yet, by the bridge that asks. The wait it asks for is
// remembered, and until it ends every pairing it is of is told of it, with nothing asked:
// asking meanwhile makes it longer.
//
// The login it may make is written down first (unheld.go).
func (m *Manager) signIn(ctx context.Context, pending *PendingSession, family callFamily, call func() error) error {
	if err := m.signInHeld(pending.rated(), family); err != nil {
		return err
	}
	if err := m.expectLogin(ctx, pending); err != nil {
		return err
	}
	err := call()
	if wait, flood := floodWait(err); flood {
		m.limits.flood(pending.rated(), family, wait)
	}
	return err
}

// signs is signIn for a call that signs the account in. One whose answer was lost may
// have; one Telegram refused, or that wants a password yet, did not.
func (m *Manager) signs(ctx context.Context, pending *PendingSession, call func() (*tg.AuthAuthorization, error)) error {
	return m.signIn(ctx, pending, familySignIns, func() error {
		answer, err := call()
		var unknown *auth.SignUpRequired
		refused, said := tgerr.As(err)
		pending.signedIn = !(said && refused.Code < 500 || errors.As(err, &unknown) ||
			errors.Is(err, auth.ErrPasswordAuthNeeded) || errors.Is(err, auth.ErrPasswordInvalid))
		if answer != nil {
			pending.self, _ = answer.User.(*tg.User)
		}
		return err
	})
}

// signInByPhone signs in with a code Telegram sends the account, and its password
// when it has one.
func (m *Manager) signInByPhone(ctx, asking context.Context, pending *PendingSession) error {
	phone := pending.phone
	var sent tg.AuthSentCodeClass
	if err := m.signIn(ctx, pending, familyCodes, func() (err error) {
		sent, err = pending.client.Auth().SendCode(ctx, phone, auth.SendCodeOptions{})
		return err
	}); err != nil {
		return err
	}
	hash, done, err := m.codeSent(ctx, pending, sent)
	if err != nil || done {
		return err
	}
	for {
		step, err := pending.step(asking, pairNeedsCode)
		if err != nil {
			return err
		}
		if step.Resend {
			sent, err := m.resendCode(ctx, pending, hash)
			if err != nil {
				if refused := refusedStep(err); refused != nil {
					step.answer <- refused
					continue
				}
				step.answer <- nil
				return err
			}
			if hash, done, err = m.codeSent(ctx, pending, sent); err != nil || done {
				step.answer <- nil
				return err
			}
			step.answer <- nil
			continue
		}
		err = m.signs(ctx, pending, func() (*tg.AuthAuthorization, error) {
			return pending.client.Auth().SignIn(ctx, phone, *step.Code, hash)
		})
		if refused := refusedStep(err); refused != nil {
			step.answer <- refused
			continue
		}
		if errors.Is(err, auth.ErrPasswordAuthNeeded) {
			err = m.askPassword(ctx, pending)
			step.answer <- nil
			if err != nil {
				return err
			}
			return m.signInByPassword(ctx, pending)
		}
		var unknown *auth.SignUpRequired
		if errors.As(err, &unknown) {
			err = &pairingFailed{reason: failRejected, message: "no account has this number, and the bridge signs no one up"}
		}
		step.done(ctx, pending, err)
		return err
	}
}

// resendCode has Telegram send a number's code again, another way.
func (m *Manager) resendCode(ctx context.Context, pending *PendingSession, hash string) (sent tg.AuthSentCodeClass, err error) {
	err = m.signIn(ctx, pending, familyCodes, func() (err error) {
		sent, err = pending.client.Auth().ResendCode(ctx, pending.phone, hash)
		return err
	})
	return sent, err
}

// refusedStep is a step Telegram refused that the pairing outlives, nil for
// anything else.
func refusedStep(err error) *stepRefused {
	if wait, flood := heldBack(err); flood {
		return &stepRefused{status: http.StatusTooManyRequests, code: "rate_limited", message: err.Error(), retryAfter: retryAfter(wait)}
	}
	switch {
	case tgerr.Is(err, "PHONE_CODE_INVALID", "PHONE_CODE_EMPTY"):
		return &stepRefused{status: http.StatusUnprocessableEntity, code: codeInvalid, message: "the code is not the one Telegram sent"}
	case errors.Is(err, auth.ErrPasswordInvalid):
		return &stepRefused{status: http.StatusUnprocessableEntity, code: passwordInvalid, message: "the password is not the account's"}
	case tgerr.Is(err, "SEND_CODE_UNAVAILABLE"):
		return &stepRefused{status: http.StatusUnprocessableEntity, code: "refused", message: "Telegram has no other way to send this code"}
	}
	return nil
}

// codeSent takes in how Telegram sent a code: the pairing waits for it, or fails
// for one the bridge cannot be brought. It answers the code's hash, which signs in
// with it, and whether the account is signed in already.
func (m *Manager) codeSent(ctx context.Context, pending *PendingSession, sent tg.AuthSentCodeClass) (hash string, done bool, err error) {
	for resent := false; ; resent = true {
		code, ok := sent.(*tg.AuthSentCode)
		if !ok {
			switch sent := sent.(type) {
			case *tg.AuthSentCodeSuccess:
				pending.signedIn = true
				return "", true, nil
			case *tg.AuthSentCodePaymentRequired:
				return "", false, &pairingFailed{reason: failPayment, message: "Telegram would only send the code by a paid SMS"}
			default:
				return "", false, fmt.Errorf("%s: %T", pairingUnreadable, sent)
			}
		}
		asked := PairingCode{Timeout: code.Timeout, NextType: nextCodeType(code.NextType)}
		switch kind := code.Type.(type) {
		case *tg.AuthSentCodeTypeApp:
			asked.Type, asked.Length = "app", kind.Length
		case *tg.AuthSentCodeTypeSMS:
			asked.Type, asked.Length = "sms", kind.Length
		case *tg.AuthSentCodeTypeSMSWord, *tg.AuthSentCodeTypeSMSPhrase: // a word, or a few, in place of digits
			asked.Type = "sms"
		case *tg.AuthSentCodeTypeCall:
			asked.Type, asked.Length = "call", kind.Length
		case *tg.AuthSentCodeTypeFlashCall:
			asked.Type = "flash_call"
		case *tg.AuthSentCodeTypeMissedCall:
			asked.Type, asked.Length = "missed_call", kind.Length
		case *tg.AuthSentCodeTypeFragmentSMS:
			asked.Type, asked.Length = "fragment", kind.Length
		case *tg.AuthSentCodeTypeEmailCode:
			return "", false, &pairingFailed{reason: failEmailCode,
				message: "Telegram sent the code to the account's login email, which the bridge does not take: pair by QR"}
		case *tg.AuthSentCodeTypeSetUpEmailRequired:
			return "", false, &pairingFailed{reason: failEmailSetup,
				message: "Telegram asks this account to set a login email first: do it in a Telegram app, or pair by QR"}
		case *tg.AuthSentCodeTypeFirebaseSMS:
			// An SMS only a phone can prove it is there to receive; Telegram sends the
			// code another way when asked again, if it has one.
			if code.NextType == nil || resent {
				return "", false, &pairingFailed{reason: failCodeType, message: "Telegram would send the code only to a phone's own app"}
			}
			if sent, err = m.resendCode(ctx, pending, code.PhoneCodeHash); err != nil {
				return "", false, err
			}
			continue
		default:
			return "", false, &pairingFailed{reason: failCodeType, message: fmt.Sprintf("Telegram sent the code as %s", kind.TypeName())}
		}
		pending.set(func(s *PairingState) { s.Status, s.Code = pairNeedsCode, &asked })
		return code.PhoneCodeHash, false, nil
	}
}

func nextCodeType(next tg.AuthCodeTypeClass) string {
	switch next.(type) {
	case *tg.AuthCodeTypeSMS:
		return "sms"
	case *tg.AuthCodeTypeCall:
		return "call"
	case *tg.AuthCodeTypeFlashCall:
		return "flash_call"
	case *tg.AuthCodeTypeMissedCall:
		return "missed_call"
	case *tg.AuthCodeTypeFragmentSMS:
		return "fragment"
	}
	return ""
}

// askPassword makes the pairing wait for the account's password, with its hint.
func (m *Manager) askPassword(ctx context.Context, pending *PendingSession) error {
	password, err := pending.client.API().AccountGetPassword(ctx)
	if err != nil {
		return err
	}
	pending.set(func(s *PairingState) {
		s.Status, s.PasswordHint, s.Code, s.QRCode = pairNeedsPassword, password.Hint, nil, ""
	})
	return nil
}

// signInByPassword waits for the account's password. It becomes Telegram's proof
// here, in memory, and is kept nowhere.
func (m *Manager) signInByPassword(ctx context.Context, pending *PendingSession) error {
	for {
		step, err := pending.step(ctx, pairNeedsPassword)
		if err != nil {
			return err
		}
		err = m.signs(ctx, pending, func() (*tg.AuthAuthorization, error) {
			return pending.client.Auth().Password(ctx, *step.Password)
		})
		if refused := refusedStep(err); refused != nil {
			step.answer <- refused
			continue
		}
		step.done(ctx, pending, err)
		return err
	}
}

// signInByQR shows a login link, renewed as it lapses, until the person scans it with
// their phone, or asking ends. The last one shown is waited out: a new one is Telegram's
// answer that nobody scanned the one before, which can be scanned no more, so the pairing
// ends knowing whether anybody did.
//
// A wait Telegram asks for holds back new codes. Once somebody scanned one they are signed
// in, and all that is left is to hear who it is: a wait on that is waited out, when it ends
// in the pairing's time.
func (m *Manager) signInByQR(ctx, asking context.Context, pending *PendingSession, scanned qrlogin.LoggedIn) error {
	links := tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		for {
			err := m.signIn(ctx, pending, familySignIns, func() error { return pending.client.Invoke(ctx, input, output) })
			wait, flood := heldBack(err)
			ends, _ := ctx.Deadline()
			if !flood || !pending.scanned.Load() || time.Now().Add(wait).After(ends) {
				return err
			}
			if err := m.limits.wait(ctx, wait); err != nil {
				return err
			}
		}
	}))
	codes := telegramClock{Clock: m.machine, client: pending.client}
	qr := qrlogin.NewQR(links, m.cfg.AppID, m.cfg.AppHash, qrlogin.Options{Clock: codes, Migrate: pending.client.MigrateTo})
	answer, err := qr.Auth(ctx, scanned, func(ctx context.Context, link qrlogin.Token) error {
		if asking.Err() != nil {
			return errLapsed
		}
		// Whoever scans it is signed in there and then, before the bridge hears of it.
		if err := m.showing(ctx, pending, codes.here(link.Expires())); err != nil {
			return err
		}
		pending.signedIn = true
		pending.set(func(s *PairingState) { s.QRCode = link.URL() })
		return nil
	})
	if answer != nil {
		pending.self, _ = answer.User.(*tg.User)
	}
	if tgerr.Is(err, "SESSION_PASSWORD_NEEDED") {
		pending.scanned.Store(true) // whether or not word of it came
		if err := m.askPassword(ctx, pending); err != nil {
			return err
		}
		return m.signInByPassword(ctx, pending)
	}
	return err
}

// step waits for a person's step the state takes; any other is refused.
func (p *PendingSession) step(ctx context.Context, state string) (pairingStep, error) {
	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				return pairingStep{}, errLapsed
			}
			return pairingStep{}, ctx.Err()
		case step := <-p.steps:
			if step.awaited() == state {
				return step, nil
			}
			step.answer <- notAwaited(state)
		}
	}
}

// done answers a step that ended the pairing's part with it. One that signed in is
// answered once the session is kept, so that its caller reads paired.
func (s pairingStep) done(ctx context.Context, pending *PendingSession, err error) {
	if err != nil {
		s.answer <- nil // the state says why
		return
	}
	go func() {
		for {
			state, changed := pending.read()
			if state.Status == pairPaired || state.Status == pairError {
				break
			}
			select {
			case <-changed:
				continue
			case <-ctx.Done():
			case <-time.After(PAIRING_FIRST_WAIT):
			}
			break
		}
		s.answer <- nil
	}()
}

func notAwaited(state string) *stepRefused {
	return &stepRefused{status: http.StatusConflict, code: stepNotAwaited, message: "the pairing is " + state + ", which does not take this"}
}

// take hands the pairing a person's step, and answers the state it left.
func (p *PendingSession) take(ctx context.Context, step pairingStep) (PairingState, error) {
	step.answer = make(chan error, 1)
	for taken := false; !taken; {
		state, changed := p.read()
		if state.Status != step.awaited() {
			return state, notAwaited(state.Status)
		}
		select {
		case p.steps <- step:
			taken = true
		case <-changed: // another's step may have been the one it waited for
		case <-ctx.Done():
			return state, ctx.Err()
		}
	}
	var err error
	select {
	case err = <-step.answer:
		if err == nil {
			p.settle(ctx, step)
		}
	case <-ctx.Done():
		err = ctx.Err()
	}
	state, _ := p.read()
	return state, err
}

// settle waits, briefly, for a pairing whose step ended it to say how: its state
// is written once its client is closed, and its session kept.
func (p *PendingSession) settle(ctx context.Context, step pairingStep) {
	if step.Resend {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, PAIRING_FIRST_WAIT)
	defer cancel()
	for {
		state, changed := p.read()
		if state.Status != step.awaited() && state.Status != pairPending {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// PAIRING_KEEP is how long the sealer, and then the store, is given to keep what a
// pairing made, tried again meanwhile. Past it the pairing fails, unless the store has the
// session after all, and leaves things as they were: the account it signed in is signed out
// again.
var PAIRING_KEEP = 30 * time.Second

// completePairing keeps the session a pairing made. An account its owner already
// holds is paired again: the old session's client is closed first, so nothing it
// still hears is delivered, and the new one goes on where it was, in the stream and
// in Telegram's updates; its login is logged out once the new one is kept (leaveUnheld).
// Another owner's session of the account is another session, and is not touched.
//
// The new pairing says how the stream is delivered from here on, what the old one left in
// it included.
//
// The keys, the row, the rule and the word are written at once: a bridge that stops here has
// the session whole or has nothing of it. The keys are sealed before anything else happens,
// so that a sealer out of reach costs the pairing alone: the old session goes on, and
// nothing waits.
//
// The rule (API.md, Pairing an account again) is the one the pairing named, when it named
// one; else the one kept, when it takes the place of a session its owner held; else none, so
// a rule left under the key does not judge a pairing that named none.
//
// A session Telegram ended, whose keys the bridge kept, starts over, as one it never held.
func (m *Manager) completePairing(ctx context.Context, pending *PendingSession, self *tg.User, keys []byte) error {
	// Its person did their part: it asks for nothing more, and has no code to show.
	pending.set(func(s *PairingState) {
		*s = PairingState{Pairing: pending.ID, SessionID: pending.ID, Status: pairPending}
	})
	ask := pending.asks()
	row := sessionRow{
		key: sessionKey{owner: ask.Owner, address: userAddress(self.ID)}, agentID: ask.AgentID,
		device: hex.EncodeToString(homeKey(ctx, keys).id), windowHours: ask.WindowHours, posted: ask.Posted,
	}

	kind, sealed, err := "", []byte(nil), error(nil)
	sealing, enough := context.WithTimeout(ctx, PAIRING_KEEP)
	defer enough()
	if keepErr := m.persist(sealing, "seal of a pairing's keys", func(ctx context.Context) error {
		kind, sealed, err = m.store.seal(ctx, keys, sealAAD(row.key.owner, row.key.address))
		return err
	}); keepErr != nil {
		m.endUnheld(pending.login.device)
		return &pairingFailed{reason: failRejected, message: fmt.Sprintf("the account signed in, and its keys could not be sealed: it is signed out again: %v", err)}
	}

	m.pairing.Lock() // one at a time, so two pairings of an account take each other's place in order
	defer m.pairing.Unlock()

	old := m.Get(row.key)
	if old != nil {
		old.halt()
		if !m.holds(old) { // it ended by itself meanwhile, and nothing of it is left
			old = nil
		}
	}
	keeping, enough := context.WithTimeout(ctx, PAIRING_KEEP)
	defer enough()
	// undo leaves things as they were: the old session goes on, and the account is signed
	// out of the new authorization.
	undo := func(err error) error {
		if old != nil && !old.stopped.Load() {
			m.run(old, 0)
		}
		m.endUnheld(pending.login.device)
		return &pairingFailed{reason: failRejected, message: fmt.Sprintf("the account signed in, and the session could not be kept: it is signed out again: %v", err)}
	}
	if old != nil {
		if err := m.persist(keeping, "chats", func(ctx context.Context) error { return m.writeChats(ctx, old) }); err != nil {
			return undo(err)
		}
		if row.windowHours == 0 { // it keeps its window unless the pairing asked another
			row.windowHours = int(old.windowHours.Load())
		}
	}

	row.pairedAt = m.now()
	// One that asks for no history is owed what is said from here until the session first
	// connects, and has a place in Telegram's updates: it comes no other way. By Telegram's
	// clock, and from the start of the second, as messages are dated.
	since := ask.HistorySince
	if since.IsZero() {
		since = row.pairedAt.Add(pending.client.ServerTimeOffset()).Truncate(time.Second)
	}
	session := m.newSession(row)
	session.learnSelf(self)
	session.link.noteSaid(wordConnected)
	paired := session.word(wordConnected, map[string]any{"device": row.device})
	drop := m.store.dropSession(row.key)
	var left string // the login it takes the place of, one Telegram ended too, since it may know it after all
	if err := m.persist(keeping, "paired session", func(ctx context.Context) error {
		if unheld, err := m.store.isUnheld(ctx, pending.login.device); err != nil || !unheld {
			return err // a try before this one landed, its answer lost
		}
		return m.stream.Say(ctx, session, paired, func(ctx context.Context, tx *sql.Tx) (err error) {
			if left, err = m.store.leaveUnheld(ctx, tx, row.key); err != nil {
				return err
			}
			if old == nil {
				if err := drop(ctx, tx); err != nil {
					return err
				}
			}
			if ask.Filter != nil || old == nil {
				if err := m.store.writeRule(ctx, tx, row.key.String(), ask.Filter); err != nil {
					return err
				}
			}
			return errors.Join(
				m.store.writeAuth(ctx, tx, row.key.String(), kind, sealed),
				m.store.SaveSession(ctx, tx, row),
				owePast(ctx, tx, row.key.String(), since),
				m.store.dropUnheld(ctx, tx, pending.login.device),
			)
		})
	}); err != nil {
		// The last try may have landed too, and is not guessed at: said to be signed out, the
		// account would be the store's all the same, and the session before it would write
		// over its keys. So the store is asked until it says, or the bridge stops.
		var unheld bool
		if unsaid := m.persist(ctx, "whether a paired session is kept", func(ctx context.Context) (err error) {
			unheld, err = m.store.isUnheld(ctx, pending.login.device)
			return err
		}); unsaid != nil || unheld {
			return undo(err)
		}
	}

	m.store.rereadFilter(row.key.String())
	if ask.Filter != nil {
		rule, err := m.store.Filter(ctx, row.key.String())
		if err == nil {
			err = m.forgetIgnored(ctx, session, rule)
		}
		if err != nil {
			m.log.Error("clearing the activity of the chats a rule ignores", "session", row.key, "error", err)
		}
	}
	m.pushTo(row.key.String(), row.posted) // what the old one left in the stream too
	m.mu.Lock()
	m.sessions[row.key] = session
	m.mu.Unlock()
	m.run(session, 0)
	replaced := old != nil
	pending.set(func(s *PairingState) {
		*s = PairingState{Pairing: pending.ID, SessionID: pending.ID, Status: pairPaired,
			Address: session.Address, Phone: session.phone(), Session: row.key.String(), Replaced: &replaced}
	})
	m.log.Info("a session is paired", "session", row.key, "replaced", replaced)

	if left != "" {
		m.endUnheld(left)
	}
	return nil
}

// digits is a phone number as the bridge writes it: its digits alone.
func digits(raw string) string {
	kept := make([]byte, 0, len(raw))
	for i := range len(raw) {
		if raw[i] >= '0' && raw[i] <= '9' {
			kept = append(kept, raw[i])
		}
	}
	return string(kept)
}

// handleCreateSession is POST /sessions: it starts a pairing, and answers its first
// state.
func (s *Server) handleCreateSession(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Owner string `json:"owner"`
		// contract 1's name for the owner, taken when owner is absent.
		OrganizationID string `json:"organization_id"`
		AgentID        string `json:"agent_id"`
		PhoneNumber    string `json:"phone_number"`
		WindowHours    int    `json:"window_hours"`
		deliveryAsk
		// The history the pairing asks for: from then on (RFC 3339), or none.
		HistorySince string      `json:"history_since"`
		NoHistory    bool        `json:"no_history"`
		Filter       *filterRule `json:"filter"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		badBody(w, err, nil)
		return
	}
	ask := PairingAsk{Owner: req.Owner, AgentID: req.AgentID, Phone: digits(req.PhoneNumber), WindowHours: req.WindowHours, Filter: req.Filter}
	if ask.Owner == "" {
		ask.Owner = req.OrganizationID
	}
	if ask.Owner == "" {
		apiError(w, http.StatusBadRequest, "", "owner is required", nil)
		return
	}
	var err error
	if ask.HistorySince, err = historySince(req.HistorySince, req.NoHistory, s.manager().now()); err != nil {
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
		return
	}
	var ok bool
	if ask.Posted, ok = s.takesSession(w, req.WindowHours, req.Filter, req.deliveryAsk); !ok {
		return
	}
	if ask.Phone == "" && req.PhoneNumber != "" {
		id := randomID()
		writeJSON(w, PairingState{Pairing: id, SessionID: id, Status: pairError, Reason: failPhone, Error: "phone_number has no digits"})
		return
	}
	writeJSON(w, s.manager().Pair(ask).first(r.Context()))
}

// takesSession answers whether a session may be made as it is asked, by a pairing or an
// import: its window, its rule, and its delivery, which it answers. Refused, it writes why.
func (s *Server) takesSession(w http.ResponseWriter, window int, filter *filterRule, ask deliveryAsk) (posting, bool) {
	if err := s.checkWindow(window); err != nil {
		apiError(w, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return posting{}, false
	}
	if filter != nil {
		if err := filter.compile(); err != nil {
			apiError(w, http.StatusUnprocessableEntity, "invalid", "filter: "+err.Error(), nil)
			return posting{}, false
		}
	}
	to, err := ask.posting()
	if err != nil {
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
	}
	return to, err == nil
}

// handlePendingState answers where a pairing stands.
func (s *Server) handlePendingState(w http.ResponseWriter, r *http.Request) {
	pending := s.manager().Pending(r.PathValue("id"))
	if pending == nil {
		apiError(w, http.StatusNotFound, "unknown_pairing", "unknown pairing", nil)
		return
	}
	state, _ := pending.read()
	writeJSON(w, state)
}

// handlePairingStep is what a person brought a pairing that waits for it.
func (s *Server) handlePairingStep(w http.ResponseWriter, r *http.Request) {
	pending := s.manager().Pending(r.PathValue("id"))
	if pending == nil {
		apiError(w, http.StatusNotFound, "unknown_pairing", "unknown pairing", nil)
		return
	}
	var step pairingStep
	if err := json.NewDecoder(r.Body).Decode(&step); err != nil {
		badBody(w, err, nil)
		return
	}
	named := 0
	for _, is := range []bool{step.Code != nil, step.Password != nil, step.Resend} {
		if is {
			named++
		}
	}
	if named != 1 {
		apiError(w, http.StatusBadRequest, "", "a step is one of code, password or resend", nil)
		return
	}
	state, err := pending.take(r.Context(), step)
	var refused *stepRefused
	switch {
	case errors.As(err, &refused):
		var extra map[string]any
		if refused.retryAfter > 0 {
			w.Header().Set("Retry-After", fmt.Sprint(refused.retryAfter))
			extra = map[string]any{"retry_after": refused.retryAfter}
		}
		apiError(w, refused.status, refused.code, refused.message, extra)
	case err != nil:
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
	default:
		writeJSON(w, state)
	}
}
