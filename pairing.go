package main

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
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
	// How the session's items travel, and where to, for one that is posted to.
	Delivery, WebhookURL string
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
	// The pairings Telegram rates this one with (signIn): its number's; or, by QR, every one
	// that shows a code, and once its own is scanned, itself alone.
	rated string
	// Whether Telegram may hold the account signed in on the pairing's keys, whose it is, by
	// the answer that said so (signs), and until when a code it showed can be scanned. The
	// pairing's own goroutine's.
	signedIn bool
	self     *tg.User
	lapses   time.Time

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
var errLapsed = &pairingFailed{reason: failTimeout, message: "the pairing did not finish in 10 minutes"}

// byQR is what the pairings that show a code are rated by.
const byQR = "qr"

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

// join has the pairing answer another call for its owner's same number: what that one
// asks for is what the pairing asks for from here on. Another owner's does not join it.
func (p *PendingSession) join(ask PairingAsk) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ask.Owner != ask.Owner {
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
		ID: id, phone: ask.Phone, rated: cmp.Or(ask.Phone, byQR), ask: ask, createdAt: m.now(), steps: make(chan pairingStep), changed: make(chan struct{}),
		state: PairingState{Pairing: id, SessionID: id, Status: pairPending},
	}
	m.mu.Lock()
	var other *PendingSession // another owner's, open for the number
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
// person would see a device nobody holds.
func (m *Manager) pair(ctx context.Context, pending *PendingSession) error {
	if err := m.signInHeld(pending.rated, familyCodes); err != nil { // before a client is dialled for it
		return err
	}
	asking, enough := context.WithTimeout(ctx, m.pairingTTL)
	defer enough()
	keys := &session.StorageMemory{}
	scans := tg.NewUpdateDispatcher()
	scanned := qrlogin.OnLoginToken(scans)
	client := m.newClient(keys, func(opts *telegram.Options) { opts.UpdateHandler = scans })
	var self *tg.User
	err := client.Run(ctx, func(ctx context.Context) error {
		var err error
		if pending.phone == "" {
			err = m.signInByQR(ctx, asking, pending, client, scanned)
		} else {
			err = m.signInByPhone(ctx, asking, pending, client)
		}
		if err != nil {
			return err
		}
		if self, err = client.Self(ctx); err != nil && pending.self != nil && !telegram.IsAuthLost(err) {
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
	kept, unread := keys.Bytes(nil)
	if err != nil {
		if pending.signedIn && unread == nil {
			m.finish(func() {
				_ = sleep(m.life, time.Until(pending.lapses))
				m.unlink(pending.asks().Owner, kept)
			})
		}
		return err
	}
	if unread != nil {
		return fmt.Errorf("the pairing left no keys: %w", unread)
	}
	// The account is signed in: from here on it is the session's, whatever becomes of
	// the pairing's time, or of the bridge's.
	return m.completePairing(m.late, pending, self, kept)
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
func (m *Manager) signIn(pending *PendingSession, family callFamily, call func() error) error {
	if err := m.signInHeld(pending.rated, family); err != nil {
		return err
	}
	err := call()
	if wait, flood := floodWait(err); flood {
		m.limits.flood(pending.rated, family, wait)
	}
	return err
}

// signs is signIn for a call that signs the account in. One whose answer was lost may
// have; one Telegram refused, or that wants a password yet, did not.
func (m *Manager) signs(pending *PendingSession, call func() (*tg.AuthAuthorization, error)) error {
	return m.signIn(pending, familySignIns, func() error {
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
func (m *Manager) signInByPhone(ctx, asking context.Context, pending *PendingSession, client *telegram.Client) error {
	phone := pending.phone
	var sent tg.AuthSentCodeClass
	if err := m.signIn(pending, familyCodes, func() (err error) {
		sent, err = client.Auth().SendCode(ctx, phone, auth.SendCodeOptions{})
		return err
	}); err != nil {
		return err
	}
	hash, done, err := m.codeSent(ctx, pending, client, sent)
	if err != nil || done {
		return err
	}
	for {
		step, err := pending.step(asking, pairNeedsCode)
		if err != nil {
			return err
		}
		if step.Resend {
			sent, err := m.resendCode(ctx, pending, client, hash)
			if err != nil {
				if refused := refusedStep(err); refused != nil {
					step.answer <- refused
					continue
				}
				step.answer <- nil
				return err
			}
			if hash, done, err = m.codeSent(ctx, pending, client, sent); err != nil || done {
				step.answer <- nil
				return err
			}
			step.answer <- nil
			continue
		}
		err = m.signs(pending, func() (*tg.AuthAuthorization, error) {
			return client.Auth().SignIn(ctx, phone, *step.Code, hash)
		})
		if refused := refusedStep(err); refused != nil {
			step.answer <- refused
			continue
		}
		if errors.Is(err, auth.ErrPasswordAuthNeeded) {
			err = m.askPassword(ctx, pending, client)
			step.answer <- nil
			if err != nil {
				return err
			}
			return m.signInByPassword(ctx, pending, client)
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
func (m *Manager) resendCode(ctx context.Context, pending *PendingSession, client *telegram.Client, hash string) (sent tg.AuthSentCodeClass, err error) {
	err = m.signIn(pending, familyCodes, func() (err error) {
		sent, err = client.Auth().ResendCode(ctx, pending.phone, hash)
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
func (m *Manager) codeSent(
	ctx context.Context, pending *PendingSession, client *telegram.Client, sent tg.AuthSentCodeClass,
) (hash string, done bool, err error) {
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
			if sent, err = m.resendCode(ctx, pending, client, code.PhoneCodeHash); err != nil {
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
func (m *Manager) askPassword(ctx context.Context, pending *PendingSession, client *telegram.Client) error {
	password, err := client.API().AccountGetPassword(ctx)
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
func (m *Manager) signInByPassword(ctx context.Context, pending *PendingSession, client *telegram.Client) error {
	for {
		step, err := pending.step(ctx, pairNeedsPassword)
		if err != nil {
			return err
		}
		err = m.signs(pending, func() (*tg.AuthAuthorization, error) {
			return client.Auth().Password(ctx, *step.Password)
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
func (m *Manager) signInByQR(
	ctx, asking context.Context, pending *PendingSession, client *telegram.Client, scanned qrlogin.LoggedIn,
) error {
	links := tg.NewClient(telegram.InvokeFunc(func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
		return m.signIn(pending, familySignIns, func() error { return client.Invoke(ctx, input, output) })
	}))
	qr := qrlogin.NewQR(links, m.cfg.AppID, m.cfg.AppHash, qrlogin.Options{Migrate: client.MigrateTo})
	answer, err := qr.Auth(ctx, scanned, func(_ context.Context, link qrlogin.Token) error {
		if asking.Err() != nil {
			return errLapsed
		}
		// Whoever scans it is signed in there and then, before the bridge hears of it.
		pending.signedIn, pending.lapses = true, link.Expires()
		pending.set(func(s *PairingState) { s.QRCode = link.URL() })
		return nil
	})
	if answer != nil {
		pending.self, _ = answer.User.(*tg.User)
	}
	if tgerr.Is(err, "SESSION_PASSWORD_NEEDED") {
		pending.rated = pending.ID
		if err := m.askPassword(ctx, pending, client); err != nil {
			return err
		}
		return m.signInByPassword(ctx, pending, client)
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
	state, _ := p.read()
	if step.awaited() != state.Status {
		return state, notAwaited(state.Status)
	}
	step.answer = make(chan error, 1)
	for {
		state, changed := p.read()
		if state.Status == pairPaired || state.Status == pairError {
			return state, notAwaited(state.Status)
		}
		select {
		case p.steps <- step:
		case <-changed: // another's step may have ended the pairing meanwhile
			continue
		case <-ctx.Done():
			return state, ctx.Err()
		}
		break
	}
	select {
	case err := <-step.answer:
		if err == nil {
			p.settle(ctx, step)
		}
		state, _ = p.read()
		return state, err
	case <-ctx.Done():
		return state, ctx.Err()
	}
}

// settle waits, briefly, for a pairing whose step ended it to say how: its state
// is written once its client is closed.
func (p *PendingSession) settle(ctx context.Context, step pairingStep) {
	if step.Resend {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, PAIRING_FIRST_WAIT)
	defer cancel()
	for {
		state, changed := p.read()
		if state.Status != step.awaited() {
			return
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return
		}
	}
}

// UNLINK_WAIT is how long an authorization no session has is given to log out.
const UNLINK_WAIT = 30 * time.Second

// PAIRING_KEEP is how long the sealer, and then the store, is given to keep what a
// pairing made, tried again meanwhile. Past it the pairing fails, and leaves things as
// they were: the account it signed in is signed out again.
var PAIRING_KEEP = 30 * time.Second

// completePairing keeps the session a pairing made. An account its owner already
// holds is paired again: the old session's client is closed first, so nothing it
// still hears is delivered, and the new one goes on where it was, in the stream and
// in Telegram's updates; its authorization is logged out once the new one is kept.
// Another owner's session of the account is another session, and is not touched.
//
// A consumer the new pairing does not reach, by another delivery or at another
// receiver, hears logged_out, cause "replaced", since nothing more of the session
// reaches it. What it was still owed stays its own: the stream is read on, and the
// outbox's rows go to the receiver they were written for.
//
// The keys, the row and the words are written at once: a bridge that stops here has
// the session whole or has nothing of it. They are sealed before anything else happens,
// so that a sealer out of reach costs the pairing alone: the old session goes on, and
// nothing waits.
//
// A session Telegram ended, whose keys the bridge kept, starts over, as one it never held.
func (m *Manager) completePairing(ctx context.Context, pending *PendingSession, self *tg.User, keys []byte) error {
	ask := pending.asks()
	row := sessionRow{
		key: sessionKey{owner: ask.Owner, address: userAddress(self.ID)}, agentID: ask.AgentID,
		device: hex.EncodeToString(homeKey(ctx, keys).id), windowHours: ask.WindowHours,
		delivery: ask.Delivery, webhookURL: ask.WebhookURL,
	}

	kind, sealed, err := "", []byte(nil), error(nil)
	sealing, enough := context.WithTimeout(ctx, PAIRING_KEEP)
	defer enough()
	if keepErr := m.persist(sealing, "seal of a pairing's keys", func(ctx context.Context) error {
		kind, sealed, err = m.store.seal(ctx, keys, sealAAD(row.key.owner, row.key.address))
		return err
	}); keepErr != nil {
		m.finish(func() { m.unlink(row.key.owner, keys) })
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
	var oldKeys []byte
	keeping, enough := context.WithTimeout(ctx, PAIRING_KEEP)
	defer enough()
	// undo leaves things as they were: the old session goes on, and the account is signed
	// out of the new authorization.
	restore := func() {}
	undo := func(err error) error {
		restore()
		if old != nil && !old.stopped.Load() {
			m.run(old, 0)
		}
		m.finish(func() { m.unlink(row.key.owner, keys) })
		return &pairingFailed{reason: failRejected, message: fmt.Sprintf("the account signed in, and the session could not be kept: it is signed out again: %v", err)}
	}
	if old != nil {
		if !old.stopped.Load() { // an import nobody started is its last holder's still
			oldKeys, _ = old.keys.LoadSession(ctx) // a locked session's cannot be logged out
		}
		if err := m.persist(keeping, "chats", func(ctx context.Context) error { return m.writeChats(ctx, old) }); err != nil {
			return undo(err)
		}
		if row.windowHours == 0 { // it keeps its window unless the pairing asked another
			row.windowHours = int(old.windowHours.Load())
		}
	} else if err := m.persist(keeping, "read of an ended session", func(ctx context.Context) error {
		ended, _, err := m.store.endedRow(ctx, row.key)
		if ended != nil { // Telegram said it knows its key no more, and may
			oldKeys, _ = m.store.Session(row.key.owner, row.key.address).LoadSession(ctx)
		}
		return err
	}); err != nil {
		return undo(err)
	}

	session := m.newSession(row)
	session.learnSelf(self)
	// The rule before the session: one held without the rule its consumer gave would let
	// everything through.
	if old != nil {
		if rule, err := m.store.Filter(ctx, row.key.String()); err == nil {
			restore = func() { m.restoreRule(ctx, row.key.String(), rule) }
		}
	}
	m.pairedRule(ctx, session, ask.Filter, old != nil)
	session.link.noteSaid(wordConnected)
	says := []owed{}
	another := old != nil && !old.sameConsumer(session)
	if another {
		says = append(says, m.words(old, old.word("logged_out", map[string]any{"cause": "replaced"})))
	}
	says = append(says, m.words(session, session.word(wordConnected, map[string]any{"device": row.device})))
	drop := m.store.dropSession(row.key)
	if err := m.persist(keeping, "paired session", func(ctx context.Context) error {
		return m.outbox.keep(ctx, row.key.String(), says, func(ctx context.Context, tx *sql.Tx) error {
			if old == nil {
				if err := drop(ctx, tx); err != nil {
					return err
				}
			}
			if another { // it was told of nobody yet, and holds none of the pictures kept for the other
				if _, err := tx.ExecContext(ctx, `delete from bridge_profiles where session = $1`, row.key.String()); err != nil {
					return err
				}
			}
			return errors.Join(
				m.store.writeAuth(ctx, tx, row.key.String(), kind, sealed),
				m.store.SaveSession(ctx, tx, row),
			)
		})
	}); err != nil {
		return undo(err)
	}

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

	if replaced && oldKeys == nil {
		m.log.Warn("a replaced session is not logged out, its keys closed or never started here: the account lists it until it lapses", "session", row.key)
	}
	if oldKeys != nil {
		m.finish(func() { m.unlink(row.key.owner, oldKeys) })
	}
	return nil
}

// words are lifecycle words as session's consumer is owed them.
func (m *Manager) words(session *Session, words ...SessionEvent) owed {
	says := owed{session: session}
	for _, word := range words {
		if entry, err := m.stream.wordEntry(word); err == nil { // a word of strings always marshals
			says.entries = append(says.entries, entry)
		}
	}
	return says
}

// unlink logs an authorization out of Telegram, on the manager's late time: a replaced
// session's, or one that came to be no session's, by its owner's pairing.
func (m *Manager) unlink(owner string, keys []byte) {
	ctx, cancel := context.WithTimeout(m.late, UNLINK_WAIT)
	defer cancel()
	if err := m.logOut(ctx, keys); err != nil {
		m.log.Warn("an authorization no session has is not logged out: the account lists it until it lapses",
			"owner", owner, "device", hex.EncodeToString(homeKey(ctx, keys).id), "error", err)
	}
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
		Delivery       string `json:"delivery"`
		WebhookURL     string `json:"webhook_url"`
		WindowHours    int    `json:"window_hours"`
		// history_since and no_history are for a platform whose history comes with the
		// pairing: Telegram's is read on demand, and they are ignored.
		Filter *filterRule `json:"filter"`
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
	var ok bool
	if ask.Delivery, ok = s.takesSession(w, req.WindowHours, req.Filter, req.Delivery, req.WebhookURL); !ok {
		return
	}
	ask.WebhookURL = req.WebhookURL
	if ask.Phone == "" && req.PhoneNumber != "" {
		id := randomID()
		writeJSON(w, PairingState{Pairing: id, SessionID: id, Status: pairError, Reason: failPhone, Error: "phone_number has no digits"})
		return
	}
	writeJSON(w, s.manager().Pair(ask).first(r.Context()))
}

// takesSession answers whether a session may be made as it is asked, by a pairing or an
// import, and how its items travel: its window, its rule, and its consumer, which is
// posted to unless it asks to read. Refused, it writes why.
func (s *Server) takesSession(w http.ResponseWriter, window int, filter *filterRule, delivery, webhookURL string) (string, bool) {
	if err := s.checkWindow(window); err != nil {
		apiError(w, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return "", false
	}
	if filter != nil {
		if err := filter.compile(); err != nil {
			apiError(w, http.StatusUnprocessableEntity, "invalid", "filter: "+err.Error(), nil)
			return "", false
		}
	}
	refuse := func(why string) (string, bool) {
		apiError(w, http.StatusBadRequest, "", why, nil)
		return "", false
	}
	switch delivery {
	case "", deliveryPush:
		if webhookURL == "" && s.cfg.OpenBSPURL == "" {
			return refuse("webhook_url is required: this bridge has no OPENBSP_URL to fall back to")
		}
		if webhookURL != "" && !isReceiver(webhookURL) {
			return refuse("webhook_url must be an absolute http(s) URL")
		}
		return deliveryPush, true
	case deliveryPull:
		if webhookURL != "" {
			return refuse("a session that pulls names no webhook_url: nobody is posted to")
		}
		return deliveryPull, true
	}
	return refuse(`delivery must be "push" or "pull"`)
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
