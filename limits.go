package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/td/tgerr"
)

// What the bridge asks of Telegram is limited per account (whichever owner's
// session asks) and per call family. Telegram refuses a call for its rate
// with the wait it wants (FLOOD_WAIT_X), and while it lasts every call of the
// family is held back here, so a consumer's burst never reaches Telegram and never
// lengthens the wait.
//
// Who asks decides what a wait costs. A consumer's call sits out LIMIT_ABSORB or
// less and is refused a longer one, saying how long: 429 with Retry-After. What
// intake reads for itself must not fail, and waits however long it is told
// (patient).
const LIMIT_ABSORB = 5 * time.Second

// callFamily is a kind of call Telegram rates on its own.
type callFamily string

const (
	// who somebody is: a profile, a handle or a number resolved, the contacts
	familyPeople callFamily = "people"
	// the chats themselves: the list, one read whole, a change to one
	familyChats callFamily = "chats"
	// who is in a chat
	familyMembers callFamily = "members"
	// messages read back
	familyHistory callFamily = "history"
	// a file's bytes
	familyMedia callFamily = "media"
	// whatever a dispatch sends
	familySend callFamily = "send"
	// Telegram's own catch-up
	familySync callFamily = "sync"
	// a number's sign-in: the codes it is sent, and the codes and passwords it brings
	familyCodes   callFamily = "codes"
	familySignIns callFamily = "sign_ins"
)

// limits is every account's record, by family. The zero value is ready; now and
// sleep are a test's clock, nil the wall's.
type limits struct {
	mu    sync.Mutex
	until map[limitKey]time.Time

	now   func() time.Time
	sleep func(context.Context, time.Duration) error
}

type limitKey struct {
	account string
	family  callFamily
}

func (l *limits) clock() time.Time {
	if l.now != nil {
		return l.now()
	}
	return time.Now()
}

func (l *limits) wait(ctx context.Context, d time.Duration) error {
	if l.sleep != nil {
		return l.sleep(ctx, d)
	}
	return sleep(ctx, d)
}

// sleep waits, or answers why ctx ended first.
func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// flooded answers how long the account's family is still held back, zero when it
// is not.
func (l *limits) flooded(account string, family callFamily) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	key := limitKey{account, family}
	until, held := l.until[key]
	if !held {
		return 0
	}
	if wait := until.Sub(l.clock()); wait > 0 {
		return wait
	}
	delete(l.until, key)
	return 0
}

// flood holds the account's family back for as long as Telegram said.
func (l *limits) flood(account string, family callFamily, wait time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.until == nil {
		l.until = make(map[limitKey]time.Time)
	}
	key := limitKey{account, family}
	if until := l.clock().Add(wait); until.After(l.until[key]) {
		l.until[key] = until
	}
}

// floodWait answers how long Telegram says to wait, when that is why it refused.
func floodWait(err error) (time.Duration, bool) {
	if wait, ok := tgerr.AsFloodWait(err); ok {
		return max(wait, time.Second), true
	}
	if refused, ok := tgerr.As(err); ok && refused.IsOneOf("SLOWMODE_WAIT", "FLOOD_TEST_PHONE_WAIT") {
		return max(time.Duration(refused.Argument)*time.Second, time.Second), true
	}
	return 0, false
}

// rateLimited is a call refused for its rate: nothing went out, and wait says when
// to try again.
type rateLimited struct {
	family callFamily
	wait   time.Duration
	cause  error
}

func (e *rateLimited) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("rate limited on %s, retry in %ds: %v", e.family, retryAfter(e.wait), e.cause)
	}
	return fmt.Sprintf("rate limited on %s, retry in %ds", e.family, retryAfter(e.wait))
}

func (e *rateLimited) Unwrap() error { return e.cause }

// heldBack is floodWait, for a call the bridge itself may have held back.
func heldBack(err error) (time.Duration, bool) {
	var limited *rateLimited
	if errors.As(err, &limited) {
		return limited.wait, true
	}
	return floodWait(err)
}

// retryAfter is a wait in the whole seconds Retry-After says, never less than one.
func retryAfter(wait time.Duration) int {
	return max(1, int(math.Ceil(wait.Seconds())))
}

// limited makes call under the session's account's limit, for a consumer: a wait
// of LIMIT_ABSORB or less in all is sat out, one Telegram starts included; a longer
// one is *rateLimited, and nothing went out.
func (m *Manager) limited(ctx context.Context, session *Session, family callFamily, call func(context.Context) error) error {
	return m.under(ctx, session, family, "", LIMIT_ABSORB, call)
}

// limitedIn is limited for a call into chat, which may be waiting by itself: a
// group in slow mode holds its own senders back, never the account's other chats.
func (m *Manager) limitedIn(ctx context.Context, session *Session, family callFamily, chat string, call func(context.Context) error) error {
	return m.under(ctx, session, family, chat, LIMIT_ABSORB, call)
}

// patient makes call under the session's account's limit, for the bridge itself:
// it waits for as long as Telegram says, however often it says it.
func (m *Manager) patient(ctx context.Context, session *Session, family callFamily, call func(context.Context) error) error {
	return m.under(ctx, session, family, "", math.MaxInt64, call)
}

func (m *Manager) under(
	ctx context.Context, session *Session, family callFamily, chat string, most time.Duration, call func(context.Context) error,
) error {
	account := session.Address
	inChat := family + ":" + callFamily(chat)
	var waited time.Duration
	var cause error
	for {
		if wait := max(m.limits.flooded(account, family), m.limits.flooded(account, inChat)); wait > 0 {
			if wait > most-waited {
				return &rateLimited{family: family, wait: wait, cause: cause}
			}
			if err := m.limits.wait(ctx, wait); err != nil {
				return err
			}
			waited += wait
			continue
		}
		err := call(ctx)
		wait, flood := floodWait(err)
		if !flood {
			return session.link.whose(err)
		}
		held := family
		if tgerr.Is(err, "SLOWMODE_WAIT") {
			held = inChat
		}
		m.log.Warn("Telegram rate-limits an account", "session", session.key(), "family", held, "wait", wait, "error", err)
		m.limits.flood(account, held, wait)
		cause = err
	}
}

// limitedAnswer refuses a call for its rate: 429 with Retry-After. It answers
// false, and writes nothing, when err is no rate limit.
func limitedAnswer(w http.ResponseWriter, err error, extra map[string]any) bool {
	var limited *rateLimited
	if !errors.As(err, &limited) {
		return false
	}
	seconds := retryAfter(limited.wait)
	w.Header().Set("Retry-After", strconv.Itoa(seconds))
	body := map[string]any{"retry_after": seconds}
	for key, value := range extra {
		body[key] = value
	}
	apiError(w, http.StatusTooManyRequests, "rate_limited", err.Error(), body)
	return true
}
