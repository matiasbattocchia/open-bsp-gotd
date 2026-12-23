package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gotd/td/tgerr"
)

// stillClock makes waits pass at once on a clock of their own, and answers how
// long was slept in all.
func (b *bridge) stillClock() *time.Duration {
	at, slept := time.Unix(1_800_000_000, 0), new(time.Duration)
	b.limits.now = func() time.Time { return at.Add(*slept) }
	b.limits.sleep = func(ctx context.Context, d time.Duration) error {
		*slept += d
		return ctx.Err()
	}
	return slept
}

// flooding is a call Telegram refuses for its rate, with each wait in turn, and
// then takes.
func flooding(waits ...string) (func(context.Context) error, *int) {
	calls := 0
	return func(context.Context) error {
		if calls++; calls <= len(waits) {
			return tgerr.New(420, waits[calls-1])
		}
		return nil
	}, &calls
}

// A wait of 5 seconds or less is sat out, and the call goes through; a longer one
// refuses it with how long, and every call of the family after it without asking
// Telegram, on any owner's session of the account, until it is over. Another
// family, and another account, go on. Catches a burst that keeps knocking on a
// closed door, which Telegram answers with a longer wait.
func TestAFloodHoldsTheAccountsFamilyBack(t *testing.T) {
	b := newBridge(t)
	slept := b.stillClock()
	session, other := b.pair("acme"), b.pair("other")

	call, calls := flooding("FLOOD_WAIT_3")
	if err := b.limited(b.ctx, session, familyHistory, call); err != nil || *calls != 2 || *slept != 3*time.Second {
		t.Errorf("a short wait: %v after %d calls and %v", err, *calls, *slept)
	}
	call, calls = flooding("FLOOD_WAIT_60")
	err := b.limited(b.ctx, session, familyHistory, call)
	var limited *rateLimited
	if !errors.As(err, &limited) || limited.wait != time.Minute || *calls != 1 {
		t.Fatalf("a long wait: %v after %d calls", err, *calls)
	}
	w := httptest.NewRecorder()
	if !limitedAnswer(w, err, nil) || w.Code != http.StatusTooManyRequests || w.Header().Get("Retry-After") != "60" {
		t.Errorf("answered %d, Retry-After %q", w.Code, w.Header().Get("Retry-After"))
	}
	call, calls = flooding()
	if err := b.limited(b.ctx, other, familyHistory, call); !errors.As(err, &limited) || *calls != 0 {
		t.Errorf("the account's other session: %v after %d calls", err, *calls)
	}
	if err := b.limited(b.ctx, session, familySend, call); err != nil {
		t.Errorf("another family: %v", err)
	}
	*slept += time.Minute
	if err := b.limited(b.ctx, session, familyHistory, call); err != nil {
		t.Errorf("once it is over: %v", err)
	}
}

// What the bridge reads for itself waits as long as it is told, however often.
// Catches a catch-up that gives up in a flood and passes over what it was owed.
func TestTheBridgesOwnReadsWaitAFloodOut(t *testing.T) {
	b := newBridge(t)
	slept := b.stillClock()
	call, calls := flooding("FLOOD_WAIT_600", "FLOOD_PREMIUM_WAIT_30", "FLOOD_WAIT_1200")
	if err := b.patient(b.ctx, b.pair("acme"), familySync, call); err != nil || *calls != 4 || *slept != 1830*time.Second {
		t.Errorf("%v after %d calls and %v", err, *calls, *slept)
	}
}

// A group in slow mode holds back what goes to it alone. Catches a busy group that
// keeps the account from writing to anybody.
func TestSlowModeHoldsItsChatAlone(t *testing.T) {
	b := newBridge(t)
	b.stillClock()
	session := b.pair("acme")
	call, _ := flooding("SLOWMODE_WAIT_90")
	var limited *rateLimited
	if err := b.limitedIn(b.ctx, session, familySend, "-100900", call); !errors.As(err, &limited) || limited.wait != 90*time.Second {
		t.Fatalf("answered %v", err)
	}
	call, calls := flooding()
	if err := b.limitedIn(b.ctx, session, familySend, "-100900", call); !errors.As(err, &limited) || *calls != 0 {
		t.Errorf("the group again: %v after %d calls", err, *calls)
	}
	if err := b.limitedIn(b.ctx, session, familySend, "-100901", call); err != nil {
		t.Errorf("another group: %v", err)
	}
}
