package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// newWiredBridge is a bridge whose clients dial a fake Telegram on the wire.
func newWiredBridge(t *testing.T) (*bridge, *fakeTelegram) {
	t.Parallel() // signing in takes a key exchange, most of what these cost
	f := newFakeTelegram(t)
	f.serve()
	b := newBridge(t)
	b.wire(f)
	return b, f
}

// step is one call of a pairing, and where it leaves it. A pairing makes a key first,
// seconds of a processor under -race: on a busy machine the bridge answers `pending`
// before it is made, and is asked again, as a consumer does.
func (b *bridge) step(method, path, body string) (int, PairingState, map[string]any) {
	b.t.Helper()
	for deadline := time.Now().Add(2 * time.Minute); ; time.Sleep(50 * time.Millisecond) {
		resp, raw := b.request(method, path, body)
		var state PairingState
		var plain map[string]any
		_ = json.Unmarshal(raw, &state)
		_ = json.Unmarshal(raw, &plain)
		if state.Status != pairPending || state.QRCode != "" || time.Now().After(deadline) {
			return resp.StatusCode, state, plain
		}
		method, path, body = "GET", "/sessions/pending/"+state.Pairing, ""
	}
}

// signIn pairs the test's account for an owner by phone, asking for whatever more the
// fields say, and answers its session, connected.
func (b *bridge) signIn(f *fakeTelegram, owner string, fields ...string) *Session {
	b.t.Helper()
	f.takesCode("12345", false)
	_, state, _ := b.step("POST", "/sessions", `{`+strings.Join(append(fields, `"delivery":"pull","owner":"`+owner+`","phone_number":"+54 9 11 0000-0100"}`), ","))
	if state.Status != pairNeedsCode {
		b.t.Fatalf("the pairing answered %+v", state)
	}
	status, state, _ := b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
	if status != http.StatusOK || state.Status != pairPaired {
		b.t.Fatalf("the code answered %d %+v", status, state)
	}
	session := b.Get(sessionKey{owner: owner, address: testAddress})
	eventually(b.t, "the session connects", func() bool { return session.state() == stateConnected })
	return session
}

// A phone pairing asks for a code, says how it was sent, takes a wrong one as
// refused and stays as it was, then asks for the password with its hint, takes
// that the same way, and ends paired: the session is connected, and its stream
// starts with one connected naming its device. Catches a wrong code that ends the
// pairing, a password logged or kept, and a session kept without its word.
func TestPairingByPhoneTakesACodeThenAPassword(t *testing.T) {
	b, f := newWiredBridge(t)
	f.takesCode("12345", true)
	status, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","agent_id":"ana","phone_number":"+54 9 11 0000-0100"}`)
	if status != http.StatusOK || state.Status != pairNeedsCode || state.Code == nil ||
		*state.Code != (PairingCode{Type: "app", NextType: "sms", Length: 5, Timeout: 60}) {
		t.Fatalf("the pairing answered %d %+v", status, state)
	}
	if sent := last[*tg.AuthSendCodeRequest](f); sent.PhoneNumber != testPhone {
		t.Errorf("the code was asked for %q", sent.PhoneNumber)
	}
	path := "/sessions/pending/" + state.Pairing
	if status, _, body := b.step("POST", path, `{"password":"early"}`); status != http.StatusConflict || body["code"] != "not_awaiting" {
		t.Errorf("a password before it was asked answered %d %v", status, body)
	}
	if status, _, body := b.step("POST", path, `{"code":"00000"}`); status != http.StatusUnprocessableEntity || body["code"] != "code_invalid" {
		t.Errorf("a wrong code answered %d %v", status, body)
	}
	status, state, _ = b.step("POST", path, `{"code":"12345"}`)
	if status != http.StatusOK || state.Status != pairNeedsPassword || state.PasswordHint != "the usual" {
		t.Fatalf("the code answered %d %+v", status, state)
	}
	if status, _, body := b.step("POST", path, `{"password":"wrong"}`); status != http.StatusUnprocessableEntity || body["code"] != "password_invalid" {
		t.Errorf("a wrong password answered %d %v", status, body)
	}
	status, state, _ = b.step("POST", path, `{"password":"right"}`)
	if status != http.StatusOK || state.Status != pairPaired || state.Address != testAddress || state.Phone != testPhone ||
		state.Session != testKey.String() || state.Replaced == nil || *state.Replaced {
		t.Fatalf("the password answered %d %+v", status, state)
	}

	session := b.Get(testKey)
	eventually(t, "the session connects", func() bool { return session.state() == stateConnected })
	if status := b.status(); status.AgentID != "ana" || status.Address != testAddress || status.Phone != testPhone {
		t.Errorf("the session reads %+v", status)
	}
	time.Sleep(50 * time.Millisecond)
	words := b.words(session)
	if len(words) != 1 || words[0].Event != "connected" || words[0].Extra["device"] != session.Device || session.Device == "" {
		t.Errorf("the stream starts with %+v, the device is %q", words, session.Device)
	}
}

// A code that cannot be brought ends the pairing with a reason of its own: one sent
// to a login email, an account that must first set one up, a paid SMS, a number
// that is not one. Catches a pairing that waits ten minutes for a code nobody will see.
func TestACodeTheBridgeCannotTakeFailsThePairingWithItsReason(t *testing.T) {
	b, f := newWiredBridge(t)
	for reason, answer := range map[string]func(*tg.AuthSendCodeRequest) (bin.Encoder, error){
		"email_code_unsupported": func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
			return &tg.AuthSentCode{Type: &tg.AuthSentCodeTypeEmailCode{EmailPattern: "a***@x", Length: 6}, PhoneCodeHash: "h"}, nil
		},
		"email_setup_required": func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
			return &tg.AuthSentCode{Type: &tg.AuthSentCodeTypeSetUpEmailRequired{}, PhoneCodeHash: "h"}, nil
		},
		"payment_required": func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
			return &tg.AuthSentCodePaymentRequired{StoreProduct: "p", PhoneCodeHash: "h"}, nil
		},
		"code_type_unsupported": func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
			return &tg.AuthSentCode{Type: &tg.AuthSentCodeTypeFirebaseSMS{Length: 5}, PhoneCodeHash: "h"}, nil
		},
		"phone_invalid": func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
			return nil, tgerr.New(400, "PHONE_NUMBER_INVALID")
		},
	} {
		when(f, answer)
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`)
		if state.Status != pairError || state.Reason != reason || state.Error == "" || state.RetryAfter != 0 {
			t.Errorf("%s: answered %+v", reason, state)
		}
	}
	if _, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"none"}`); state.Reason != "phone_invalid" {
		t.Errorf("a number with no digits answered %+v", state)
	}
	if len(b.Sessions("")) != 0 {
		t.Error("a pairing that failed left a session")
	}
}

// A consumer that did not wait for its answer asks again, and is answered the pairing it
// opened, which takes what it asks for now: Telegram sends one code. Another owner's
// pairing of the number is told to wait, with none sent either; and once the pairing is
// over the next one asks for its own. Catches a number locked out of codes for a day by a
// consumer with a short timeout.
func TestAPairingAskedForAgainIsTheOneThatIsOpen(t *testing.T) {
	b, f := newWiredBridge(t)
	f.takesCode("12345", false)
	slow := make(chan struct{})
	when(f, func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
		<-slow
		return &tg.AuthSentCode{Type: &tg.AuthSentCodeTypeApp{Length: 5}, PhoneCodeHash: "hash"}, nil
	})
	gone, hangUp := context.WithCancel(b.ctx)
	req, _ := http.NewRequestWithContext(gone, "POST", b.server.URL+"/sessions",
		strings.NewReader(`{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`))
	req.Header.Set("Authorization", "Bearer t")
	left := make(chan struct{})
	go func() {
		defer close(left)
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	eventually(t, "a code is asked for", func() bool { return f.count("auth.sendCode") == 1 })
	hangUp()
	<-left

	if _, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"other","phone_number":"5491100000100"}`); state.Status != pairError ||
		state.Reason != "flood" || state.RetryAfter <= 0 || state.RetryAfter > 600 {
		t.Errorf("another owner's pairing answers %+v", state)
	}
	again := make(chan PairingState, 1)
	go func() {
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"+54 9 11 0000-0100","window_hours":48}`)
		again <- state
	}()
	time.Sleep(300 * time.Millisecond) // gotd meanwhile sends its call again, twice or more
	close(slow)
	state := <-again
	if _, third, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100","window_hours":48}`); state.Status != pairNeedsCode ||
		third.Pairing != state.Pairing || third.Status != pairNeedsCode {
		t.Fatalf("asked for again it answers %+v, then %+v", state, third)
	}
	if n := f.count("auth.sendCode"); n != 1 {
		t.Errorf("Telegram is asked for %d codes", n)
	}
	if _, state, _ := b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`); state.Status != pairPaired {
		t.Fatalf("the code answers %+v", state)
	}
	if window := b.Get(testKey).windowHours.Load(); window != 48 {
		t.Errorf("the session's window is %d hours", window)
	}
	if _, next, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`); next.Status != pairNeedsCode ||
		next.Pairing == state.Pairing || f.count("auth.sendCode") != 2 {
		t.Errorf("a pairing after it answers %+v, with %d codes asked for", next, f.count("auth.sendCode"))
	}
}

// A number that is being paired for a member of an organization is that member's: a call
// for the same number on another member's behalf, or on the organization's, does not join
// the pairing, nor one of a member's the organization's. It is told to wait, no code is
// sent, and whoever started gets their session. Catches a member who takes a colleague's
// account by asking for its number while the colleague types the code.
func TestAPairingIsJoinedForItsOwnAgentAlone(t *testing.T) {
	const ana, bob = "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"
	for name, who := range map[string]struct{ first, then string }{
		"a colleague's":                      {ana, bob},
		"the organization's over a member's": {ana, ""},
		"a member's over the organization's": {"", bob},
	} {
		t.Run(name, func(t *testing.T) {
			b, f := newWiredBridge(t)
			f.takesCode("12345", false)
			asks := func(agent string) PairingState {
				t.Helper()
				_, state, _ := b.step("POST", "/sessions",
					fmt.Sprintf(`{"delivery":"pull","owner":"acme","agent_id":%q,"phone_number":"5491100000100"}`, agent))
				return state
			}
			mine := asks(who.first)
			if mine.Status != pairNeedsCode {
				t.Fatalf("the pairing answers %+v", mine)
			}
			if theirs := asks(who.then); theirs.Pairing == mine.Pairing || theirs.Status != pairError || theirs.Reason != failFlood ||
				theirs.RetryAfter <= 0 || theirs.RetryAfter > 600 {
				t.Errorf("a call for somebody else answers %+v", theirs)
			}
			if again := asks(who.first); again.Pairing != mine.Pairing || again.Status != pairNeedsCode {
				t.Errorf("the same call made again answers %+v", again)
			}
			if n := f.count("auth.sendCode"); n != 1 {
				t.Errorf("Telegram is asked for %d codes", n)
			}
			if _, state, _ := b.step("POST", "/sessions/pending/"+mine.Pairing, `{"code":"12345"}`); state.Status != pairPaired {
				t.Fatalf("the code answers %+v", state)
			}
			if session := b.Get(testKey); session == nil || session.AgentID != who.first {
				t.Errorf("the session is %+v, not of %q", session, who.first)
			}
		})
	}
}

// The wait Telegram asks for before it sends a number another code is remembered: until
// it ends every pairing of the number is told what is left of it, and Telegram is not
// asked. One it asks for on the codes brought holds back both. Catches a flood made
// longer by whoever is told of it.
func TestAFloodOnCodesIsRemembered(t *testing.T) {
	b, f := newWiredBridge(t)
	var past atomic.Int64
	b.limits.now = func() time.Time { return time.Now().Add(time.Duration(past.Load())) }
	pair := func(owner string) PairingState {
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"`+owner+`","phone_number":"5491100000100"}`)
		return state
	}
	when(f, func(*tg.AuthSendCodeRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_3600") })
	if state := pair("acme"); state.Reason != "flood" || state.RetryAfter != 3600 {
		t.Fatalf("a flood answers %+v", state)
	}
	past.Store(int64(20 * time.Minute))
	for _, owner := range []string{"acme", "other", "acme"} {
		if state := pair(owner); state.Status != pairError || state.Reason != "flood" || state.RetryAfter > 2400 || state.RetryAfter < 2300 {
			t.Errorf("while it lasts, %s's pairing answers %+v", owner, state)
		}
	}
	if n := f.count("auth.sendCode"); n != 1 {
		t.Errorf("Telegram is asked %d times", n)
	}

	past.Store(int64(61 * time.Minute))
	f.takesCode("12345", false)
	state := pair("acme")
	if state.Status != pairNeedsCode {
		t.Fatalf("once it ended a pairing answers %+v", state)
	}
	when(f, func(*tg.AuthResendCodeRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_60") })
	when(f, func(*tg.AuthSignInRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_7200") })
	path := "/sessions/pending/" + state.Pairing
	for _, step := range []string{`{"resend":true}`, `{"resend":true}`, `{"code":"12345"}`, `{"code":"12345"}`} {
		if status, _, body := b.step("POST", path, step); status != http.StatusTooManyRequests || body["code"] != "rate_limited" {
			t.Errorf("%s answers %d %v", step, status, body)
		}
	}
	if resent, brought := f.count("auth.resendCode"), f.count("auth.signIn"); resent != 1 || brought != 1 {
		t.Errorf("Telegram is asked for %d resends and brought %d codes", resent, brought)
	}
}

// An account that signed in, and that the bridge then cannot tell whose it is, is signed
// out again; one the sign-in's own answer names is paired by it. Catches a device in the
// account's list that nobody holds, and a code spent for nothing.
func TestASignInThatIsNotFinishedIsSignedOut(t *testing.T) {
	b, f := newWiredBridge(t)
	f.takesCode("12345", false)
	named := false
	whenBy(f, func(_ *tg.AuthSignInRequest, key string) (bin.Encoder, error) {
		f.admit(key)
		if named {
			return &tg.AuthAuthorization{User: f.who()}, nil
		}
		return &tg.AuthAuthorization{User: &tg.UserEmpty{ID: testUser}}, nil
	})
	signedOut := make(chan string, 1)
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		f.end(key)
		signedOut <- key
		return &tg.AuthLoggedOut{}, nil
	})
	var fails atomic.Bool
	whenBy(f, func(_ *tg.UsersGetUsersRequest, key string) (bin.Encoder, error) {
		if fails.Load() {
			return nil, tgerr.New(500, "RPC_CALL_FAIL")
		}
		return &tg.UserClassVector{Elems: []tg.UserClass{f.who()}}, nil
	})
	fails.Store(true)
	bring := func() PairingState {
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`)
		_, state, _ = b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
		return state
	}
	if state := bring(); state.Status != pairError {
		t.Fatalf("a sign-in that names nobody answers %+v", state)
	}
	select {
	case <-signedOut:
	case <-time.After(20 * time.Second):
		t.Fatal("the account stays signed in")
	}
	named = true
	if state := bring(); state.Status != pairPaired || state.Address != testAddress {
		t.Errorf("a sign-in that names its account answers %+v", state)
	}
	fails.Store(false)
}

// A code only an official app could receive is asked for again, once, as the kind
// Telegram has left; and a resend a person asks for renews the code. Catches a
// pairing that fails for an SMS that would have come, and a sign-in with the hash
// of a code that was replaced.
func TestACodeIsSentAgain(t *testing.T) {
	b, f := newWiredBridge(t)
	f.takesCode("12345", false)
	when(f, func(*tg.AuthSendCodeRequest) (bin.Encoder, error) {
		return &tg.AuthSentCode{Type: &tg.AuthSentCodeTypeFirebaseSMS{Length: 5}, PhoneCodeHash: "first", NextType: &tg.AuthCodeTypeCall{}}, nil
	})
	when(f, func(req *tg.AuthResendCodeRequest) (bin.Encoder, error) {
		if req.PhoneCodeHash == "first" {
			return &tg.AuthSentCode{Type: &tg.AuthSentCodeTypeSMSWord{}, PhoneCodeHash: "second"}, nil
		}
		return nil, tgerr.New(406, "SEND_CODE_UNAVAILABLE")
	})
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`)
	if state.Status != pairNeedsCode || state.Code.Type != "sms" || state.Code.Length != 0 {
		t.Fatalf("answered %+v", state)
	}
	path := "/sessions/pending/" + state.Pairing
	if status, _, body := b.step("POST", path, `{"resend":true}`); status != http.StatusUnprocessableEntity || body["code"] != "refused" {
		t.Errorf("a resend Telegram has no way to make answered %d %v", status, body)
	}
	if _, state, _ := b.step("POST", path, `{"code":"12345"}`); state.Status != pairPaired {
		t.Fatalf("the code answered %+v", state)
	}
	if hash := last[*tg.AuthSignInRequest](f).PhoneCodeHash; hash != "second" {
		t.Errorf("signed in with the hash %q", hash)
	}
}

// A pairing with no number answers a login link, and ends when the account's phone
// accepts it; with a password it asks for that after the scan. Catches a QR pairing
// that never notices the scan.
func TestPairingByQRWaitsForTheScan(t *testing.T) {
	b, f := newWiredBridge(t)
	f.takesPassword()
	scanned := false
	var key string
	whenBy(f, func(_ *tg.AuthExportLoginTokenRequest, by string) (bin.Encoder, error) {
		if key = by; scanned {
			return nil, tgerr.New(401, "SESSION_PASSWORD_NEEDED")
		}
		return &tg.AuthLoginToken{Token: []byte("token"), Expires: int(time.Now().Add(30 * time.Second).Unix())}, nil
	})
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`)
	if state.Status != pairPending || state.QRCode != "tg://login?token=dG9rZW4=" {
		t.Fatalf("answered %+v", state)
	}
	scanned = true
	f.push(key, &tg.UpdateLoginToken{})
	path := "/sessions/pending/" + state.Pairing
	eventually(t, "the pairing asks for the password", func() bool {
		_, state, _ := b.step("GET", path, "")
		return state.Status == pairNeedsPassword && state.QRCode == ""
	})
	b.step("POST", path, `{"password":"wrong"}`)
	if _, state, _ := b.step("POST", path, `{"password":"right"}`); state.Status != pairPaired {
		t.Errorf("the password answered %+v", state)
	}
}

// scan is a phone that reads the code a pairing shows.
type scan struct {
	mu   sync.Mutex
	key  string // the pairing's
	done bool
	told bool // the pairing was answered whose account it is
	// What the pairing is answered once its code is scanned, the account when nil.
	answer bin.Encoder
	// Somebody scans the first code right after the pairing was given the second.
	late  bool
	shown map[string]bool
	ended map[string]bool // the keys logged out
}

// takesScans makes the fake show codes, each for lives, and log out who asks.
func (f *fakeTelegram) takesScans(lives time.Duration) *scan {
	s := &scan{shown: map[string]bool{}, ended: map[string]bool{}}
	whenBy(f, func(_ *tg.AuthExportLoginTokenRequest, key string) (bin.Encoder, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.key = key
		switch {
		case s.done && s.answer != nil:
			return s.answer, nil
		case s.done:
			s.told = true
			return &tg.AuthLoginTokenSuccess{Authorization: &tg.AuthAuthorization{User: f.who()}}, nil
		case s.late && s.shown[key]:
			f.admit(key)
		}
		s.shown[key] = true
		return &tg.AuthLoginToken{Token: []byte("token"), Expires: int(time.Now().Add(lives).Unix())}, nil
	})
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		f.end(key)
		s.mu.Lock()
		defer s.mu.Unlock()
		s.ended[key] = true
		return &tg.AuthLoggedOut{}, nil
	})
	return s
}

// scans signs the account in on the pairing's key, as a scan does before the pairing hears
// of it, which told makes it.
func (f *fakeTelegram) scans(s *scan, told bool) {
	s.mu.Lock()
	s.done = true
	key := s.key
	s.mu.Unlock()
	f.admit(key)
	if told {
		f.push(key, &tg.UpdateLoginToken{})
	}
}

func (s *scan) toldWhose() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.told
}

func (s *scan) loggedOut() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.ended[s.key]
}

// A stop that comes between the scan and the save cuts neither the save nor the logout: an
// account the pairing knows is a session of the next start, and one it does not know yet is
// logged out. Catches a login in the account's list that no session here has.
func TestAStopLeavesNoLoginUnheld(t *testing.T) {
	t.Run("signed in", func(t *testing.T) {
		b, f := newWiredBridge(t)
		code := f.takesScans(30 * time.Second)
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`)
		if state.QRCode == "" {
			t.Fatalf("answered %+v", state)
		}
		pending := b.Pending(state.Pairing)
		asked, once := make(chan struct{}), sync.Once{}
		when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
			if code.toldWhose() { // gotd asks too, as its line comes up
				once.Do(func() { close(asked) })
			}
			return lineDrops{}, nil
		})
		f.scans(code, true)
		<-asked
		b.restart(func() {
			when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
				return &tg.UserClassVector{Elems: []tg.UserClass{f.who()}}, nil
			})
		})
		if b.Get(testKey) == nil {
			state, _ = pending.read()
			t.Fatalf("no session is kept (logged out: %v): %+v", code.loggedOut(), state)
		}
		eventually(t, "it connects", func() bool { return b.Get(testKey).state() == stateConnected })
		if code.loggedOut() {
			t.Error("it is logged out too")
		}
	})
	t.Run("not known yet", func(t *testing.T) {
		b, f := newWiredBridge(t)
		code := f.takesScans(30 * time.Second)
		code.answer = lineDrops{}
		if _, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`); state.QRCode == "" {
			t.Fatalf("answered %+v", state)
		}
		shown := f.count("auth.exportLoginToken")
		f.scans(code, true)
		eventually(t, "the sign-in is asked for", func() bool { return f.count("auth.exportLoginToken") > shown })
		b.close()
		if !code.loggedOut() {
			t.Error("the account stays signed in")
		}
		b.open()
	})
}

// dies ends the process as a kill does: nothing it was doing reaches Telegram or the store
// any more.
func (b *bridge) dies() {
	b.enough()
	b.restart()
}

// unheld is the devices to log out, as the store has them.
func (b *bridge) unheld() (devices []string) {
	b.t.Helper()
	rows, err := b.store.DB.Query(`select device from bridge_unheld`)
	if err != nil {
		b.t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var device string
		if err := rows.Scan(&device); err != nil {
			b.t.Fatal(err)
		}
		devices = append(devices, device)
	}
	return devices
}

// Until when a code can be scanned is Telegram's to say, whatever the machine's clock is:
// a login is not forgotten while its code still can be, nor waited for long after, and a
// code is shown for as long as it lives. Catches a device in the account's list that nobody
// holds, of a machine whose clock is ahead, and a new code every second there.
func TestACodeLapsesByTelegramsClock(t *testing.T) {
	for name, off := range map[string]time.Duration{"ahead": time.Hour, "behind": -time.Hour} {
		t.Run(name, func(t *testing.T) {
			b, f := newWiredBridge(t)
			b.off, b.sealer = off, &fileSealer{path: writeKey(t, t.TempDir(), "key")}
			b.restart()
			code := f.takesScans(8 * time.Second)
			if _, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`); state.QRCode == "" {
				t.Fatalf("answered %+v", state)
			}
			time.Sleep(1500 * time.Millisecond)
			if codes := f.count("auth.exportLoginToken"); codes != 1 {
				t.Errorf("%d codes are shown while the first lives", codes)
			}
			b.dies()
			time.Sleep(1500 * time.Millisecond) // whoever forgets it too early, does
			f.scans(code, false)
			eventually(t, "whoever scanned it is logged out", func() bool { return !f.knows(code.key) })
			eventually(t, "none is left", func() bool { return len(b.unheld()) == 0 })
		})
	}
}

// An account that lives at another data center is signed in there: the pairing goes after it
// with a key of that one's, which is the login to log out from then on, and the session's in
// the end. Catches a session that opens at the data center it was paired through, and a
// device nobody holds that is asked to log out where Telegram does not know it.
func TestAScanFromAnotherDataCenter(t *testing.T) {
	pairs := func(t *testing.T, answer func(b *bridge, f *fakeTelegram, key string) bin.Encoder) (*bridge, *fakeTelegram, string) {
		t.Parallel()
		f := newFakeTelegram(t)
		f.serve(4)
		b := newBridge(t)
		b.wire(f)
		scanned := f.livesAt(4)
		whenBy(f, func(req *tg.AuthImportLoginTokenRequest, key string) (bin.Encoder, error) {
			if string(req.Token) != "moved" {
				return nil, tgerr.New(400, "AUTH_TOKEN_INVALID")
			}
			if left := b.unheld(); len(left) != 1 || left[0] != key {
				t.Errorf("to log out are %v as %s signs in", left, key)
			}
			f.admit(key)
			return answer(b, f, key), nil
		})
		whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
			f.end(key)
			return &tg.AuthLoggedOut{}, nil
		})
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`)
		if state.QRCode == "" {
			t.Fatalf("answered %+v", state)
		}
		scanned()
		return b, f, "/sessions/pending/" + state.Pairing
	}
	t.Run("is a session there", func(t *testing.T) {
		var home string
		b, f, path := pairs(t, func(_ *bridge, f *fakeTelegram, key string) bin.Encoder {
			home = key
			return &tg.AuthLoginTokenSuccess{Authorization: &tg.AuthAuthorization{User: f.who()}}
		})
		eventually(t, "it is paired", func() bool {
			_, state, _ := b.step("GET", path, "")
			return state.Status == pairPaired
		})
		eventually(t, "it connects", func() bool { return b.Get(testKey).state() == stateConnected })
		session := b.Get(testKey)
		if key := homeKey(b.ctx, b.keysOf(session)); session.Device != home || hexOf(key.id) != home || key.dc != 4 {
			t.Errorf("the session is %s, on key %s of data center %d, not %s", session.Device, hexOf(key.id), key.dc, home)
		}
		eventually(t, "none is left", func() bool { return len(b.unheld()) == 0 })
		if !f.knows(home) {
			t.Error("the session is logged out")
		}
	})
	t.Run("is logged out there", func(t *testing.T) {
		signed := make(chan string, 1)
		b, f, _ := pairs(t, func(_ *bridge, _ *fakeTelegram, key string) bin.Encoder {
			signed <- key
			return lineDrops{}
		})
		home := <-signed
		b.dies()
		eventually(t, "the login is ended", func() bool { return !f.knows(home) })
		eventually(t, "none is left", func() bool { return len(b.unheld()) == 0 })
	})
}

// A login that no session holds is logged out by the next start when this one could not: of
// a pairing whose process was killed before it was kept, once its code can be scanned no
// more, or of a session another pairing took the place of. The one a session holds is let
// be. Catches a device in the account's list that nobody holds, whatever becomes of the
// process that made it.
func TestTheNextStartEndsTheLoginsNobodyHolds(t *testing.T) {
	b, f := newWiredBridge(t)
	b.sealer = &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	b.restart()
	code := f.takesScans(3 * time.Second)
	if _, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`); state.QRCode == "" {
		t.Fatalf("answered %+v", state)
	}
	b.dies()
	f.scans(code, false) // while the code can be
	eventually(t, "whoever scanned it is logged out", code.loggedOut)
	eventually(t, "it is not to be again", func() bool { return len(b.unheld()) == 0 })

	first := b.signIn(f, "acme")
	var refused atomic.Bool
	refused.Store(true)
	out := make(chan string, 9)
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		if refused.Load() {
			return nil, tgerr.New(500, "RPC_CALL_FAIL")
		}
		f.end(key)
		out <- key
		return &tg.AuthLoggedOut{}, nil
	})
	asked := f.count("auth.logOut")
	b.signIn(f, "acme")
	eventually(t, "the old login is asked to end", func() bool { return f.count("auth.logOut") > asked })
	b.dies()
	eventually(t, "and at the next start", func() bool { return f.count("auth.logOut") > asked+1 })
	refused.Store(false)
	b.restart()
	eventually(t, "it is logged out once Telegram takes it", func() bool { return len(out) > 0 })
	if key := <-out; key != first.Device {
		t.Errorf("logged out %s, not %s", key, first.Device)
	}
	eventually(t, "none is left", func() bool { return len(b.unheld()) == 0 })
	b.restart()
	eventually(t, "the session is connected", func() bool { return b.Get(testKey).state() == stateConnected })
	if len(out) != 0 {
		t.Errorf("%s is logged out too", <-out)
	}
}

// A stop closes its sessions and says so while a logout waits for Telegram, and waits for
// that no longer than SHUTDOWN_WAIT: the next start logs it out. Catches a stop that a
// Telegram out of reach holds up, killed before it has said a word.
func TestAStopClosesItsSessionsWhileALogoutWaits(t *testing.T) {
	b, f := newWiredBridge(t)
	first := b.signIn(f, "acme")
	unanswered := func() (cut func()) { // Telegram takes a logout, and says nothing until cut
		hold := make(chan struct{})
		when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) {
			<-hold
			return lineCut{}, nil
		})
		return sync.OnceFunc(func() { close(hold) })
	}
	cut := unanswered()
	defer func() { cut() }()
	session := b.signIn(f, "acme")
	eventually(t, "the old login is asked to end", func() bool { return f.count("auth.logOut") > 0 })

	b.stopWait = time.Minute
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		b.Stop()
	}()
	eventually(t, "the session says its link is down", func() bool {
		said := b.said(session)
		return said[len(said)-1] == "disconnected"
	})
	b.mu.Lock()
	if b.unfinished == 0 {
		t.Error("it says so once the logout is over")
	}
	b.mu.Unlock()
	b.enough()
	<-stopped
	if said := b.said(session); said[len(said)-1] != "disconnected" || said[len(said)-2] != "connected" {
		t.Errorf("the stream says %v", said)
	}

	cut()
	cut = unanswered()
	asked := f.count("auth.logOut")
	b.restart()
	eventually(t, "the next start asks for it again", func() bool { return f.count("auth.logOut") > asked })
	b.stopWait = 100 * time.Millisecond
	began := time.Now()
	b.Stop()
	if took := time.Since(began); took > UNLINK_WAIT/2 {
		t.Errorf("the stop took %s", took)
	}
	cut()
	out := make(chan string, 9)
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		out <- key
		return &tg.AuthLoggedOut{}, nil
	})
	b.restart()
	eventually(t, "the start after logs it out", func() bool { return len(out) > 0 })
	if key := <-out; key != first.Device {
		t.Errorf("the start after logs out %s, not %s", key, first.Device)
	}
}

// A code scanned in time counts, though the pairing's time ended before it heard of it; and
// a pairing nobody scanned in time ends once its last code can be scanned no more, and its
// key is logged out, in case somebody did. Catches a login nobody holds, and a scan answered
// as if there had been none.
func TestAScanInTheLastMomentCounts(t *testing.T) {
	b, f := newWiredBridge(t)
	var code *scan
	// pairs shows a code that outlives the pairing's time. A busy machine may take all of it
	// to show the first one: it is given more, then.
	pairs := func() string {
		for b.pairingTTL = time.Second; ; b.pairingTTL *= 2 {
			code = f.takesScans(b.pairingTTL + 2*time.Second)
			_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`)
			if state.QRCode != "" {
				return "/sessions/pending/" + state.Pairing
			}
			if state.Reason != failTimeout {
				t.Fatalf("answered %+v", state)
			}
		}
	}
	ends := func(path string) (state PairingState) {
		eventually(t, "the pairing ends", func() bool {
			_, state, _ = b.step("GET", path, "")
			return state.Status == pairPaired || state.Status == pairError
		})
		return state
	}

	path := pairs()
	time.Sleep(b.pairingTTL)
	f.scans(code, false)
	if state := ends(path); state.Status != pairPaired || state.Address != testAddress {
		t.Errorf("a scan in the last moment answers %+v", state)
	}

	path = pairs()
	code.mu.Lock()
	code.late = true
	code.mu.Unlock()
	if state := ends(path); state.Reason != failTimeout {
		t.Errorf("with no scan in time it answers %+v", state)
	}
	eventually(t, "whoever scanned it later is logged out", func() bool { return code.loggedOut() })
	if state := ends(path); state.Reason != failTimeout {
		t.Errorf("and later, %+v", state)
	}
}

// A wait Telegram asks for by QR is remembered as one by number is: another code is not
// asked for by any pairing, nor another password brought by the one that was told. A
// number's pairings, and the QR of whoever scanned nothing yet, go on. Catches a wait made
// longer by asking.
func TestAFloodByQRIsRemembered(t *testing.T) {
	b, f := newWiredBridge(t)
	var past atomic.Int64
	b.limits.now = func() time.Time { return time.Now().Add(time.Duration(past.Load())) }
	pair := func(more string) PairingState {
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"`+more+`}`)
		return state
	}
	when(f, func(*tg.AuthExportLoginTokenRequest) (bin.Encoder, error) {
		return nil, tgerr.New(420, "FLOOD_WAIT_3600")
	})
	if state := pair(""); state.Reason != failFlood || state.RetryAfter != 3600 {
		t.Fatalf("a flood answers %+v", state)
	}
	past.Store(int64(20 * time.Minute))
	if state := pair(""); state.Reason != failFlood || state.RetryAfter > 2400 || state.RetryAfter < 2300 {
		t.Errorf("while it lasts, another pairing answers %+v", state)
	}
	if n := f.count("auth.exportLoginToken"); n != 1 {
		t.Errorf("Telegram is asked %d times", n)
	}
	f.takesCode("12345", false)
	if state := pair(`,"phone_number":"5491100000100"`); state.Status != pairNeedsCode {
		t.Errorf("by number, a pairing answers %+v", state)
	}

	past.Store(int64(61 * time.Minute))
	scanned := map[string]bool{}
	var key string
	whenBy(f, func(_ *tg.AuthExportLoginTokenRequest, by string) (bin.Encoder, error) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if key = by; scanned[key] {
			return nil, tgerr.New(401, "SESSION_PASSWORD_NEEDED")
		}
		return &tg.AuthLoginToken{Token: []byte("token"), Expires: int(time.Now().Add(30 * time.Second).Unix())}, nil
	})
	when(f, func(*tg.AuthCheckPasswordRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_600") })
	state := pair("")
	if state.QRCode == "" {
		t.Fatalf("once it ended a pairing answers %+v", state)
	}
	f.mu.Lock()
	scanned[key] = true
	f.mu.Unlock()
	f.push(key, &tg.UpdateLoginToken{})
	path := "/sessions/pending/" + state.Pairing
	eventually(t, "it asks for the password", func() bool {
		_, state, _ := b.step("GET", path, "")
		return state.Status == pairNeedsPassword
	})
	for range 2 {
		if status, _, body := b.step("POST", path, `{"password":"right"}`); status != http.StatusTooManyRequests || body["code"] != "rate_limited" {
			t.Errorf("a password answers %d %v", status, body)
		}
	}
	if n := f.count("auth.checkPassword"); n != 1 {
		t.Errorf("Telegram is brought %d passwords", n)
	}
	if state := pair(""); state.QRCode == "" {
		t.Errorf("another account's pairing answers %+v", state)
	}
}

// A wait on new codes, which another's pairing was told of, is none for a code that was
// scanned: its pairing hears who scanned it, and finishes, a short wait of its own sat out.
// Catches a person told that the pairing failed, for somebody else's flood, after they
// scanned.
func TestAScannedCodeOutlivesAnothersFlood(t *testing.T) {
	b, f := newWiredBridge(t)
	code := f.takesScans(30 * time.Second)
	pair := func() PairingState {
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme"}`)
		return state
	}
	shown := pair()
	if shown.QRCode == "" {
		t.Fatalf("answered %+v", shown)
	}
	var finishing atomic.Int64
	whenBy(f, func(_ *tg.AuthExportLoginTokenRequest, key string) (bin.Encoder, error) {
		switch {
		case key != code.key:
			return nil, tgerr.New(420, "FLOOD_WAIT_3600")
		case finishing.Add(1) == 1:
			return nil, tgerr.New(420, "FLOOD_WAIT_1")
		}
		return &tg.AuthLoginTokenSuccess{Authorization: &tg.AuthAuthorization{User: f.who()}}, nil
	})
	if state := pair(); state.Reason != failFlood {
		t.Fatalf("another's pairing answers %+v", state)
	}
	f.scans(code, true)
	var state PairingState
	eventually(t, "the pairing ends", func() bool {
		_, state, _ = b.step("GET", "/sessions/pending/"+shown.Pairing, "")
		return state.Status == pairPaired || state.Status == pairError
	})
	if state.Status != pairPaired {
		t.Errorf("once scanned it is %+v", state)
	}
	asked := f.count("auth.exportLoginToken")
	if state := pair(); state.Reason != failFlood || f.count("auth.exportLoginToken") != asked {
		t.Errorf("a new code: %+v", state)
	}
}

// An account Telegram names no number for is paired all the same: nothing says a phone,
// and `self` in the rule it was paired with opens its own chat alone, which only the scan
// told. Catches an account named by its number, and a rule that waits for an address its
// consumer has not been told.
func TestAnAccountIsNamedByItsID(t *testing.T) {
	b, f := newWiredBridge(t)
	f.account.Phone = ""
	whenBy(f, func(_ *tg.AuthExportLoginTokenRequest, by string) (bin.Encoder, error) {
		f.admit(by)
		return &tg.AuthLoginTokenSuccess{Authorization: &tg.AuthAuthorization{User: f.who()}}, nil
	})
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","filter":{"revision":"r1","mode":"none","watch":["self"]}}`)
	eventually(t, "it is paired", func() bool {
		_, state, _ = b.step("GET", "/sessions/pending/"+state.Pairing, "")
		return state.Status != pairPending
	})
	if state.Status != pairPaired || state.Address != testAddress || state.Session != testKey.String() || state.Phone != "" {
		t.Fatalf("the pairing answered %+v", state)
	}
	session := b.Get(testKey)
	eventually(t, "the session connects", func() bool { return session.state() == stateConnected })
	if _, body := b.request("GET", "/sessions/"+testKey.String(), ""); strings.Contains(string(body), "phone") {
		t.Errorf("the session reads %s", body)
	}
	f.push(session.Device,
		&tg.UpdateNewMessage{Message: b.wrote(1, withBea(), 0, "from somebody"), Pts: 11, PtsCount: 1},
		&tg.UpdateNewMessage{Message: b.wrote(2, withMe(), 0, "to myself"), Pts: 12, PtsCount: 1})
	var said []WebhookMessage
	eventually(t, "a message comes", func() bool { said = append(said, b.says(session).Messages...); return len(said) > 0 })
	if len(said) != 1 || said[0].ConversationAddress != testAddress || said[0].SenderAddress != testAddress {
		t.Errorf("it says %s", jsonOf(t, said))
	}
}

// Pairing an account its owner holds replaces the session, though it goes by another
// number by now: the old client is closed and its authorization logged out, and the new
// session goes on in the same stream, under the same rule and window, from the same place
// in Telegram's updates. Another owner's session of the account is left alone. Catches
// messages lost between two pairings, a rule that opens wide on a re-pair, and an account
// that changed its number taken for a stranger.
func TestPairingAgainGoesOnWhereTheSessionWas(t *testing.T) {
	b, f := newWiredBridge(t)
	out := make(chan string, 1)
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		f.end(key)
		out <- key
		return &tg.AuthLoggedOut{}, nil
	})
	var from sync.Map // the first place each key catches up from
	whenBy(f, func(req *tg.UpdatesGetDifferenceRequest, key string) (bin.Encoder, error) {
		from.LoadOrStore(key, req.Pts)
		return &tg.UpdatesDifferenceEmpty{Date: f.state.Date, Seq: f.state.Seq}, nil
	})
	first, other := b.signIn(f, "acme"), b.signIn(f, "other")
	b.rule(first, `{"revision":"r1","mode":"none"}`)
	b.window(first, 48)
	f.push(first.Device, &tg.UpdateDeleteMessages{Messages: []int{1}, Pts: 11, PtsCount: 1})
	eventually(t, "the place moves", func() bool {
		state, _, _ := first.sync.GetState(b.ctx, 0)
		return state.Pts == 11
	})
	before := first.Device

	const moved = "5491100000200"
	when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
		account := f.who()
		account.Phone = moved
		return &tg.UserClassVector{Elems: []tg.UserClass{account}}, nil
	})
	second := b.signIn(f, "acme")
	if phone := b.status().Phone; phone != moved {
		t.Errorf("the session's number is %q", phone)
	}
	if second == first || b.holds(first) || !b.holds(other) || other.state() != stateConnected {
		t.Fatalf("the pairing did not take the session's place alone")
	}
	if got := <-out; got != before {
		t.Errorf("logged out the authorization %s, not %s", got, before)
	}
	eventually(t, "the new session catches up", func() bool { _, asked := from.Load(second.Device); return asked })
	if pts, _ := from.Load(second.Device); pts != 11 {
		t.Errorf("catches up from %d", pts)
	}
	rule, err := b.store.Filter(b.ctx, second.key().String())
	if err != nil || rule == nil || rule.Mode != modeNone || second.windowHours.Load() != 48 {
		t.Errorf("the rule is %+v (%v), the window %d", rule, err, second.windowHours.Load())
	}
	var devices []any
	for _, word := range b.words(second) {
		if device := word.Extra["device"]; device != nil { // a link that came back names none
			devices = append(devices, device)
		}
	}
	if len(devices) != 2 || devices[0] != before || devices[1] != second.Device {
		t.Errorf("the stream names the devices %v", devices)
	}
}

// A pairing whose write landed is the session's though its answer was lost, whether the
// store answers again at once or once the pairing is tried no more, and whether the write
// lands before its answer is lost, after, or once it is tried no more: the account is signed
// in to the bridge that says so, the login before it is logged out there and then, the rule
// it named judges, whoever read the one before meanwhile, and the stream says `connected`
// once. Catches an account said to be signed out that the store goes on with at the next
// start, while the session before it writes over its keys.
func TestAPairingThatLandedIsTheSessions(t *testing.T) {
	const keeps = "insert into bridge_sessions"
	for what, lost := range map[string]func(*pooler){
		"answered at once":  func(p *pooler) { p.loses(keeps, 0) },
		"answered too late": func(p *pooler) { p.loses(keeps, PAIRING_KEEP+time.Second) },
		"landing late":      func(p *pooler) { p.delays(keeps, PAIRING_KEEP/3) },
		"landing too late":  func(p *pooler) { p.delays(keeps, PAIRING_KEEP+time.Second) },
	} {
		t.Run(what, func(t *testing.T) {
			b, f := newWiredBridge(t)
			pooler := b.pooled()
			whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
				f.end(key)
				return &tg.AuthLoggedOut{}, nil
			})
			first := b.signIn(f, "acme")
			before := first.Device
			b.rule(first, `{"revision":"before","mode":"all"}`)
			reading, enough := context.WithCancel(b.ctx)
			var readers sync.WaitGroup
			readers.Go(func() {
				for ; reading.Err() == nil; time.Sleep(5 * time.Millisecond) {
					_, _ = b.store.Filter(reading, testKey.String())
				}
			})
			lost(pooler)
			session := b.signIn(f, "acme", `"filter":{"revision":"named","mode":"none"}`)
			<-pooler.lost
			enough()
			readers.Wait()
			b.keepsKeysOf(session)
			if rule, err := b.store.Filter(b.ctx, testKey.String()); err != nil || rule == nil || rule.Revision != "named" {
				t.Errorf("the session is judged by %+v (%v), not the rule its pairing named", rule, err)
			}
			eventually(t, "the login before it is logged out", func() bool { return !f.knows(before) })
			if !f.knows(session.Device) || session.Device == before {
				t.Errorf("the session runs on %s, which is signed out or the one before it", session.Device)
			}
			said := 0
			for _, word := range b.words(session) {
				if word.Event == "connected" && word.Extra["device"] == session.Device {
					said++
				}
			}
			if said != 1 {
				t.Errorf("the stream says %d times that it is connected: %+v", said, b.words(session))
			}
			b.restart()
			again := b.Get(testKey)
			eventually(t, "it is resumed", func() bool { return again.state() == stateConnected })
			if again.Device != session.Device {
				t.Errorf("the next start resumes %s, not %s", again.Device, session.Device)
			}
		})
	}
}

// A pairing is kept with the rule it names, or is not kept: one whose rule the store does not
// take fails, its login is logged out, and the session before it goes on under its own rule.
// Catches a rule held in memory alone, which no other start judges by.
func TestAPairingIsNotKeptWithoutItsRule(t *testing.T) {
	b, f := newWiredBridge(t)
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		f.end(key)
		return &tg.AuthLoggedOut{}, nil
	})
	before := b.signIn(f, "acme")
	b.rule(before, `{"revision":"before","mode":"none"}`)
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100","filter":{"revision":"named","mode":"all"}}`)
	if _, err := b.store.DB.Exec(`alter table bridge_filters rename to elsewhere`); err != nil {
		t.Fatal(err)
	}
	_, state, _ = b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
	if state.Status != pairError || state.Reason != failRejected {
		t.Errorf("the pairing answered %+v", state)
	}
	if _, err := b.store.DB.Exec(`alter table elsewhere rename to bridge_filters`); err != nil {
		t.Fatal(err)
	}
	eventually(t, "its login is logged out", func() bool { return f.count("auth.logOut") == 1 })
	b.restart()
	again := b.Get(testKey)
	eventually(t, "the session before it goes on", func() bool { return again.state() == stateConnected })
	if again.Device != before.Device || !f.knows(before.Device) {
		t.Errorf("the session runs on %s, not %s", again.Device, before.Device)
	}
	if rule, err := b.store.Filter(b.ctx, testKey.String()); err != nil || rule == nil || rule.Revision != "before" {
		t.Errorf("it is judged by %+v (%v)", rule, err)
	}
}

// A session whose account was paired again, or that was deleted, says no more, whatever of
// it was still about to: that Telegram froze it, that what it held is past its window, that
// it ended. Catches a new session taken for one that is down, or over, on the word of the
// one before.
func TestASessionThatIsGoneSaysNothing(t *testing.T) {
	b, f := newWiredBridge(t)
	first := b.signIn(f, "acme")
	second := b.signIn(f, "acme")
	second.halt() // its link takes in what is held, and says the gap itself
	quiet := func(when string, gone *Session) {
		t.Helper()
		if _, err := b.store.DB.Exec(`insert into bridge_held (session, chat, updates, held_at) values ($1, $2, '', 1)`, gone.key().String(), teamChat); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(b.ctx, 20*time.Second)
		defer cancel()
		told := make(chan struct{})
		go func() {
			defer close(told)
			b.froze(gone, telegram.FreezeState{Since: time.Unix(1000, 0)})
		}()
		select {
		case <-told:
		case <-ctx.Done():
			t.Fatalf("%s, a word of the session's is tried forever", when)
		}
		if err := b.expireHeld(ctx, gone); !errors.Is(err, errSessionGone) {
			t.Errorf("%s, what it held is let go: %v", when, err)
		}
		b.ended(ctx, gone, tgerr.New(401, "SESSION_REVOKED"))
		for _, word := range []string{"restricted", "gap", "logged_out"} {
			if b.wordOf(gone, word) != nil {
				t.Errorf("%s, it still says %s", when, word)
			}
		}
	}
	quiet("its account paired again", first)
	if ended, err := b.store.Ended(b.ctx, ""); err != nil || len(ended) != 0 || !b.holds(second) {
		t.Errorf("the new session ended with the old one: %+v (%v)", ended, err)
	}
	if err := b.expireHeld(b.ctx, second); err != nil || b.wordOf(second, "gap") == nil {
		t.Errorf("what was held is not said to be lost: %v", err)
	}
	b.drain(second)
	if resp, raw := b.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("deleted: %d %s", resp.StatusCode, raw)
	}
	quiet("deleted", second)
}

// What a pairing learned is written whole or not at all: while the store refuses, the
// pairing is pending, shows no code and takes none, and once the store takes the write the
// session, its keys and its word are all there, and whoever brought the code is told.
// Catches an account signed in to a bridge that then does not know it, and a person asked
// for a code that was taken.
func TestAPairingIsKeptWholeOnceTheStoreTakesIt(t *testing.T) {
	for _, by := range []string{"code", "password", "qr"} {
		t.Run(by, func(t *testing.T) {
			b, f := newWiredBridge(t)
			ask, brings := `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`, `{"`+by+`":"12345"}`
			var code *scan
			if by == "qr" {
				ask, code = `{"delivery":"pull","owner":"acme"}`, f.takesScans(30*time.Second)
			} else {
				f.takesCode("12345", by == "password")
			}
			_, state, _ := b.step("POST", "/sessions", ask)
			path := "/sessions/pending/" + state.Pairing
			if by == "password" {
				b.step("POST", path, `{"code":"12345"}`)
				b.step("POST", path, `{"password":"wrong"}`)
			}
			if _, err := b.store.DB.Exec(`alter table bridge_sessions rename to elsewhere`); err != nil {
				t.Fatal(err)
			}
			told := make(chan PairingState, 1)
			go func() {
				if by == "qr" {
					f.scans(code, true)
					return
				}
				_, raw := b.request("POST", path, brings)
				var state PairingState
				_ = json.Unmarshal(raw, &state)
				told <- state
			}()
			eventually(t, "it is pending, with nothing to show", func() bool {
				_, raw := b.request("GET", path, "")
				var now PairingState
				return json.Unmarshal(raw, &now) == nil && now == PairingState{Pairing: state.Pairing, SessionID: state.Pairing, Status: pairPending}
			})
			if by != "qr" {
				if resp, raw := b.request("POST", path, brings); resp.StatusCode != http.StatusConflict {
					t.Errorf("the same once more answers %d %s", resp.StatusCode, raw)
				}
			}
			var keys int
			if err := b.store.DB.QueryRow(`select count(*) from bridge_auth`).Scan(&keys); err != nil || keys != 0 {
				t.Errorf("%d rows of keys while the session could not be kept (%v)", keys, err)
			}
			if _, err := b.store.DB.Exec(`alter table elsewhere rename to bridge_sessions`); err != nil {
				t.Fatal(err)
			}
			if by == "qr" {
				_, state, _ = b.step("GET", path, "")
			} else {
				state = <-told
			}
			if state.Status != pairPaired {
				t.Fatalf("the pairing answered %+v", state)
			}
			if words := b.words(b.Get(testKey)); len(words) != 1 || words[0].Event != "connected" {
				t.Errorf("the stream holds %+v", words)
			}
			if rows, err := b.store.Sessions(context.Background()); err != nil || len(rows) != 1 {
				t.Errorf("%d sessions kept (%v)", len(rows), err)
			}
		})
	}
}
