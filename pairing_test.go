package main

import (
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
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

func (b *bridge) step(method, path, body string) (int, PairingState, map[string]any) {
	b.t.Helper()
	resp, raw := b.request(method, path, body)
	var state PairingState
	var plain map[string]any
	_ = json.Unmarshal(raw, &state)
	_ = json.Unmarshal(raw, &plain)
	return resp.StatusCode, state, plain
}

// signIn pairs the test's account for an owner by phone, and answers its session,
// connected.
func (b *bridge) signIn(f *fakeTelegram, owner string) *Session {
	b.t.Helper()
	f.takesCode("12345", false)
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"`+owner+`","phone_number":"+54 9 11 5555-0100"}`)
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
	status, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","agent_id":"ana","phone_number":"+54 9 11 5555-0100"}`)
	if status != http.StatusOK || state.Status != pairNeedsCode || state.Code == nil ||
		*state.Code != (PairingCode{Type: "app", NextType: "sms", Length: 5, Timeout: 60}) {
		t.Fatalf("the pairing answered %d %+v", status, state)
	}
	if sent := last[*tg.AuthSendCodeRequest](f); sent.PhoneNumber != testAddress {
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
	if status != http.StatusOK || state.Status != pairPaired || state.Address != testAddress ||
		state.Session != testKey.String() || state.Replaced == nil || *state.Replaced {
		t.Fatalf("the password answered %d %+v", status, state)
	}

	session := b.Get(testKey)
	eventually(t, "the session connects", func() bool { return session.state() == stateConnected })
	if session.AgentID != "ana" || session.ownChat() != userAddress(testUser) {
		t.Errorf("the session is %q's, its own chat %q", session.AgentID, session.ownChat())
	}
	time.Sleep(50 * time.Millisecond)
	words := b.words(session)
	if len(words) != 1 || words[0].Event != "connected" || words[0].Extra["device"] != session.Device || session.Device == "" {
		t.Errorf("the stream starts with %+v, the device is %q", words, session.Device)
	}
}

// A code that cannot be brought ends the pairing with a reason of its own: one sent
// to a login email, an account that must first set one up, a paid SMS, a number
// that is not one, a flood with its wait. Catches a pairing that waits ten minutes
// for a code nobody will see.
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
		"flood": func(*tg.AuthSendCodeRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_3600") },
	} {
		when(f, answer)
		_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491155550100"}`)
		if state.Status != pairError || state.Reason != reason || state.Error == "" || (reason == "flood") != (state.RetryAfter == 3600) {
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
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491155550100"}`)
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

// Pairing a number its owner holds replaces the session: the old client is closed
// and its authorization logged out, and the new session goes on in the same stream,
// under the same rule and window, from the same place in Telegram's updates.
// Another owner's session of the number is left alone. Catches messages lost
// between two pairings, and a rule that opens wide on a re-pair.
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
	if err := b.SetWindow(b.ctx, first, 48); err != nil {
		t.Fatal(err)
	}
	f.push(first.Device, &tg.UpdateDeleteMessages{Messages: []int{1}, Pts: 11, PtsCount: 1})
	eventually(t, "the place moves", func() bool {
		state, _, _ := first.sync.GetState(b.ctx, 0)
		return state.Pts == 11
	})
	before := first.Device

	second := b.signIn(f, "acme")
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

// What a pairing learned is written whole or not at all: while the store refuses,
// the pairing waits and says nothing, and once it takes the write the session, its
// keys and its word are all there. Catches an account signed in to a bridge that
// then does not know it.
func TestAPairingIsKeptWholeOnceTheStoreTakesIt(t *testing.T) {
	b, f := newWiredBridge(t)
	f.takesCode("12345", false)
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491155550100"}`)
	if _, err := b.store.DB.Exec(`alter table bridge_sessions rename to elsewhere`); err != nil {
		t.Fatal(err)
	}
	done := make(chan PairingState, 1)
	go func() {
		_, state, _ := b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
		done <- state
	}()
	eventually(t, "the account signs in", func() bool { return f.count("auth.signIn") == 1 })
	time.Sleep(100 * time.Millisecond)
	var keys int
	if err := b.store.DB.QueryRow(`select count(*) from bridge_auth`).Scan(&keys); err != nil || keys != 0 {
		t.Errorf("%d rows of keys while the session could not be kept (%v)", keys, err)
	}
	if _, err := b.store.DB.Exec(`alter table elsewhere rename to bridge_sessions`); err != nil {
		t.Fatal(err)
	}
	if state := <-done; state.Status != pairPaired {
		t.Fatalf("the pairing answered %+v", state)
	}
	if words := b.words(b.Get(testKey)); len(words) != 1 || words[0].Event != "connected" {
		t.Errorf("the stream holds %+v", words)
	}
	if rows, err := b.store.Sessions(context.Background()); err != nil || len(rows) != 1 {
		t.Errorf("%d sessions kept (%v)", len(rows), err)
	}
}
