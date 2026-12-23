package main

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// said are the words of the session's stream, by name.
func (b *bridge) said(session *Session) []string {
	var names []string
	for _, word := range b.words(session) {
		names = append(names, word.Event)
	}
	return names
}

func (b *bridge) wordOf(session *Session, name string) *SessionEvent {
	for _, word := range b.words(session) {
		if word.Event == name {
			return &word
		}
	}
	return nil
}

// A connection that drops comes back by itself, and Telegram is asked for whatever
// it had to say meanwhile. Catches a session that is connected again and silent
// about the time it was not.
func TestAConnectionThatDropsAsksForWhatItMissed(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	eventually(t, "the start's catch-up", func() bool { return f.count("updates.getDifference") >= 1 })
	before := f.count("updates.getDifference")
	f.drop(session.Device)
	eventually(t, "it asks what it missed", func() bool { return f.count("updates.getDifference") > before })
	eventually(t, "the session is back", func() bool { return session.state() == stateConnected })
}

// A bridge that stops says disconnected once its clients are closed, and the next
// one on the store resumes the session from where Telegram's updates were, says
// connected, and leaves everything owed in the stream. Catches a restart that
// starts over from now, and a stream that says connected while nobody listens.
func TestARestartGoesOnFromWhereUpdatesWere(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	f.push(session.Device, &tg.UpdateDeleteMessages{Messages: []int{1}, Pts: 11, PtsCount: 1})
	eventually(t, "the place moves", func() bool {
		state, _, _ := session.sync.GetState(b.ctx, 0)
		return state.Pts == 11
	})
	before := f.count("updates.getDifference")
	b.restart()
	session = b.Get(testKey)
	eventually(t, "it connects again", func() bool { return session.state() == stateConnected })
	eventually(t, "it catches up", func() bool { return f.count("updates.getDifference") > before })
	if diff := last[*tg.UpdatesGetDifferenceRequest](f); diff.Pts != 11 {
		t.Errorf("catches up from %d", diff.Pts)
	}
	eventually(t, "it says so", func() bool { return len(b.words(session)) == 3 })
	if said := b.said(session); !slices.Equal(said, []string{"connected", "disconnected", "connected"}) {
		t.Errorf("the stream says %v", said)
	}
}

// A session whose keys do not open is locked: its consumer hears it once, nothing
// is dialled, calls into it say why, and when the keys open again it connects with
// the ones it had. Catches a bridge that takes unreadable keys for none, whose
// client then makes new ones and writes them over the account's.
func TestASessionWhoseKeysDoNotOpenIsLockedUntilTheyDo(t *testing.T) {
	b, f := newWiredBridge(t)
	b.signIn(f, "acme")
	var kept []byte
	b.restart(func() { // a client saves its keys as it connects, over what is done to them here
		if err := b.store.DB.QueryRow(`select data from bridge_auth`).Scan(&kept); err != nil {
			t.Fatal(err)
		}
		if _, err := b.store.DB.Exec(`update bridge_auth set sealer = 'file'`); err != nil {
			t.Fatal(err)
		}
	})
	session := b.Get(testKey)
	eventually(t, "it is locked", func() bool { return session.state() == stateLocked })
	f.mu.Lock()
	calls := len(f.calls)
	f.mu.Unlock()
	time.Sleep(100 * time.Millisecond) // a few tries
	if resp, body := b.request("DELETE", "/sessions/"+testKey.String(), ""); resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("a logout it cannot make answered %d %s", resp.StatusCode, body)
	}
	f.mu.Lock()
	if len(f.calls) != calls {
		t.Errorf("Telegram was called: %v", f.calls[calls:])
	}
	f.mu.Unlock()
	word := b.wordOf(session, "disconnected")
	if said := b.said(session); len(said) != 3 { // connected, the stop, and the lock, once
		t.Errorf("the stream says %v", said)
	}
	for _, item := range b.words(session)[2:] {
		word = &item
	}
	if word == nil || word.Extra["cause"] != "keys_unavailable" {
		t.Errorf("it says %+v", word)
	}

	if _, err := b.store.DB.Exec(`update bridge_auth set sealer = ''`); err != nil {
		t.Fatal(err)
	}
	eventually(t, "it connects once its keys open", func() bool { return session.state() == stateConnected })
	var now []byte
	if err := b.store.DB.QueryRow(`select data from bridge_auth`).Scan(&now); err != nil || homeKeyID(t, now) != homeKeyID(t, kept) {
		t.Errorf("the key changed (%v)", err)
	}
}

func homeKeyID(t *testing.T, data []byte) string {
	t.Helper()
	key := homeKey(t.Context(), data)
	if len(key.id) == 0 {
		t.Fatal("no key")
	}
	return string(key.id)
}

// Telegram ending a session is one word, by why it ended, and the bridge keeps
// nothing of the session but the stream its consumer is still owed. Catches a
// session that dials forever with a key that is dead, and one that ends in silence.
func TestASessionTelegramEndsSaysWhy(t *testing.T) {
	b, f := newWiredBridge(t)
	for refusal, want := range map[string]struct{ event, cause string }{
		"SESSION_REVOKED":      {"logged_out", "revoked"},
		"USER_DEACTIVATED":     {"logged_out", "deleted"},
		"USER_DEACTIVATED_BAN": {"banned", ""},
	} {
		session := b.signIn(f, "acme")
		b.drain(session)
		when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) { return nil, tgerr.New(401, refusal) })
		f.drop(session.Device)
		eventually(t, refusal+" ends it", func() bool { return b.Get(testKey) == nil })
		word := b.wordOf(session, want.event)
		if word == nil || word.Extra["reason"] != refusal || (want.cause != "" && word.Extra["cause"] != want.cause) {
			t.Errorf("%s: the stream says %+v", refusal, b.words(session))
		}
		for _, table := range append([]string{"bridge_sessions", "bridge_auth"}, sessionTables...) {
			var rows int
			if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&rows); err != nil || rows != 0 {
				t.Errorf("%s: %d rows left in %s (%v)", refusal, rows, table, err)
			}
		}
		when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
			return &tg.UpdatesDifferenceEmpty{Date: f.state.Date, Seq: f.state.Seq}, nil
		})
	}
}

// A data center that says it does not know a key makes gotd make another, which
// belongs to nobody. The session's own is kept, and tried again before its end is
// believed. Catches a hiccup of Telegram's taken for a logout, which would drop the
// session and make its consumer pair again.
func TestAKeyADataCenterDoesNotKnowIsTriedAgain(t *testing.T) {
	b, f := newWiredBridge(t)
	b.signIn(f, "acme")
	elsewhere := newFakeTelegram(t) // the same data center, which never saw the key
	elsewhere.serve()
	b.close()
	b.open()
	dialled := 0
	b.servers = func(opts *telegram.Options) {
		if dialled++; dialled == 1 {
			elsewhere.dial(opts)
			return
		}
		f.dial(opts)
	}
	if err := b.Start(b.ctx); err != nil {
		t.Fatal(err)
	}
	session := b.Get(testKey)
	eventually(t, "it connects with its own key", func() bool { return session.state() == stateConnected })
	if dialled != 2 {
		t.Errorf("dialled %d times", dialled)
	}
	if b.wordOf(session, "logged_out") != nil {
		t.Error("the hiccup was said to be a logout")
	}

	b.close()
	b.open()
	b.servers = elsewhere.dial // and for good
	if err := b.Start(b.ctx); err != nil {
		t.Fatal(err)
	}
	session = b.Get(testKey)
	eventually(t, "it is believed in the end", func() bool { return b.Get(testKey) == nil })
	if word := b.wordOf(session, "logged_out"); word == nil || word.Extra["reason"] != "AUTH_KEY_UNREGISTERED" {
		t.Errorf("the stream says %+v", b.words(session))
	}
}

// Deleting a session logs it out of Telegram and forgets it, and one Telegram
// cannot be reached for is left as it was. Catches a session forgotten here that
// stays signed in on the account.
func TestDeletingASessionLogsItOut(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	path := "/sessions/" + testKey.String()
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return nil, tgerr.New(500, "INTERNAL") })
	if resp, body := b.request("DELETE", path, ""); resp.StatusCode != http.StatusServiceUnavailable || !b.holds(session) {
		t.Errorf("a logout Telegram refused answered %d %s", resp.StatusCode, body)
	}
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	if resp, body := b.request("DELETE", path, ""); resp.StatusCode != http.StatusOK || b.Get(testKey) != nil {
		t.Errorf("the logout answered %d %s", resp.StatusCode, body)
	}
	if resp, _ := b.request("DELETE", path, ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("a second logout answered %d", resp.StatusCode)
	}
	if said := b.said(session); !slices.Equal(said, []string{"connected"}) {
		t.Errorf("the stream says %v", said)
	}
}

// An account Telegram froze still reads: its consumer hears restricted once, the
// session says it sends nothing, and connected says it is over. Catches a frozen
// account that looks well while every dispatch is refused.
func TestAFrozenAccountIsRestricted(t *testing.T) {
	b, f := newWiredBridge(t)
	when(f, func(*tg.HelpGetAppConfigRequest) (bin.Encoder, error) {
		return &tg.HelpAppConfig{Config: &tg.JSONObject{Value: []tg.JSONObjectValue{
			{Key: "freeze_since_date", Value: &tg.JSONNumber{Value: 1000}},
		}}}, nil
	})
	f.takesCode("12345", false)
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491155550100"}`)
	b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
	session := b.Get(testKey)
	eventually(t, "it is restricted", func() bool { return session.state() == stateRestricted })
	status, err := b.statusOf(b.ctx, session)
	if err != nil || !status.Connected {
		t.Errorf("the session reads %+v (%v)", status, err)
	}
	if sends, _ := status.Capabilities["dispatch"].(map[string]any); sends["sends"] != false {
		t.Errorf("it can %v", status.Capabilities)
	}
	b.froze(session, telegram.FreezeState{Since: time.Unix(1000, 0)})
	b.froze(session, telegram.FreezeState{})
	if said := b.said(session); !slices.Equal(said, []string{"connected", "restricted", "connected"}) {
		t.Errorf("the stream says %v", said)
	}
}
