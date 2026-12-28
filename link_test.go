package main

import (
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/proto"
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

// The first thing a connection that came back is asked fails, and it is asked again: the
// session is connected with the line it has, and Telegram is asked for what it missed.
// Catches a session left connecting, that sends nothing until its line next drops.
func TestAConnectionThatDoesNotAnswerAtFirstIsAskedAgain(t *testing.T) {
	b, f := newWiredBridge(t)
	b.servers = func(opts *telegram.Options) {
		f.dial(opts)
		opts.PingInterval = 3 * time.Second // the fake hangs up on a line that says nothing, which would end this by itself
	}
	session := b.signIn(f, "acme")
	eventually(t, "the start's catch-up", func() bool { return f.count("updates.getDifference") >= 1 })
	missed := f.count("updates.getDifference")
	var asked, lines sync.Map
	whenBy(f, func(_ *tg.UsersGetUsersRequest, _ string) (bin.Encoder, error) {
		f.mu.Lock()
		lines.Store(f.live[session.Device].ID, true)
		f.mu.Unlock()
		if _, again := asked.LoadOrStore("once", true); !again {
			return nil, tgerr.New(500, "RPC_CALL_FAIL")
		}
		return &tg.UserClassVector{Elems: []tg.UserClass{f.account}}, nil
	})
	f.drop(session.Device)
	eventually(t, "it is asked, and fails", func() bool { _, failed := asked.Load("once"); return failed })
	for deadline := time.Now().Add(15 * time.Second); session.state() != stateConnected; time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("after 15 seconds the session is %s", session.state())
		}
	}
	eventually(t, "it asks what it missed", func() bool { return f.count("updates.getDifference") > missed })
	n := 0
	lines.Range(func(any, any) bool { n++; return true })
	if n != 1 {
		t.Errorf("it took %d lines", n)
	}
}

// A client told at once to wait an hour is made again after the hour, not after a second.
// Catches a flood asked about over and over, which makes it longer.
func TestAFloodAsItConnectsIsWaitedOut(t *testing.T) {
	b, f := newWiredBridge(t)
	b.signIn(f, "acme")
	when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_3600") })
	before := f.count("users.getUsers")
	b.restart()
	eventually(t, "it is told to wait", func() bool { return f.count("users.getUsers") > before })
	time.Sleep(5 * time.Second)
	if n := f.count("users.getUsers") - before; n > 2 { // by gotd as the line comes up, and by the bridge
		t.Errorf("it is asked %d times in 5 seconds", n)
	}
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
	b.keepsKeysOf(session)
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

// A sign-out that finds a call to Telegram under way closes the client in the middle of it,
// and no line of the log calls that an error. Catches an ERROR at every sign-out of an
// account whose updates were being asked for.
func TestASignOutIsNoErrorInTheLog(t *testing.T) {
	b, f := newWiredBridge(t)
	log := overhearing{private: map[string]bool{"level=ERROR": true}}
	b.log = newLogger(&log, "DEBUG")
	session := b.signIn(f, "acme")
	eventually(t, "the session is caught up", func() bool { return f.count("updates.getDifference") > 0 })
	asked := make(chan struct{}, 9)
	when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		asked <- struct{}{}
		return unanswered{}, nil
	})
	f.mu.Lock()
	line := f.live[session.Device]
	f.mu.Unlock()
	if err := f.server.Send(b.ctx, line, proto.MessageFromServer, &tg.UpdatesTooLong{}); err != nil {
		t.Fatal(err)
	}
	<-asked
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	if resp, body := b.request("DELETE", "/sessions/"+testKey.String(), ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("the logout answered %d %s", resp.StatusCode, body)
	}
	if lines := log.said(); len(lines) > 0 {
		t.Errorf("the log says %q", lines)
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
	_, state, _ := b.step("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`)
	b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
	session := b.Get(testKey)
	eventually(t, "it is restricted, and says so", func() bool {
		return session.state() == stateRestricted && b.wordOf(session, "restricted") != nil
	})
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
