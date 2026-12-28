package main

import (
	"encoding/base64"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// keysOf are a session's keys as its bridge keeps them.
func (b *bridge) keysOf(session *Session) []byte {
	b.t.Helper()
	keys, err := b.store.Session(session.Owner, session.Address).LoadSession(b.ctx)
	if err != nil {
		b.t.Fatal(err)
	}
	return keys
}

// sealed is what a consumer seals to the bridge for a session, as an import
// carries it.
func (b *bridge) sealed(owner, address string, keys []byte) string {
	b.t.Helper()
	sealed, err := b.sealer.Seal(b.ctx, keys, sealAAD(owner, address))
	if err != nil {
		b.t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(sealed)
}

// importing is an import of the test's account, with fields of its own.
func (b *bridge) importing(fields map[string]any) (int, string) {
	b.t.Helper()
	body := map[string]any{"owner": testOwner, "address": testAddress, "delivery": deliveryPull}
	maps.Copy(body, fields)
	resp, data := b.request("POST", "/sessions/import", jsonOf(b.t, body))
	return resp.StatusCode, string(data)
}

func (b *bridge) status() SessionStatus {
	b.t.Helper()
	resp, data := b.request("GET", "/sessions/"+testKey.String(), "")
	if resp.StatusCode != http.StatusOK {
		b.t.Fatalf("the session reads %d %s", resp.StatusCode, data)
	}
	var status SessionStatus
	decode(b.t, data, &status)
	return status
}

// takesOver is a bridge that seals its keys, on the same Telegram as another.
func (b *bridge) takesOver(f *fakeTelegram) *bridge {
	other := newBridge(b.t)
	other.sealer = &fileSealer{path: writeKey(b.t, b.t.TempDir(), "key")}
	other.wire(f)
	other.restart()
	return other
}

// A session moves from one bridge to another: released there, its client closed and
// its account still signed in; imported here stopped, across a restart too, so
// nothing dials while the other end may; and, started, connected with the same key,
// asking Telegram for what followed the place it left. Catches two clients on one
// key, which Telegram answers by revoking it, and a move that loses what was said
// while nobody listened.
func TestASessionMovesFromOneHolderToAnother(t *testing.T) {
	from, f := newWiredBridge(t)
	session := from.signIn(f, testOwner)
	keys := from.keysOf(session)
	if resp, body := from.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("the release answered %d %s", resp.StatusCode, body)
	}
	calls := func() int {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.calls)
	}
	left := calls()

	to := from.takesOver(f)
	code, body := to.importing(map[string]any{
		"window_hours": 72, "filter": map[string]any{"revision": "r1", "mode": "none", "watch": []string{forumChat}},
		"auth": map[string]any{"session_sealed": to.sealed(testOwner, testAddress, keys)},
		"state": map[string]any{"pts": 7, "qts": 0, "date": 1797000000, "seq": 1,
			"channels": []map[string]any{{"id": forum.ID, "pts": 40, "access_hash": "-6417323312212361234"}}},
	})
	if code != http.StatusCreated || body != `{"session":"777000111@acme","state":"stopped"}`+"\n" {
		t.Fatalf("the import answered %d %s", code, body)
	}
	to.restart()
	status := to.status()
	if status.State != stateStopped || status.Connected || status.WindowHours != 72 || status.Address != testAddress || status.Phone != "" ||
		status.FilterRevision == nil || *status.FilterRevision != "r1" {
		t.Errorf("it reads %+v", status)
	}
	if resp, body := to.request("POST", "/sessions/"+testKey.String()+"/dispatch",
		`{"type":"message","record":{"conversation_address":"5001","content":{"type":"text","kind":"text","text":"hi"}}}`); resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("a dispatch into it answered %d %s", resp.StatusCode, body)
	}
	time.Sleep(50 * time.Millisecond)
	if n := calls(); n != left {
		t.Errorf("Telegram was called: %v", f.calls[left:])
	}

	when(f, func(req *tg.UpdatesGetChannelDifferenceRequest) (bin.Encoder, error) {
		return &tg.UpdatesChannelDifferenceEmpty{Final: true, Pts: req.Pts}, nil
	})
	resp, data := to.request("POST", "/sessions/"+testKey.String()+"/start", "")
	var started SessionStatus
	if decode(t, data, &started); resp.StatusCode != http.StatusOK || started.State == stateStopped {
		t.Errorf("the start answered %d %s", resp.StatusCode, data)
	}
	moved := to.Get(testKey)
	eventually(t, "it connects", func() bool { return moved.state() == stateConnected })
	if moved.Device != session.Device || homeKeyID(t, to.keysOf(moved)) != homeKeyID(t, keys) {
		t.Error("it connects with another key")
	}
	eventually(t, "it is caught up", func() bool { return f.count("updates.getChannelDifference") > 0 })
	f.mu.Lock()
	for _, req := range f.asked[left:] {
		switch req := req.(type) {
		case *tg.UpdatesGetDifferenceRequest:
			if req.Pts != 7 || req.Date != 1797000000 {
				t.Errorf("the account is caught up from %d, %d", req.Pts, req.Date)
			}
		case *tg.UpdatesGetChannelDifferenceRequest:
			if named, _ := req.Channel.(*tg.InputChannel); req.Pts != 40 || named == nil || named.AccessHash != -6417323312212361234 {
				t.Errorf("the chat is caught up as %+v", req)
			}
		}
	}
	f.mu.Unlock()
	eventually(t, "it says so", func() bool { return to.wordOf(moved, "connected") != nil })

	// Started again, it is left alone; and the next start of the bridge resumes it.
	running := moved.link.done
	if resp, _ := to.request("POST", "/sessions/"+testKey.String()+"/start", ""); resp.StatusCode != http.StatusOK || moved.link.done != running {
		t.Errorf("a second start answered %d", resp.StatusCode)
	}
	to.restart()
	eventually(t, "it is resumed", func() bool { return to.Get(testKey).state() == stateConnected })
	if n := f.count("auth.logOut"); n != 0 {
		t.Errorf("the account was logged out %d times", n)
	}
}

// An auth key and its data center are a session. Whose account it is comes with the first
// connection: keys of another than the import said end the session there, nothing of that
// account read, and its owner settles it: released or deleted, the login is the other
// account's, and is not logged out. Keys that say whose they are are refused at the door.
// Catches one account's messages delivered as another's, a login ended that was never the
// session's, a session dialled for ever that nobody is told of, and the number somebody
// took for the account's address in the log (TestMain).
func TestAnImportServesTheAccountItNames(t *testing.T) {
	from, f := newWiredBridge(t)
	session := from.signIn(f, testOwner)
	keys := from.keysOf(session)
	key := homeKey(t.Context(), keys)
	from.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", "")

	to := from.takesOver(f)
	if code, body := to.importing(map[string]any{
		"auth": map[string]any{"dc": key.dc, "auth_key_sealed": to.sealed(testOwner, testAddress, key.key)},
	}); code != http.StatusCreated {
		t.Fatalf("the import answered %d %s", code, body)
	}
	to.request("POST", "/sessions/"+testKey.String()+"/start", "")
	eventually(t, "it connects", func() bool { return to.Get(testKey).state() == stateConnected })
	if status := to.status(); status.Phone != testPhone {
		t.Errorf("it reads %+v", status)
	}
	to.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", "")

	const stranger = testPhone
	wrong := from.takesOver(f)
	code, body := wrong.importing(map[string]any{"address": stranger,
		"auth": map[string]any{"session_sealed": wrong.sealed(testOwner, stranger, keys)},
	})
	if code != http.StatusUnprocessableEntity {
		t.Errorf("keys that say they are another's answered %d %s", code, body)
	}
	path := "/sessions/" + stranger + "@" + testOwner
	starts := func() {
		t.Helper()
		if code, body := wrong.importing(map[string]any{"address": stranger,
			"auth": map[string]any{"dc": key.dc, "auth_key_sealed": wrong.sealed(testOwner, stranger, key.key)},
		}); code != http.StatusCreated {
			t.Fatalf("the import answered %d %s", code, body)
		}
		wrong.restart()
		held := wrong.Get(sessionKey{owner: testOwner, address: stranger})
		calls := f.count("updates.getState") + f.count("updates.getDifference")
		wrong.request("POST", path+"/start", "")
		eventually(t, "Telegram says whose they are, and it ends", func() bool { return wrong.Get(held.key()) == nil })
		word := wrong.wordOf(held, "logged_out")
		if word == nil || word.Extra["cause"] != "unlinked" || len(wrong.words(held)) != 1 {
			t.Errorf("the stream says %v, %+v", wrong.said(held), word)
		}
		if f.count("updates.getState")+f.count("updates.getDifference") != calls {
			t.Error("another account's updates are read")
		}
		wrong.drain(held)
	}
	starts()
	if resp, body := wrong.request("DELETE", path+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("its release answered %d %s", resp.StatusCode, body)
	}
	starts()
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		f.end(key)
		return &tg.AuthLoggedOut{}, nil
	})
	if resp, body := wrong.request("DELETE", path, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("its delete answered %d %s", resp.StatusCode, body)
	}
	wrong.restart() // whatever the delete began is over
	if n := f.count("auth.logOut"); n != 0 {
		t.Errorf("another account's login was logged out %d times", n)
	}
	if code, body := wrong.importing(map[string]any{
		"auth": map[string]any{"dc": key.dc, "auth_key_sealed": wrong.sealed(testOwner, testAddress, key.key)},
	}); code != http.StatusCreated {
		t.Fatalf("the import under its own address answered %d %s", code, body)
	}
	wrong.request("POST", "/sessions/"+testKey.String()+"/start", "")
	eventually(t, "it connects", func() bool { return wrong.Get(testKey).state() == stateConnected })
}

// A bridge whose operator sets no more than it requires takes a session moved in, and
// declares that it does. Catches an import that waits for a setting.
func TestAnImportNeedsNoSetting(t *testing.T) {
	b := newBridge(t)
	operatorSets(t, nil)
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	b.server.Close()
	bare := NewServer(cfg, quiet)
	bare.hold(b.Manager)
	b.server = httptest.NewServer(bare.routes())
	if _, declared := b.request("GET", "/capabilities", ""); !strings.Contains(string(declared), `"sessions":{"import":true,`) {
		t.Errorf("it declares %s", declared)
	}
	if code, body := b.importing(map[string]any{"auth": map[string]any{"dc": 2, "auth_key": make([]byte, 256)}}); code != http.StatusCreated {
		t.Errorf("an import answered %d %s", code, body)
	}
}

// An import that cannot be right is refused, naming why, and leaves nothing: no
// session, no rule and no keys. Catches keys sealed for another owner's session
// taken as this one's, keys sent in the clear to a bridge that seals, and a session
// held twice.
func TestWhatAnImportRefuses(t *testing.T) {
	b := newBridge(t)
	b.sealer = &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	b.restart()
	key := make([]byte, 256)
	key[0] = 7
	good := map[string]any{"dc": 2, "auth_key_sealed": b.sealed(testOwner, testAddress, key)}
	state := map[string]any{"pts": 7, "date": 1797000000}
	for name, tc := range map[string]struct {
		fields map[string]any
		status int
		code   string
	}{
		"another owner's keys": {map[string]any{"auth": map[string]any{"dc": 2, "auth_key_sealed": b.sealed("beta", testAddress, key)}}, 422, "invalid"},
		"another account's":    {map[string]any{"auth": map[string]any{"dc": 2, "auth_key_sealed": b.sealed(testOwner, "1", key)}}, 422, "invalid"},
		"keys in the clear":    {map[string]any{"auth": map[string]any{"dc": 2, "auth_key": key}}, 422, "invalid"},
		"no keys":              {nil, 422, "invalid"},
		"two":                  {map[string]any{"auth": map[string]any{"dc": 2, "auth_key_sealed": good["auth_key_sealed"], "session_sealed": good["auth_key_sealed"]}}, 422, "invalid"},
		"a key cut short":      {map[string]any{"auth": map[string]any{"dc": 2, "auth_key_sealed": b.sealed(testOwner, testAddress, key[:200])}}, 422, "invalid"},
		"no data center":       {map[string]any{"auth": map[string]any{"auth_key_sealed": good["auth_key_sealed"]}}, 422, "invalid"},
		"no session of gotd's": {map[string]any{"auth": map[string]any{"session_sealed": b.sealed(testOwner, testAddress, key)}}, 422, "invalid"},
		"a place with no date": {map[string]any{"auth": good, "state": map[string]any{"pts": 7}}, 422, "invalid"},
		"a chat with no place": {map[string]any{"auth": good, "state": map[string]any{"pts": 7, "date": 1, "channels": []any{map[string]any{"id": 5, "access_hash": "1"}}}}, 422, "invalid"},
		"a rule that is none":  {map[string]any{"auth": good, "filter": map[string]any{"mode": "most"}}, 422, "invalid"},
		"a window too long":    {map[string]any{"auth": good, "window_hours": 1000}, 422, "invalid"},
		"a number spelled out": {map[string]any{"auth": good, "address": "+54 9 11 0000-0100"}, 400, "bad_request"},
		"no owner":             {map[string]any{"auth": good, "owner": ""}, 400, "bad_request"},
		"a push session":       {map[string]any{"auth": good, "delivery": "push"}, 400, "bad_request"},
	} {
		code, body := b.importing(tc.fields)
		var why refusal
		if decode(t, []byte(body), &why); code != tc.status || why.Code != tc.code {
			t.Errorf("%s: %d %s", name, code, body)
		}
	}
	for _, table := range []string{"bridge_sessions", "bridge_auth", "bridge_filters", "bridge_sync"} {
		var rows int
		if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&rows); err != nil || rows != 0 || b.Get(testKey) != nil {
			t.Errorf("%d rows left in %s (%v)", rows, table, err)
		}
	}

	path := b.sealer.path
	if err := os.Rename(path, path+".away"); err != nil {
		t.Fatal(err)
	}
	if code, body := b.importing(map[string]any{"auth": good}); code != http.StatusServiceUnavailable {
		t.Errorf("a sealer out of reach: %d %s", code, body)
	}
	if err := os.Rename(path+".away", path); err != nil {
		t.Fatal(err)
	}
	if code, body := b.importing(map[string]any{"auth": good, "state": state}); code != http.StatusCreated {
		t.Errorf("a good one: %d %s", code, body)
	}
	if code, body := b.importing(map[string]any{"auth": good, "state": state}); code != http.StatusConflict {
		t.Errorf("the same again: %d %s", code, body)
	}
}

// A released session's stream is read to its end, and then it is unknown. A store
// that does not take the release leaves the session here, connected again, and says
// so. Catches a release answered 200 that the bridge's next start dials all the
// same, beside the new holder.
func TestAReleaseIsWholeOrNotAtAll(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, testOwner)
	path := "/sessions/" + testKey.String()
	if _, err := b.store.DB.Exec(`alter table bridge_readbacks rename to bridge_readbacks_away`); err != nil {
		t.Fatal(err)
	}
	if resp, body := b.request("DELETE", path+"?logout=false", ""); resp.StatusCode != http.StatusInternalServerError {
		t.Errorf("a store that refuses: %d %s", resp.StatusCode, body)
	}
	if _, err := b.store.DB.Exec(`alter table bridge_readbacks_away rename to bridge_readbacks`); err != nil {
		t.Fatal(err)
	}
	eventually(t, "it is connected again", func() bool { return b.holds(session) && session.state() == stateConnected })

	if resp, body := b.request("DELETE", path+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("the release answered %d %s", resp.StatusCode, body)
	}
	select {
	case <-session.link.done:
	default:
		t.Error("the release was answered with its client open")
	}
	if n := f.count("auth.logOut"); n != 0 || b.Get(testKey) != nil {
		t.Errorf("logged out %d times, held %v", n, b.Get(testKey) != nil)
	}
	for _, table := range append([]string{"bridge_sessions", "bridge_auth", "bridge_filters"}, sessionTables...) {
		var rows int
		if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&rows); err != nil || rows != 0 {
			t.Errorf("%d rows left in %s (%v)", rows, table, err)
		}
	}
	if resp, _ := b.request("DELETE", path+"?logout=false", ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("a second release answered %d", resp.StatusCode)
	}
	if said := b.said(session); !slices.Contains(said, "connected") {
		t.Errorf("the stream says %v", said)
	}
	b.drain(session)
	if resp, _ := b.request("POST", path+"/pull", `{"wait":0}`); resp.StatusCode != http.StatusNotFound {
		t.Errorf("the stream read to its end answered %d", resp.StatusCode)
	}
}

// Its owner pairs the account again instead of starting an import: the new session
// takes its place, started, and the imported key is not logged out, since its last
// holder may be on it still. Catches a move given up that ends the session it was
// to move.
func TestPairingOverAnImportLeavesItsLastHolderAlone(t *testing.T) {
	from, f := newWiredBridge(t)
	keys := from.keysOf(from.signIn(f, testOwner))
	to := from.takesOver(f)
	if code, body := to.importing(map[string]any{
		"auth": map[string]any{"session_sealed": to.sealed(testOwner, testAddress, keys)},
	}); code != http.StatusCreated {
		t.Fatalf("the import answered %d %s", code, body)
	}
	if resp, _ := to.request("DELETE", "/sessions/"+testKey.String(), ""); resp.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("a logout before it is started answered %d", resp.StatusCode)
	}
	to.signIn(f, testOwner)
	to.restart()
	eventually(t, "the new one is resumed", func() bool { return to.Get(testKey).state() == stateConnected })
	if n := f.count("auth.logOut"); n != 0 {
		t.Errorf("logged out %d times", n)
	}
	if state := from.Get(testKey).state(); state != stateConnected {
		t.Errorf("the last holder's is %s", state)
	}
}

// Pairing an account over an import that turned out to be somebody else's logs nothing out:
// the login is not the account's. Catches the owner putting a wrong import right, and
// another account being logged out for it.
func TestPairingOverAnotherAccountsImportLeavesItsLogin(t *testing.T) {
	from, f := newWiredBridge(t)
	key := homeKey(t.Context(), from.keysOf(from.signIn(f, testOwner)))
	from.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", "")
	var others atomic.Bool
	others.Store(true)
	when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
		if others.Load() {
			users, _ := everybody()
			return &tg.UserClassVector{Elems: users[:1]}, nil
		}
		return &tg.UserClassVector{Elems: []tg.UserClass{f.account}}, nil
	})
	to := from.takesOver(f)
	if code, body := to.importing(map[string]any{
		"auth": map[string]any{"dc": key.dc, "auth_key_sealed": to.sealed(testOwner, testAddress, key.key)},
	}); code != http.StatusCreated {
		t.Fatalf("the import answered %d %s", code, body)
	}
	to.request("POST", "/sessions/"+testKey.String()+"/start", "")
	eventually(t, "it ends", func() bool { return to.Get(testKey) == nil })
	others.Store(false)
	to.signIn(f, testOwner)
	to.restart() // whatever the pairing began is over
	if n := f.count("auth.logOut"); n != 0 {
		t.Errorf("another account's login was logged out %d times", n)
	}
}
