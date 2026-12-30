package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/session"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// keepsKeysOf fails a test whose bridge has not kept, as it was, the key session was
// paired with.
func (b *bridge) keepsKeysOf(session *Session) {
	b.t.Helper()
	if key := homeKey(b.ctx, b.keysOf(session)); hexOf(key.id) != session.Device {
		b.t.Errorf("the store keeps the key %x, not %s", key.id, session.Device)
	}
}

// Telegram ending a session is one word, by why it ended, and its consumer finds the
// session no more. Its keys stay: nothing dials with them, across a restart too, until
// its owner says. Catches a session that dials forever with a key that is dead, one that
// ends in silence, and an account lost for good on Telegram's word alone.
func TestASessionTelegramEndsKeepsItsKeys(t *testing.T) {
	b, f := newWiredBridge(t)
	path := "/sessions/" + testKey.String()
	for refusal, want := range map[string]struct{ event, cause string }{
		"SESSION_REVOKED":      {"logged_out", "revoked"},
		"AUTH_KEY_DUPLICATED":  {"logged_out", "duplicated"},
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
		b.keepsKeysOf(session)
		asked := f.count("users.getUsers")
		b.restart()
		if b.Get(testKey) != nil {
			t.Fatalf("%s: a start resumes a session that ended", refusal)
		}
		b.keepsKeysOf(session)

		resp, raw := b.request("GET", path, "")
		var answer struct {
			Code  string
			Ended endedBy
		}
		decode(t, raw, &answer)
		if resp.StatusCode != http.StatusNotFound || answer.Code != "unknown_session" || answer.Ended.Event != want.event ||
			answer.Ended.Cause != want.cause || answer.Ended.Reason != refusal || answer.Ended.At != stamp(b.now()) {
			t.Errorf("%s: the session answers %d %s", refusal, resp.StatusCode, raw)
		}
		_, raw = b.request("GET", "/sessions?owner=acme", "")
		var list struct {
			Sessions []SessionStatus
			Ended    []endedSession
		}
		decode(t, raw, &list)
		if len(list.Sessions) != 0 || len(list.Ended) != 1 || list.Ended[0].Session != testKey.String() || list.Ended[0].Event != want.event {
			t.Errorf("%s: the sessions are %s", refusal, raw)
		}
		if n := f.count("users.getUsers"); n != asked {
			t.Errorf("%s: Telegram is asked for a session that ended", refusal)
		}
		when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
			return &tg.UpdatesDifferenceEmpty{Date: f.state.Date, Seq: f.state.Seq}, nil
		})
	}
}

// A session the store holds no keys for is over: its consumer hears so once, and nothing
// dials, since a client with no keys makes new ones. One whose store cannot be read is
// waited for, and connects on its own keys. Catches a session nobody can use that never
// says so, and an account given up because a store was away.
func TestASessionWithoutKeysIsOver(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	do := func(statement string) {
		if _, err := b.store.DB.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	b.restart(func() { do(`alter table bridge_auth rename to bridge_auth_away`) })
	held := b.Get(testKey)
	eventually(t, "it is locked", func() bool { return held.state() == stateLocked })
	time.Sleep(100 * time.Millisecond) // a few tries
	if held.state() != stateLocked || b.wordOf(session, "logged_out") != nil {
		t.Errorf("a store out of reach ends a session: %v", b.said(session))
	}
	do(`alter table bridge_auth_away rename to bridge_auth`)
	eventually(t, "it connects, and says so", func() bool { return len(b.said(session)) == 4 }) // connected, the stop, the lock
	b.keepsKeysOf(session)

	b.drain(session)
	b.restart(func() { do(`delete from bridge_auth`) })
	eventually(t, "it is over", func() bool { return b.Get(testKey) == nil })
	calls := func() int {
		f.mu.Lock()
		defer f.mu.Unlock()
		return len(f.calls)
	}
	asked := calls()
	b.restart()
	word := b.wordOf(session, "logged_out")
	if said := b.said(session); word == nil || word.Extra["cause"] != "unlinked" || word.Extra["reason"] != nil || !slices.Equal(said, []string{"disconnected", "logged_out"}) {
		t.Errorf("the stream says %v, %+v", said, word)
	}
	resp, raw := b.request("GET", "/sessions/"+testKey.String(), "")
	if resp.StatusCode != http.StatusNotFound || !strings.Contains(string(raw), `"ended":{"event":"logged_out","cause":"unlinked","at":`) {
		t.Errorf("it answers %d %s", resp.StatusCode, raw)
	}
	if again := calls(); b.Get(testKey) != nil || again != asked {
		t.Errorf("%d calls are made for it", again-asked)
	}
}

// Its owner has the last word on a session Telegram ended: started again it goes on, on
// its own key, from where it was and with its rule; deleted, nothing of it is left and
// its authorization is logged out. Catches keys nobody can use again, and ones nobody can
// be rid of.
func TestTheOwnerSettlesASessionThatEnded(t *testing.T) {
	b, f := newWiredBridge(t)
	path := "/sessions/" + testKey.String()
	session := b.signIn(f, "acme")
	b.rule(session, `{"revision":"r1","mode":"all"}`)
	f.push(session.Device, &tg.UpdateDeleteMessages{Messages: []int{1}, Pts: 11, PtsCount: 1})
	eventually(t, "the place moves", func() bool {
		state, _, _ := session.sync.GetState(b.ctx, 0)
		return state.Pts == 11
	})
	b.drain(session)
	f.end(session.Device)
	f.drop(session.Device)
	eventually(t, "it ends", func() bool { return b.Get(testKey) == nil })

	f.admit(session.Device)
	if resp, raw := b.request("POST", path+"/start", ""); resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), `"filter_revision":"r1"`) {
		t.Fatalf("the start answered %d %s", resp.StatusCode, raw)
	}
	again := b.Get(testKey)
	eventually(t, "it is connected again", func() bool { return again.state() == stateConnected })
	b.keepsKeysOf(session)
	eventually(t, "it goes on from where it was", func() bool { return last[*tg.UpdatesGetDifferenceRequest](f).Pts == 11 })
	eventually(t, "it says so", func() bool {
		return slices.Equal(b.said(session), []string{"disconnected", "logged_out", "connected"}) || slices.Equal(b.said(session), []string{"logged_out", "connected"})
	})

	f.end(session.Device)
	f.drop(session.Device)
	eventually(t, "it ends again", func() bool { return b.Get(testKey) == nil })
	f.admit(session.Device)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	if resp, raw := b.request("DELETE", path, ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("the delete answered %d %s", resp.StatusCode, raw)
	}
	for _, table := range append([]string{"bridge_sessions", "bridge_auth", "bridge_filters"}, sessionTables...) {
		var rows int
		if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&rows); err != nil || rows != 0 {
			t.Errorf("%d rows left in %s (%v)", rows, table, err)
		}
	}
	eventually(t, "it is logged out", func() bool { return f.count("auth.logOut") == 1 })
	if resp, _ := b.request("DELETE", path, ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("a second delete answered %d", resp.StatusCode)
	}
}

// A consumer that hears that a session is over, and starts it again at once, starts the
// one that ended, though the bridge is still putting it away. Catches a start that answers
// 200 for a session nobody holds a moment later.
func TestAStartAsTheSessionEndsStartsItAgain(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.drain(session)
	session.chats.mu.Lock() // which the bridge puts away last
	f.end(session.Device)
	f.drop(session.Device)
	eventually(t, "it says it is over", func() bool { return b.wordOf(session, "logged_out") != nil })
	f.admit(session.Device)
	answered := make(chan int)
	go func() {
		resp, _ := b.request("POST", "/sessions/"+testKey.String()+"/start", "")
		answered <- resp.StatusCode
	}()
	select {
	case code := <-answered:
		session.chats.mu.Unlock()
		t.Fatalf("it answers %d of a session that is being ended", code)
	case <-time.After(100 * time.Millisecond):
	}
	session.chats.mu.Unlock()
	if code := <-answered; code != http.StatusOK {
		t.Errorf("the start answered %d", code)
	}
	eventually(t, "it is connected again", func() bool {
		again := b.Get(testKey)
		return again != nil && again != session && again.state() == stateConnected
	})
}

// A session that ended is not dropped while its keys cannot be read, since nobody could
// log it out after: the delete says so, and is made again. One that lets the session go
// needs no keys. Catches an account signed in for good on a key the bridge threw away.
func TestASessionThatEndedIsNotDroppedWithKeysItCannotRead(t *testing.T) {
	b, f := newWiredBridge(t)
	b.sealer = &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	b.restart()
	sealer := &brittleSealer{Sealer: b.sealer}
	b.store.sealer = sealer
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	path := "/sessions/" + testKey.String()
	ends := func() *Session {
		session := b.signIn(f, "acme")
		f.end(session.Device)
		f.drop(session.Device)
		eventually(t, "it ends", func() bool { return b.Get(testKey) == nil })
		return session
	}

	session := ends()
	f.admit(session.Device)
	sealer.shut.Store(true)
	if resp, raw := b.request("DELETE", path, ""); resp.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(raw), `"keys_unavailable"`) {
		t.Errorf("the delete answered %d %s", resp.StatusCode, raw)
	}
	sealer.shut.Store(false)
	b.keepsKeysOf(session)
	if resp, raw := b.request("DELETE", path, ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the delete made again answered %d %s", resp.StatusCode, raw)
	}
	eventually(t, "it is logged out", func() bool { return f.count("auth.logOut") == 1 })

	ends()
	sealer.shut.Store(true)
	if resp, raw := b.request("DELETE", path+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("the release answered %d %s", resp.StatusCode, raw)
	}
}

// A session in the store that the bridge does not hold, as a start or an import leaves it
// that landed and whose answer was lost, is its owner's to start and to delete, like one
// Telegram ended. Catches an account that answers `404 unknown_session` to both until the
// bridge is restarted, and an import started so whose stream is posted nowhere.
func TestASessionNobodyHoldsIsStartedOrDeleted(t *testing.T) {
	b, f := newWiredBridge(t)
	pooler := b.pooled()
	whenBy(f, func(_ *tg.AuthLogOutRequest, key string) (bin.Encoder, error) {
		f.end(key)
		return &tg.AuthLoggedOut{}, nil
	})
	path := "/sessions/" + testKey.String()
	fails := func(what, says string, do func() int) {
		t.Helper()
		pooler.loses(says, 0)
		if code := do(); code != http.StatusInternalServerError {
			t.Fatalf("%s whose answer is lost answers %d", what, code)
		}
		<-pooler.lost
		if b.Get(testKey) != nil {
			t.Fatalf("after %s whose answer is lost, the bridge holds the session", what)
		}
	}
	restarts := func() *Session {
		t.Helper()
		session := b.signIn(f, "acme")
		f.end(session.Device)
		f.drop(session.Device)
		eventually(t, "it ends", func() bool { return b.Get(testKey) == nil })
		f.admit(session.Device)
		fails("a start", "set ended = ''", func() int {
			resp, _ := b.request("POST", path+"/start", "")
			return resp.StatusCode
		})
		return session
	}
	takes := newConsumer(t, nil)
	imports := func() *Session {
		t.Helper()
		session := b.signIn(f, "acme")
		key := homeKey(b.ctx, b.keysOf(session))
		if resp, raw := b.request("DELETE", path+"?logout=false", ""); resp.StatusCode != http.StatusOK {
			t.Fatalf("its release answers %d %s", resp.StatusCode, raw)
		}
		fails("an import", "insert into bridge_sessions", func() int {
			code, _ := b.importing(map[string]any{
				"delivery": deliveryPush, "webhook_url": takes.at.URL, "auth": map[string]any{"dc": key.dc, "auth_key": key.key},
			})
			return code
		})
		return session
	}
	for what, leaves := range map[string]func() *Session{"a start": restarts, "an import": imports} {
		session := leaves()
		if resp, raw := b.request("POST", path+"/start", ""); resp.StatusCode != http.StatusOK {
			t.Fatalf("after %s, the start answers %d %s", what, resp.StatusCode, raw)
		}
		eventually(t, "it connects", func() bool { return b.Get(testKey).state() == stateConnected })
		b.keepsKeysOf(session)
		if status := b.status(); status.State != stateConnected || (status.Delivery == deliveryPush) != (what == "an import") {
			t.Errorf("after %s, started, it reads %+v", what, status)
		}
		if row, err := b.store.session(b.ctx, testKey); err != nil || row == nil || row.stopped || row.ended != "" {
			t.Errorf("after %s, started, the next start finds %+v (%v), which it does not run", what, row, err)
		}
		if resp, raw := b.request("DELETE", path, ""); resp.StatusCode != http.StatusOK {
			t.Fatalf("after %s, the delete of one started answers %d %s", what, resp.StatusCode, raw)
		}

		session = leaves()
		if resp, raw := b.request("DELETE", path, ""); resp.StatusCode != http.StatusOK {
			t.Fatalf("after %s, the delete answers %d %s", what, resp.StatusCode, raw)
		}
		if resp, _ := b.request("DELETE", path, ""); resp.StatusCode != http.StatusNotFound {
			t.Errorf("after %s, a second delete answers %d", what, resp.StatusCode)
		}
		if what == "a start" { // an import's login is its last holder's until Telegram has said whose it is
			eventually(t, "it is logged out", func() bool { return !f.knows(session.Device) })
		}
	}
	eventually(t, "the import's stream is posted", func() bool { return len(takes.seen()) > 0 })
}

// A session that ended is paired again as one the bridge never held: none of what the
// old one knew judges or speaks for the new. Catches an old rule that silences a new
// pairing.
func TestPairingASessionThatEndedStartsOver(t *testing.T) {
	b, f := newWiredBridge(t)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	session := b.signIn(f, "acme")
	b.rule(session, `{"revision":"r1","mode":"none"}`)
	b.met(session)
	f.end(session.Device)
	f.drop(session.Device)
	eventually(t, "it ends", func() bool { return b.Get(testKey) == nil })
	again := b.signIn(f, "acme")
	b.keepsKeysOf(again)
	if status := b.status(); status.FilterRevision != nil || again.Device == session.Device {
		t.Errorf("the new session reads %+v", status)
	}
	if list, err := b.store.Ended(b.ctx, ""); err != nil || len(list) != 0 {
		t.Errorf("it is listed as ended still: %+v (%v)", list, err)
	}
}

// A session says when it was made here, by a pairing or an import, and nothing but another
// moves it, so that a consumer tells the one it left behind from the one the phone has just
// paired. One from before the bridge noted it says null, and not when the bridge was
// upgraded. Catches a phone signed out in place of the one before it.
func TestASessionSaysWhenItWasMade(t *testing.T) {
	b, f := newWiredBridge(t)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	b.at.Add(482)
	says := func(what, want string) {
		t.Helper()
		got := "null"
		if status := b.status(); status.PairedAt != nil {
			got = *status.PairedAt
		}
		if got != want {
			t.Errorf("%s says it was made at %s, not %s", what, got, want)
		}
	}
	const first, again, imported = "2026-12-17T10:00:00.482Z", "2026-12-17T14:00:00.482Z", "2026-12-17T15:00:00.482Z"

	session := b.signIn(f, "acme")
	says("a session just paired", first)
	b.pass(time.Hour)
	b.window(session, 72)
	b.restart()
	says("one with another window, after a restart", first)

	eventually(t, "it connects", func() bool { return b.Get(testKey).state() == stateConnected })
	f.end(session.Device)
	f.drop(session.Device)
	eventually(t, "it ends", func() bool { return b.Get(testKey) == nil })
	if list, err := b.store.Ended(b.ctx, ""); err != nil || len(list) != 1 || list[0].PairedAt == nil || *list[0].PairedAt != first {
		t.Errorf("among those that ended it is %s (%v)", jsonOf(t, list), err)
	}
	f.admit(session.Device)
	b.pass(time.Hour)
	if resp, raw := b.request("POST", "/sessions/"+testKey.String()+"/start", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("starting it again answers %d %s", resp.StatusCode, raw)
	}
	says("one started again", first)

	b.pass(2 * time.Hour)
	b.signIn(f, "acme")
	b.restart()
	says("one paired again", again)
	if resp, raw := b.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("its release answers %d %s", resp.StatusCode, raw)
	}
	b.pass(time.Hour)
	if code, body := b.importing(map[string]any{"auth": map[string]any{"dc": 2, "auth_key": bytes.Repeat([]byte{7}, 256)}}); code != http.StatusCreated {
		t.Fatalf("the import answers %d %s", code, body)
	}
	says("an import", imported)

	// The first release, gone back to for a while, writes a pairing's device, and neither its
	// date nor the most a post of it carries. Its own store has no place for them.
	for _, wrote := range [][]string{
		{`update bridge_sessions set device = 'another'`},
		{
			`alter table bridge_sessions drop column paired_at`, `alter table bridge_sessions drop column paired_as`,
			`alter table bridge_pushes drop column items`,
		},
	} {
		if resp, raw := b.request("PATCH", "/sessions/"+testKey.String(), `{"delivery":"push","webhook_url":"http://127.0.0.1:1/in","limit":1}`); resp.StatusCode != http.StatusOK {
			t.Fatalf("the change answers %d %s", resp.StatusCode, raw)
		}
		b.restart()
		if got := b.status(); got.Limit != 1 {
			t.Errorf("after a restart it is posted as %+v", got)
		}
		b.restart(func() {
			for _, statement := range wrote {
				if _, err := b.store.DB.Exec(statement); err != nil {
					t.Fatal(err)
				}
			}
			if err := b.store.createTables(b.ctx); err != nil {
				t.Fatal(err)
			}
		})
		says("one the first release paired", "null")
		if got := b.status(); got.Limit != STREAM_LIMIT || got.Delivery != deliveryPush {
			t.Errorf("one the first release paired is posted as %+v", got)
		}
	}
}

// Telegram sending a paired session to another data center makes gotd sign nobody in
// there, on a new key. The session's own is never written over, and the session is on it
// again as soon as Telegram stops. Catches an authorization lost for good to a redirect.
func TestARedirectDoesNotCostASessionItsKey(t *testing.T) {
	for _, redirect := range []string{"USER_MIGRATE_4", "NETWORK_MIGRATE_4"} {
		t.Run(redirect, func(t *testing.T) {
			t.Parallel()
			f := newFakeTelegram(t)
			f.serve(4)
			b := newBridge(t)
			b.wire(f)
			session := b.signIn(f, "acme")
			b.drain(session)
			var away atomic.Bool
			away.Store(true)
			when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
				if away.Load() {
					return nil, tgerr.New(303, redirect)
				}
				return &tg.UserClassVector{Elems: []tg.UserClass{f.who()}}, nil
			})
			asked := func() int { f.mu.Lock(); defer f.mu.Unlock(); return f.elsewhere }
			b.keyDoubtWait = 300 * time.Millisecond
			f.drop(session.Device)
			eventually(t, "it is sent elsewhere", func() bool { return asked() > 0 })
			away.Store(false)
			eventually(t, "it is back on its own key", func() bool { return session.state() == stateConnected })
			b.keepsKeysOf(session)
			if !b.holds(session) || b.wordOf(session, "logged_out") != nil {
				t.Errorf("the redirect ended the session: %v", b.said(session))
			}

			away.Store(true) // and for good
			f.drop(session.Device)
			eventually(t, "it is believed in the end", func() bool { return b.Get(testKey) == nil })
			b.keepsKeysOf(session)
		})
	}
}

// Each hiccup of a data center is judged by itself: one that a connection followed counts
// for nothing at the next. Catches a session that ends at its fourth hiccup in a year.
func TestADataCentersHiccupsDoNotAddUp(t *testing.T) {
	f := newFakeTelegram(t)
	f.serve()
	f.losesKeys()
	b := newBridge(t)
	b.wire(f)
	session := b.signIn(f, "acme")
	b.keyDoubtWait = 100 * time.Millisecond
	met := func() int { f.forgetful.mu.Lock(); defer f.forgetful.mu.Unlock(); return len(f.forgetful.live) }
	for i := range KEY_DOUBTS + 2 {
		seen := met()
		f.lostKeys.Store(true)
		f.drop(session.Device)
		eventually(t, "the hiccup is met", func() bool { return met() > seen })
		f.lostKeys.Store(false)
		eventually(t, "the session is back", func() bool { return session.state() == stateConnected || b.Get(testKey) == nil })
		if !b.holds(session) {
			t.Fatalf("hiccup %d ended the session: %v", i+1, b.said(session))
		}
	}
	b.keepsKeysOf(session)
}

// No key but the one it was paired with is written over a session's, whichever data
// center it is of; what goes with the key is. Catches a guard that knows one data center.
func TestAPairedSessionsKeyIsNeverReplaced(t *testing.T) {
	b := newBridge(t)
	s := b.pair("acme")
	own := gotdSession()
	keep, _ := writeSession(b.ctx, own)
	if err := b.store.writeAuth(b.ctx, b.store.DB, testKey.String(), "", keep); err != nil {
		t.Fatal(err)
	}
	key := make([]byte, 256)
	key[0] = 9
	for _, dc := range []int{own.DC, own.DC + 1} {
		raw, _ := writeSession(b.ctx, &session.Data{DC: dc, Addr: "x:443", AuthKey: key, AuthKeyID: []byte{9, 9, 9, 9, 9, 9, 9, 9}})
		if err := s.keys.StoreSession(b.ctx, raw); err != nil {
			t.Fatal(err)
		}
		if held := homeKey(b.ctx, b.keysOf(s)); hexOf(held.key) != hexOf(own.AuthKey) || !s.keys.takeMinted() {
			t.Errorf("a key of data center %d is kept in the session's place", dc)
		}
	}
	own.Salt = 42
	raw, _ := writeSession(b.ctx, own)
	if err := s.keys.StoreSession(b.ctx, raw); err != nil || hexOf(b.keysOf(s)) != hexOf(raw) || s.keys.takeMinted() {
		t.Errorf("what goes with the key is not kept (%v)", err)
	}
}

// One key has one session here: an import of a key another owner's session has, started
// or not, ended or not, is refused. Catches two clients on one key, which Telegram
// answers by revoking it.
func TestAKeyIsHeldOnce(t *testing.T) {
	from, f := newWiredBridge(t)
	keys := from.keysOf(from.signIn(f, testOwner))
	from.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", "")
	to := from.takesOver(f)
	bring := func(owner string) (int, string) {
		return to.importing(map[string]any{"owner": owner, "auth": map[string]any{"session_sealed": to.sealed(owner, testAddress, keys)}})
	}
	if code, body := bring("acme"); code != http.StatusCreated {
		t.Fatalf("the import answered %d %s", code, body)
	}
	if code, body := bring("other"); code != http.StatusConflict || !strings.Contains(body, "session_exists") || strings.Contains(body, "acme") {
		t.Errorf("the key under another owner answered %d %s", code, body)
	}
	if to.Get(sessionKey{"other", testAddress}) != nil {
		t.Error("the bridge holds one key twice")
	}
	to.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", "")
	if code, body := bring("other"); code != http.StatusCreated {
		t.Errorf("a key let go answered %d %s", code, body)
	}
}

// Telegram's word on a key two clients use at once, as the fake gives it. Catches a fake
// under which a bridge that dials twice would pass.
func TestTheFakeRevokesAKeyUsedTwice(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	other := newBridge(t)
	other.wire(f)
	if err := other.store.writeAuth(b.ctx, other.store.DB, testKey.String(), "", b.keysOf(session)); err != nil {
		t.Fatal(err)
	}
	if err := other.store.SaveSession(b.ctx, other.store.DB, sessionRow{key: testKey}); err != nil {
		t.Fatal(err)
	}
	other.restart()
	eventually(t, "the key is revoked", func() bool { return other.Get(testKey) == nil })
	if word := other.wordOf(session, "logged_out"); word == nil || word.Extra["cause"] != "duplicated" {
		t.Errorf("the second client hears %+v", word)
	}
}

// A session deleted as a pairing of its number completes leaves the pairing's alone.
// Catches the new session's keys, row and rule dropped with the old one's.
func TestADeleteDoesNotTakeTheNextPairingWithIt(t *testing.T) {
	b := newBridge(t)
	old, f := b.talking(testOwner)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	row := sessionRow{key: testKey, device: "new"} // the pairing completed as the old one logged out
	if err := errors.Join(b.store.SaveSession(b.ctx, b.store.DB, row), b.store.writeAuth(b.ctx, b.store.DB, testKey.String(), "", []byte("keys"))); err != nil {
		t.Fatal(err)
	}
	session := b.register(row)
	b.rule(session, `{"revision":"r2","mode":"all"}`)
	if err := b.Logout(b.ctx, old); err != nil {
		t.Fatal(err)
	}
	kept, err := b.store.session(b.ctx, testKey)
	if err != nil || kept == nil || kept.device != "new" || !b.holds(session) {
		t.Fatalf("the store keeps %+v (%v)", kept, err)
	}
	if rule, _ := b.store.Filter(b.ctx, testKey.String()); rule == nil || string(b.keysOf(session)) != "keys" {
		t.Errorf("the new pairing lost its rule or its keys: %+v", rule)
	}
}

// A session deleted while the bridge lets it go is deleted, though nothing in the store says
// that it ended. Catches a delete that answers 200 and leaves the session to the next start.
func TestADeleteDropsASessionTheBridgeLetGo(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking(testOwner)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) {
		b.letGo(session)
		return &tg.AuthLoggedOut{}, nil
	})
	if err := b.Logout(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"bridge_sessions", "bridge_auth"} {
		var rows int
		if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&rows); err != nil || rows != 0 {
			t.Errorf("%d rows left in %s (%v)", rows, table, err)
		}
	}
}

// brittleSealer opens, and seals until it is broken.
type brittleSealer struct {
	Sealer
	broken, shut atomic.Bool
}

var errSealerDown = errors.New("the sealer is out of reach")

func (s *brittleSealer) Open(ctx context.Context, sealed, aad []byte) ([]byte, error) {
	if s.shut.Load() {
		return nil, errSealerDown
	}
	return s.Sealer.Open(ctx, sealed, aad)
}

func (s *brittleSealer) Seal(ctx context.Context, plain, aad []byte) ([]byte, error) {
	if s.broken.Load() {
		return nil, errSealerDown
	}
	return s.Sealer.Seal(ctx, plain, aad)
}

// A sealer out of reach costs a pairing itself and nothing else: it fails, saying why,
// with no code asked for; or, once one was, the account is signed out of what nobody could
// keep. The session it had goes on, and other pairings, imports and starts are not held up.
// A session that is connected dials again on the keys its row has. Catches a bridge that
// stops for its KMS, and a login whose keys nobody has.
func TestASealerOutOfReachHoldsNothingUp(t *testing.T) {
	b, f := newWiredBridge(t)
	b.sealer = &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	b.restart()
	sealer := &brittleSealer{Sealer: b.sealer}
	b.store.sealer = sealer
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	session := b.signIn(f, "acme")
	const ask = `{"delivery":"pull","owner":"acme","phone_number":"5491100000100"}`

	sealer.broken.Store(true)
	codes := f.count("auth.sendCode")
	if _, state, _ := b.step("POST", "/sessions", ask); state.Reason != "rejected" || f.count("auth.sendCode") != codes {
		t.Errorf("a pairing whose keys cannot be kept says %+v, and asks for %d codes", state, f.count("auth.sendCode")-codes)
	}

	sealer.broken.Store(false)
	f.takesCode("12345", false)
	_, state, _ := b.step("POST", "/sessions", ask)
	sealer.broken.Store(true)
	b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
	if b.pairing.TryLock() {
		b.pairing.Unlock()
	} else {
		t.Error("a pairing that waits for the sealer holds up the others")
	}
	eventually(t, "the pairing fails", func() bool {
		_, state, _ = b.step("GET", "/sessions/pending/"+state.Pairing, "")
		return state.Status == pairError
	})
	if state.Reason != "rejected" {
		t.Errorf("it says %+v", state)
	}
	eventually(t, "the account is signed out of it", func() bool { return f.count("auth.logOut") == 1 })
	if !b.holds(session) || session.state() != stateConnected {
		t.Errorf("the session it had is %s", session.state())
	}

	when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) { // what is kept beside the keys changes as it dials
		f.account.Bot = !f.account.Bot
		return &tg.UserClassVector{Elems: []tg.UserClass{f.who()}}, nil
	})
	f.drop(session.Device)
	eventually(t, "it is down", func() bool { return session.state() != stateConnected })
	eventually(t, "it is back", func() bool { return session.state() == stateConnected })
	b.keepsKeysOf(session)
}

func hexOf(b []byte) string { return hex.EncodeToString(b) }
