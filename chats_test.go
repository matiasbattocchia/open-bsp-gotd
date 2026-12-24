package main

import (
	"testing"
	"time"
)

// seen are the chat_seen entries of the session's stream, in order.
func (b *bridge) seen(session *Session) []ChatSeen {
	b.t.Helper()
	var entries []ChatSeen
	for _, batch := range b.batches(session) {
		entries = append(entries, batch.ChatSeen...)
	}
	return entries
}

func (b *bridge) see(session *Session, s sighting) filterVerdict {
	b.t.Helper()
	verdict, err := b.admit(b.ctx, session, s)
	if err != nil {
		b.t.Fatal(err)
	}
	return verdict
}

// A refused chat is announced the first time, content-free, and not again for its
// next message, nor by the next process; an admitted chat is never announced.
// Catches a chat_seen per message, and every refused chat announced anew at each
// restart.
func TestARefusedChatIsAnnouncedOnce(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.rule(session, `{"revision": "a", "mode": "none", "watch": ["777000222"]}`)
	suppliers := sighting{chat: "-4123456789", kind: chatGroup, name: "Suppliers", members: 14, at: b.now()}
	b.see(session, suppliers)
	b.see(session, suppliers)
	b.see(session, sighting{chat: "777000222", at: b.now()})
	want := ChatSeen{Address: "-4123456789", Kind: "group", Name: "Suppliers", Members: 14, LastActivity: stamp(b.now()), Reason: "first"}
	if seen := b.seen(session); len(seen) != 1 || seen[0] != want {
		t.Fatalf("seen = %+v, want %+v once", seen, want)
	}
	b.restart()
	session = b.Get(testKey)
	b.see(session, suppliers)
	if seen := b.seen(session); len(seen) != 1 {
		t.Errorf("announced again by the next process: %+v", seen)
	}
}

// After a day a refused chat with traffic is announced again, so its last
// activity stays current; a silent one is not. One on ignore is announced on
// first sight and on a rename alone, and says nothing of its activity.
func TestARefusedChatIsAnnouncedDailyAndAnIgnoredOneOnlyOnARename(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.rule(session, `{"revision": "a", "mode": "none", "ignore": ["-5"]}`)
	group := func(chat, name string) sighting {
		return sighting{chat: chat, kind: chatGroup, name: name, at: b.now()}
	}
	b.see(session, group("-4", "Active"))
	b.see(session, group("-5", "Ignored"))
	b.see(session, group("-6", "Silent"))
	b.drain(session)

	b.pass(25 * time.Hour)
	b.see(session, group("-4", "Active"))
	b.see(session, group("-5", "Ignored"))
	b.see(session, sighting{chat: "-6", kind: chatGroup}) // its mark moved: no traffic
	seen := b.seen(session)
	if len(seen) != 1 || seen[0].Address != "-4" || seen[0].Reason != seenDaily || seen[0].LastActivity != stamp(b.now()) {
		t.Fatalf("a day later: %+v, want the active chat alone", seen)
	}
	b.drain(session)
	b.see(session, group("-5", "Renamed"))
	seen = b.seen(session)
	if len(seen) != 1 || seen[0].Reason != seenRenamed || seen[0].Name != "Renamed" || !seen[0].Ignored || seen[0].LastActivity != "" {
		t.Errorf("an ignored chat's rename: %+v", seen)
	}
}

// A chat its consumer puts on ignore keeps no trace of its activity: what the
// record held before is cleared as the rule is written, in the store too, and
// later traffic records none.
func TestARuleThatIgnoresAChatClearsItsActivity(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.see(session, sighting{chat: "-1001234567890", kind: chatChannel, name: "News", at: b.now(), message: 41, role: roleRuns})
	if err := b.writeChats(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	b.rule(session, `{"revision": "a", "mode": "all", "ignore": ["-1001234567890"]}`)
	b.see(session, sighting{chat: "-1001234567890", kind: chatChannel, at: b.now(), message: 42, role: roleRuns})
	if err := b.writeChats(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	b.restart()
	rec, err := b.knownChat(b.ctx, b.Get(testKey), "-1001234567890")
	if err != nil || !rec.lastActivity.IsZero() || rec.newest != 0 || rec.name != "News" {
		t.Errorf("the record of an ignored chat = %+v, %v", rec, err)
	}
}

// A group Telegram moved to a new id is judged by what its rule says of the old
// one, over a restart too, until a rule names the new; and it is not announced as
// a chat never seen.
func TestAMovedGroupKeepsItsVerdict(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.rule(session, `{"revision": "a", "mode": "none", "watch": ["-4123456789"]}`)
	b.see(session, sighting{chat: "-4123456789", kind: chatGroup, name: "Suppliers", members: 14, at: b.now()})
	if err := b.movedChat(b.ctx, session, "-4123456789", "-1009876543210"); err != nil {
		t.Fatal(err)
	}
	b.restart()
	session = b.Get(testKey)
	if got := b.see(session, sighting{chat: "-1009876543210", kind: chatGroup, at: b.now()}); got != admitWatched {
		t.Errorf("after the move: %s, want the old id's watch", got)
	}
	b.rule(session, `{"revision": "b", "mode": "none", "watch": ["-4123456789"], "ignore": ["-1009876543210"]}`)
	if got := b.see(session, sighting{chat: "-1009876543210", kind: chatGroup, at: b.now()}); got != refuseIgnored {
		t.Errorf("a rule naming the new id: %s, want ignored", got)
	}

	// and what the chat list said of it is cleared with the old id's
	if err := b.inTurn(b.ctx, session, func(r *run) error {
		r.change("-1009876543210", chatState{Title: "Suppliers", LastAt: millis(b.now())})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	b.rule(session, `{"revision": "c", "mode": "all", "ignore": ["-4123456789"]}`)
	states, err := b.store.chatStates(b.ctx, session.key().String())
	if state := states["-1009876543210"]; err != nil || state == nil || state.LastAt != 0 || state.Title == "" {
		t.Errorf("ignored by its old id, the store keeps %+v (%v)", state, err)
	}
}

// The records end with the session: nothing written behind brings them back.
func TestTheRecordsEndWithTheSession(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.rule(session, `{"revision": "a", "mode": "all"}`)
	b.see(session, sighting{chat: "777000222", at: b.now()})
	if err := b.forget(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	b.see(session, sighting{chat: "777000222", at: b.now()})
	if err := b.writeChats(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	for _, table := range []string{"bridge_sessions", "bridge_auth", "bridge_filters", "bridge_chats"} {
		var left int
		if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&left); err != nil || left != 0 {
			t.Errorf("%s keeps %d rows of a session that ended (%v)", table, left, err)
		}
	}
}
