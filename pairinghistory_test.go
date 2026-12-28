package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// has makes the fake's chat list these chats, each with its messages, newest first, and
// answers each one's history from them.
func (f *fakeTelegram) has(b *bridge, chats map[string][]tg.MessageClass) {
	f.lists(b)
	f.readsTo(0)
	users, groups := withDesks()
	peerOf := func(msgs []tg.MessageClass) tg.PeerClass { return msgs[0].(*tg.Message).PeerID }
	when(f, func(req *tg.MessagesGetDialogsRequest) (bin.Encoder, error) {
		listed := &tg.MessagesDialogs{Users: users, Chats: groups}
		if req.FolderID == 1 {
			return listed, nil
		}
		for _, msgs := range chats {
			listed.Dialogs = append(listed.Dialogs, &tg.Dialog{Peer: peerOf(msgs), TopMessage: msgs[0].GetID()})
			listed.Messages = append(listed.Messages, msgs[0])
		}
		return listed, nil
	})
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		var chat string
		switch peer := req.Peer.(type) {
		case *tg.InputPeerUser:
			chat = userAddress(peer.UserID)
		case *tg.InputPeerChat:
			chat = groupAddress(peer.ChatID)
		case *tg.InputPeerChannel:
			chat = channelAddress(peer.ChannelID)
		}
		older := slices.DeleteFunc(slices.Clone(chats[chat]), func(msg tg.MessageClass) bool {
			return req.OffsetID != 0 && msg.GetID() >= req.OffsetID
		})
		return &tg.MessagesMessages{Messages: older[:min(req.Limit, len(older))], Users: users, Chats: groups}, nil
	})
}

// wroteTo is n messages of a chat, newest first, a minute apart, the newest ago.
func (b *bridge) wroteTo(chat tg.PeerClass, n int, ago time.Duration) (msgs []tg.MessageClass) {
	for i := range n {
		msg := b.wrote(n-i, chat, bea.ID, fmt.Sprint(peerAddress(chat), "/", n-i))
		msg.Date = b.date() - int(ago.Seconds()) - 60*i
		msgs = append(msgs, msg)
	}
	return msgs
}

// reads serves the session's requests to a consumer that reads only when the bridge waits
// for it, and answers what it read, in order, and the most items it found owed.
func (b *bridge) reads(session *Session) (items []StreamItem, most int) {
	b.t.Helper()
	read := func() {
		owed := b.items(session)
		items, most = append(items, owed...), max(most, len(owed))
		b.acknowledges(session, owed)
	}
	b.limits.sleep = func(ctx context.Context, d time.Duration) error {
		if d == HISTORY_AHEAD_WAIT {
			read()
		}
		return ctx.Err()
	}
	if err := b.serveRequests(b.ctx, session); err != nil {
		b.t.Fatal(err)
	}
	read()
	return items, most
}

// A pairing brings the history it asked for, once its chat list is read: of every chat with
// traffic since then, and nothing older, the latest chat first. It is said once, as past:
// read, with no file but what it was, in batches of a request that ends as any. It waits
// for its consumer, and goes on after a restart. Catches a chat of login codes read, a chat
// quiet since brought, an import a live message waits behind, and one asked for again with
// every list.
func TestAPairingBringsTheHistoryItAskedFor(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	day := 24 * time.Hour
	team := b.wroteTo(inTeam(), 3, time.Hour)
	filed := b.withFile(4, inTeam(), 5, "old")
	filed.Date = b.date() - 1800
	chats := map[string][]tg.MessageClass{
		forumChat:    b.wroteTo(inForum(), 950, 0),
		teamChat:     append([]tg.MessageClass{filed}, team...),
		beaChat:      b.wroteTo(withBea(), 2, 40*day),
		codeChats[0]: b.wroteTo(atDesk(codeChats[0]), 2, time.Minute),
	}
	old := b.wrote(0, inTeam(), bea.ID, "older than it asked")
	old.Date = b.date() - int((31 * day).Seconds())
	chats[teamChat] = append(chats[teamChat], old)
	f.has(b, chats)
	if err := owePast(b.ctx, b.store.DB, session.key().String(), b.now().Add(-30*day)); err != nil {
		t.Fatal(err)
	}
	if err := b.readChatList(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	b.drain(session)

	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	f.has(b, chats)
	running, err := b.store.historyRequests(b.ctx, session.key().String())
	if err != nil || len(running) != 2 || running[0].chat != forumChat || running[1].chat != teamChat {
		t.Fatalf("it asks for %+v (%v)", running, err)
	}

	items, most := b.reads(session)
	if most <= HISTORY_AHEAD || most > HISTORY_AHEAD+5 {
		t.Errorf("its consumer was owed %d items at once", most)
	}
	times := map[string]int{}
	for _, batch := range b.batchesIn(items) {
		for _, line := range batch.Messages {
			times[line.ExternalID]++
			if !batch.History || batch.Request == "" || line.Status["read"] == nil {
				t.Fatalf("a line of it is %s, of request %q", jsonOf(t, line), batch.Request)
			}
			if line.Content.File != nil {
				if line.Content.Kind != "media_placeholder" || line.Content.File.URI != "" || line.Content.File.Name != "plan.pdf" || line.Status["errors"] == nil {
					t.Errorf("its file is %s", jsonOf(t, line))
				}
			}
			if strings.Contains(line.Content.Text, "older") || !slices.Contains([]string{forumChat, teamChat}, line.ConversationAddress) {
				t.Errorf("it brought %s", jsonOf(t, line))
			}
		}
	}
	if len(times) != 954 {
		t.Errorf("it brought %d messages", len(times))
	}
	for id, n := range times {
		if n != 1 {
			t.Errorf("%s came %d times", id, n)
		}
	}
	var ends []string
	for _, item := range items {
		if item.Type == itemEvent {
			var word SessionEvent
			if decode(t, item.Body, &word); word.Event == "history_done" {
				ends = append(ends, fmt.Sprintln(word.Extra["chat"], word.Extra["messages"], word.Extra["reason"]))
			}
		}
	}
	if want := []string{fmt.Sprintln(teamChat, 4, "since"), fmt.Sprintln(forumChat, 950, "start")}; !slices.Equal(ends, want) {
		t.Errorf("it ended %q", ends)
	}

	if err := b.readChatList(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if again, err := b.store.historyRequests(b.ctx, session.key().String()); err != nil || len(again) != 0 {
		t.Errorf("the next list asks for %+v (%v)", again, err)
	}
}

// What a pairing asks for is what its two fields say, and 60 days when they say nothing;
// both at once, or a time that is none, is no pairing. Pairing again lets go of what the
// pairing before had yet to bring, and of nothing a consumer asked for. Catches a consumer
// that asked for none and is sent everything, and an account brought in twice.
func TestAPairingAsksForTheHistoryItsFieldsSay(t *testing.T) {
	b, f := newWiredBridge(t)
	owed := func() time.Time {
		t.Helper()
		state := &chatState{}
		var raw string
		if err := b.store.DB.QueryRow(`select state from bridge_chat_state where session = $1 and chat = $2`, testKey.String(), chatListKey).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		decode(t, []byte(raw), state)
		return fromMillis(state.HistorySince)
	}
	for _, fields := range []string{`"history_since":"2026-12-01T00:00:00Z","no_history":true`, `"history_since":"yesterday"`} {
		if resp, body := b.request("POST", "/sessions", `{"delivery":"pull","owner":"acme","phone_number":"5491100000100",`+fields+`}`); resp.StatusCode != 400 {
			t.Errorf("%s answered %d %s", fields, resp.StatusCode, body)
		}
	}
	before := b.now()
	b.signIn(f, "acme")
	if since := owed(); since.Before(before.AddDate(0, 0, -60).Add(-time.Second)) || since.After(b.now().AddDate(0, 0, -60)) {
		t.Errorf("a pairing that says nothing asks since %s", since)
	}

	b.signIn(f, "acme", `"history_since":"1970-01-01T00:00:00Z"`)
	if since := owed(); since.IsZero() || since.After(time.Unix(1, 0)) {
		t.Errorf("a pairing that asks for all of it asks since %s", since)
	}
	other := sessionKey{owner: testOwner, address: "777000999"}.String() // which nothing serves meanwhile
	for _, req := range []historyRequest{{id: "its", chat: teamChat, pairing: true}, {id: "theirs", chat: beaChat, count: 5}} {
		if err := startHistoryRequest(b.ctx, b.store.DB, other, req, b.now()); err != nil {
			t.Fatal(err)
		}
	}
	if err := owePast(b.ctx, b.store.DB, other, time.Time{}); err != nil {
		t.Fatal(err)
	}
	if left, err := b.store.historyRequests(b.ctx, other); err != nil || len(left) != 1 || left[0].id != "theirs" {
		t.Errorf("pairing again leaves %+v (%v)", left, err)
	}

	b.signIn(f, "acme", `"no_history":true`)
	if since := owed(); !since.IsZero() {
		t.Errorf("a pairing that asks for none asks since %s", since)
	}
}
