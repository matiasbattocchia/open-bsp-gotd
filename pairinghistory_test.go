package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/transport"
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

// pairedFor has a pairing made now ask for the history of chats since back ago, and reads
// the chat list, which asks for it chat by chat. The stream is empty after it.
func (b *bridge) pairedFor(session *Session, f *fakeTelegram, back time.Duration, chats map[string][]tg.MessageClass) {
	b.t.Helper()
	f.has(b, chats)
	if err := owePast(b.ctx, b.store.DB, session.key().String(), b.now().Add(-back)); err != nil {
		b.t.Fatal(err)
	}
	if err := b.readChatList(b.ctx, session); err != nil {
		b.t.Fatal(err)
	}
	b.drain(session)
}

// asked are the chats the session has a request running on, in the order they are served.
func (b *bridge) asked(session *Session) (chats []string) {
	b.t.Helper()
	running, err := b.store.historyRequests(b.ctx, session.key().String())
	if err != nil {
		b.t.Fatal(err)
	}
	for _, req := range running {
		chats = append(chats, req.chat)
	}
	return chats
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
	b.pairedFor(session, f, 30*day, chats)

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
	if want := []string{fmt.Sprintln(forumChat, 950, "start"), fmt.Sprintln(teamChat, 4, "since")}; !slices.Equal(ends, want) {
		t.Errorf("it ended %q", ends)
	}

	if err := b.readChatList(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if again := b.asked(session); len(again) != 0 {
		t.Errorf("the next list asks for %v", again)
	}
}

// What is said after a pairing comes live, unread and with its file, and the pairing's
// history ends where that begins: at a message said before the chat list was read, by a
// bridge that failed to read it and started again, as at one said after. Catches a message
// brought twice, the second time as read.
func TestAPairingsHistoryEndsWhereTheLiveBegins(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	chats := map[string][]tg.MessageClass{teamChat: b.wroteTo(inTeam(), 3, time.Hour), forumChat: b.wroteTo(inForum(), 3, time.Hour)}
	if err := owePast(b.ctx, b.store.DB, session.key().String(), b.now().Add(-30*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	when(f, func(*tg.MessagesGetDialogsRequest) (bin.Encoder, error) { return nil, errors.New("the line went dead") })
	if err := b.readChatList(b.ctx, session); err == nil {
		t.Fatal("a list that failed is taken for one that was read")
	}
	live := map[string]bool{}
	says := func(id int, chat tg.PeerClass) {
		b.pass(time.Minute)
		msg := b.withFile(id, chat, 5, "new")
		b.hears(session, message(msg))
		live[session.messageID(peerAddress(chat), id)] = true
		chats[peerAddress(chat)] = append([]tg.MessageClass{msg}, chats[peerAddress(chat)]...)
	}
	says(8, inTeam())
	says(9, inTeam())
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	f.has(b, chats)
	if err := b.readChatList(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	says(10, inTeam())
	says(4, inForum())

	items, _ := b.reads(session)
	times := map[string]int{}
	for _, batch := range b.batchesIn(items) {
		for _, line := range batch.Messages {
			times[line.ExternalID]++
			if read := line.Status["read"] != nil; live[line.ExternalID] == read || live[line.ExternalID] == batch.History {
				t.Errorf("a message, live %t, came as history %t: %s", live[line.ExternalID], batch.History, jsonOf(t, line))
			}
		}
	}
	if len(times) != 10 || slices.Max(slices.Collect(maps.Values(times))) != 1 {
		t.Errorf("the messages came %v times", times)
	}
}

// A pairing's history leaves out what its consumer was told, whatever told it: a message
// that came live, sent before the pairing by Telegram's clock; a request of its own that
// ended before the chat list was read; and the pairing before, while the bridge holds the
// session. A new session is told it all. Catches a message told again as read, and one
// left out that nobody was told.
func TestAPairingsHistoryLeavesOutWhatWasTold(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.drain(session)
	chats := map[string][]tg.MessageClass{teamChat: b.wroteTo(inTeam(), 3, time.Hour), forumChat: b.wroteTo(inForum(), 3, 2*time.Hour)}
	names := map[string]string{teamChat: "team", forumChat: "forum"}
	tells := func(what string, items []StreamItem, want ...string) {
		t.Helper()
		var told []string
		for _, batch := range b.batchesIn(items) {
			how := "live"
			if batch.History {
				how = "past"
			}
			for _, line := range batch.Messages {
				told = append(told, fmt.Sprint(names[line.ConversationAddress], line.ExternalID[strings.LastIndex(line.ExternalID, "."):], " ", how))
			}
		}
		if slices.Sort(told); !slices.Equal(told, want) {
			t.Errorf("%s tells %q, not %q", what, told, want)
		}
	}
	pairs := func() {
		t.Helper()
		if err := owePast(b.ctx, b.store.DB, session.key().String(), b.now().Add(-30*24*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	brings := func() []StreamItem {
		t.Helper()
		f.has(b, chats)
		if err := b.readChatList(b.ctx, session); err != nil {
			t.Fatal(err)
		}
		b.drain(session)
		items, _ := b.reads(session)
		return items
	}
	says := func(id int, ago time.Duration) *tg.Message {
		msg := b.wrote(id, inTeam(), bea.ID, "new")
		msg.Date -= int(ago.Seconds())
		chats[teamChat] = append([]tg.MessageClass{msg}, chats[teamChat]...)
		return msg
	}

	pairs()
	b.pass(time.Second)
	b.hears(session, message(says(8, 5*time.Second)))
	edited := b.wrote(2, inTeam(), bea.ID, "amended") // which tells of the edit, and not of the message
	edited.SetEditDate(b.date())
	b.hears(session, &tg.UpdateEditMessage{Message: edited})
	live := b.items(session)
	b.acknowledges(session, live)
	tells("what was said since the pairing", live, "team.8 live")
	f.has(b, chats)
	if code, _, why := b.asksHistory(forumChat, `{"count":2}`); code != http.StatusAccepted {
		t.Fatalf("a request answered %d %s", code, why)
	}
	own, _ := b.reads(session)
	tells("its own request", own, "forum.2 past", "forum.3 past")
	tells("the pairing", brings(), "forum.1 past", "team.1 past", "team.2 past", "team.3 past")

	says(9, 0) // and the bridge does not hear of it
	pairs()
	b.restart() // a pairing's session starts anew too
	session = b.Get(testKey)
	f = b.answering(session)
	tells("pairing again", brings(), "team.9 past")

	if resp, body := b.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("ending the session answered %d %s", resp.StatusCode, body)
	}
	session, f = b.talking("acme")
	b.met(session)
	b.drain(session)
	pairs()
	tells("a new session's pairing", brings(), "forum.1 past", "forum.2 past", "forum.3 past",
		"team.1 past", "team.2 past", "team.3 past", "team.8 past", "team.9 past")
}

// What a consumer asks for itself comes before what its pairing asked for, on a stream that
// is not read too, and after a page of it failed as before. One on a chat the pairing's runs
// on is told which that is. Catches a request that waits until the account is imported.
func TestAConsumersRequestComesBeforeItsPairings(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.pairedFor(session, f, 30*24*time.Hour, map[string][]tg.MessageClass{
		forumChat: b.wroteTo(inForum(), 1500, 0), teamChat: b.wroteTo(inTeam(), 300, time.Hour), beaChat: b.wroteTo(withBea(), 250, 40*24*time.Hour),
	})
	running, err := b.store.historyRequests(b.ctx, session.key().String())
	if err != nil {
		t.Fatal(err)
	}
	if code, id, why := b.asksHistory(teamChat, `{"count":5}`); code != 409 || why != "in_flight" || id != running[1].id {
		t.Errorf("a chat its pairing's request runs on answered %d %s, of request %q", code, why, id)
	}
	if code, _, _ := b.asksHistory(beaChat, `{"count":150}`); code != http.StatusAccepted {
		t.Fatalf("a request answered %d", code)
	}
	if asked := b.asked(session); !slices.Equal(asked, []string{beaChat, forumChat, teamChat}) {
		t.Errorf("the turns are %v", asked)
	}

	history, failed := f.answers["messages.getHistory"], false
	f.answers["messages.getHistory"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if _, direct := req.(*tg.MessagesGetHistoryRequest).Peer.(*tg.InputPeerUser); direct && !failed {
			failed = true
			return nil, errors.New("the line went dead")
		}
		return history(req, key)
	}
	enough, stop := context.WithCancel(b.ctx)
	defer stop()
	began := b.now()
	b.limits.sleep = func(ctx context.Context, d time.Duration) error { // and nobody reads
		if b.pass(d); b.now().Sub(began) > 2*HISTORY_RETRY {
			stop()
		}
		return ctx.Err()
	}
	if err := b.serveRequests(enough, session); err == nil {
		t.Fatal("the pairing's history ended with nobody to read it")
	}
	var done []string
	for _, word := range b.words(session) {
		done = append(done, fmt.Sprint(word.Event, " ", word.Extra["chat"], " ", word.Extra["messages"]))
	}
	if !slices.Equal(done, []string{"history_done " + beaChat + " 150"}) {
		t.Errorf("after two minutes the stream says %v", done)
	}
	if asked := b.asked(session); !slices.Equal(asked, []string{forumChat, teamChat}) {
		t.Errorf("after two minutes it still asks for %v", asked)
	}
}

// A consumer away for longer than its window loses what the stream held, and no more of its
// pairing's history, however long it is away: the gap that says so waits for it, and the
// import with that. Catches an account imported into a stream nobody reads.
func TestAPairingsHistoryWaitsForAConsumerThatIsAway(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	const all = 2000
	b.pairedFor(session, f, 30*24*time.Hour, map[string][]tg.MessageClass{forumChat: b.wroteTo(inForum(), all, 0)})
	var items []StreamItem
	read := func() {
		owed := b.items(session)
		items = append(items, owed...)
		b.acknowledges(session, owed)
	}
	windows := 0
	b.limits.sleep = func(ctx context.Context, d time.Duration) error {
		if d != HISTORY_AHEAD_WAIT {
			return ctx.Err()
		}
		if windows == 5 {
			read()
			return ctx.Err()
		}
		windows++
		b.pass(13 * time.Hour)
		b.stream.sweep(b.ctx)
		return ctx.Err()
	}
	if err := b.serveRequests(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	read()
	came := 0
	for _, batch := range b.batchesIn(items) {
		came += len(batch.Messages)
	}
	if lost := all - came; windows != 5 || lost == 0 || lost > (HISTORY_AHEAD+1)*HISTORY_PAGE {
		t.Errorf("away for %d windows, it lost %d messages of %d", windows, lost, all)
	}
}

// A chat the rule cannot judge as the list is read, for want of its size, is asked for all
// the same, and judged as its turn comes. Catches one that is left out for good.
func TestAPairingsHistoryIsAskedForOfAChatNotJudgedYet(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":1000}}`)
	tells := false
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		if !tells {
			return nil, errors.New("the line went dead")
		}
		full := &tg.ChannelFull{ID: forum.ID, ChatPhoto: &tg.PhotoEmpty{}}
		full.SetParticipantsCount(300)
		return &tg.MessagesChatFull{FullChat: full}, nil
	})
	b.pairedFor(session, f, 30*24*time.Hour, map[string][]tg.MessageClass{forumChat: b.wroteTo(inForum(), 20, 0)})
	if asked := b.asked(session); !slices.Equal(asked, []string{forumChat}) {
		t.Fatalf("with a chat's size not told, it asks for %v", asked)
	}
	tells = true
	items, _ := b.reads(session)
	came := 0
	for _, batch := range b.batchesIn(items) {
		came += len(batch.Messages)
	}
	if came != 20 {
		t.Errorf("once told, it brought %d messages", came)
	}
}

// A chat where Telegram hands out codes is never asked for, with a store that answers
// nothing as the rest are. Catches one named by the word its request ends with.
func TestAPairingsHistoryNamesNoChatOfCodes(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.met(session)
	states, newest := map[string]*chatState{}, map[string]int{}
	for _, chat := range append([]string{teamChat}, codeChats...) {
		states[chat], newest[chat] = &chatState{Listed: true, LastAt: millis(b.now())}, 1
	}
	broken, cut := context.WithCancel(b.ctx)
	cut()
	r := b.newRun(session, nil, nil)
	b.askPast(broken, r, states, newest, 1)
	if err := r.write(b.ctx, nil); err != nil {
		t.Fatal(err)
	}
	if asked := b.asked(session); !slices.Equal(asked, []string{teamChat}) {
		t.Errorf("it asks for %v", asked)
	}
}

// noLine is a network that is down.
type noLine struct{ dcs.Resolver }

func (noLine) Primary(context.Context, int, dcs.List) (transport.Conn, error) {
	return nil, errors.New("the network is down")
}

// What is said between a pairing and the session's first connection, here an hour and a
// restart later, Telegram tells nobody by itself: it comes as the pairing's history, in a
// direct chat and in a `-100` one. A pairing that asked for none hears of nothing older, by
// Telegram's clock whatever the machine's says, and one that asked for some hears that too.
// What comes live before the chat list is read comes once. Catches a message lost in
// silence, the pairing's own second with it, one from before the pairing sent to a consumer
// that wants none, and one told twice.
func TestWhatIsSaidBeforeTheFirstConnectionIsNotLost(t *testing.T) {
	for name, pairing := range map[string]struct {
		noHistory bool
		off       time.Duration // how far ahead of Telegram's clock the machine's is
	}{
		"no history asked for":              {noHistory: true},
		"by a machine whose clock is ahead": {noHistory: true, off: time.Hour},
		"by one whose clock is behind":      {noHistory: true, off: -time.Hour},
		"60 days of history":                {},
	} {
		t.Run(name, func(t *testing.T) {
			b, f := newWiredBridge(t)
			b.off = pairing.off
			b.restart()
			var clients atomic.Int64
			b.servers = func(opts *telegram.Options) {
				f.dial(opts)
				if clients.Add(1) > 1 { // the pairing's is the first
					opts.Resolver = noLine{}
				}
			}
			said := func(id int, chat tg.PeerClass, text string) *tg.Message {
				msg := b.wrote(id, chat, bea.ID, text)
				msg.Date -= int(pairing.off.Seconds())
				return msg
			}
			older := []tg.MessageClass{said(1, withBea(), "older"), said(40, inForum(), "older in the forum")}
			b.pass(time.Minute + 700*time.Millisecond)

			f.takesCode("12345", false)
			_, state, _ := b.step("POST", "/sessions", fmt.Sprintf(`{"delivery":"pull","owner":"acme","phone_number":"+54 9 11 0000-0100","no_history":%t}`, pairing.noHistory))
			if status, state, _ := b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`); status != http.StatusOK || state.Status != pairPaired {
				t.Fatalf("the code answered %d %+v", status, state)
			}
			atOnce := said(2, withBea(), "at once")
			b.pass(time.Minute)
			later := said(41, inForum(), "a minute later")

			b.pass(time.Hour)
			live := said(3, withBea(), "live")
			f.has(b, map[string][]tg.MessageClass{beaChat: {live, atOnce, older[0]}, forumChat: {later, older[1]}})
			list, heard := f.answers["messages.getDialogs"], make(chan struct{})
			whenBy(f, func(req *tg.MessagesGetDialogsRequest, key string) (bin.Encoder, error) {
				select {
				case <-heard:
				case <-t.Context().Done():
				}
				return list(req, key)
			})
			b.restart()
			session := b.Get(testKey)
			eventually(t, "the start's catch-up", func() bool { return f.count("updates.getDifference") > 0 })
			f.push(session.Device, &tg.UpdateNewMessage{Message: live, Pts: f.state.Pts + 1, PtsCount: 1})
			eventually(t, "a message comes live", func() bool {
				have, err := b.store.indexed(b.ctx, testKey.String(), messageKey{beaChat, live.ID})
				return err == nil && have != nil && have.said
			})
			close(heard)

			var items []StreamItem
			eventually(t, "its history ends in both chats", func() bool {
				owed := b.items(session)
				b.acknowledges(session, owed) // it goes no faster than its consumer
				items = append(items, owed...)
				return strings.Count(jsonOf(t, items), "history_done") == 2
			})
			var told []string
			for _, batch := range b.batchesIn(items) {
				for _, line := range batch.Messages {
					told = append(told, fmt.Sprintf("%s, past %t", line.Content.Text, batch.History))
				}
			}
			want := []string{"a minute later, past true", "at once, past true", "live, past false"}
			if !pairing.noHistory {
				want = append(want, "older in the forum, past true", "older, past true")
			}
			if slices.Sort(told); !slices.Equal(told, want) {
				t.Errorf("it tells %q, not %q", told, want)
			}
		})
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
	if err := owePast(b.ctx, b.store.DB, other, b.now()); err != nil {
		t.Fatal(err)
	}
	if left, err := b.store.historyRequests(b.ctx, other); err != nil || len(left) != 1 || left[0].id != "theirs" {
		t.Errorf("pairing again leaves %+v (%v)", left, err)
	}

	b.signIn(f, "acme", `"no_history":true`)
	if since := owed(); since.Before(b.now().Add(-time.Minute)) || since.After(b.now()) {
		t.Errorf("a pairing that asks for none, and brings what is said after it, asks since %s", since)
	}
}
