package main

import (
	"net/http"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// A channel the account only follows is announced and says nothing, whether its consumer
// wrote no rule or takes everything, until a rule's watch names it; one the account runs is a chat like
// any other, and its last word is that it runs it no more. A channel named by an update
// that does not say which it is, is asked about once. Catches every newsletter an account
// reads delivered as its conversations.
func TestAChannelFollowedIsHeardOnlyWhenWatched(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	paper := &tg.Channel{ID: 8002, AccessHash: 82, Title: "Paper", Broadcast: true, Photo: &tg.ChatPhotoEmpty{}}
	const paperChat = "-1000000008002"
	inPaper := &tg.PeerChannel{ChannelID: paper.ID}
	id := 0
	hears := func(channel *tg.Channel, updates ...tg.UpdateClass) WebhookBatch {
		t.Helper()
		id++
		if updates == nil {
			updates = []tg.UpdateClass{message(b.wrote(id, inPaper, 0, "today"))}
		}
		b.names(session, nil, []tg.ChatClass{channel}, updates...)
		return b.says(session)
	}

	if said := hears(paper); len(said.Messages) != 0 || len(said.ChatSeen) != 1 || said.ChatSeen[0].Address != paperChat {
		t.Errorf("to a consumer with no rule it says %s", jsonOf(t, said))
	}
	if said := hears(paper); jsonOf(t, said) != jsonOf(t, WebhookBatch{}) {
		t.Errorf("and the same day it says %s", jsonOf(t, said))
	}
	if code, body := b.read("/chats/" + paperChat); code != 200 || !strings.Contains(body, `"admin":false`) {
		t.Errorf("the channel is %d %s", code, body)
	}
	b.rule(session, `{"revision":"r1","mode":"all"}`)
	b.pass(CHAT_SEEN_DAILY)
	if said := hears(paper); len(said.Messages) != 0 || len(said.ChatSeen) != 1 || said.ChatSeen[0].Reason != seenDaily {
		t.Errorf("to a consumer that takes everything it says %s", jsonOf(t, said))
	}
	b.rule(session, `{"revision":"r2","mode":"none","watch":["-1000000008002"]}`)
	if said := hears(paper); len(said.Messages) != 1 {
		t.Errorf("watched, it says %s", jsonOf(t, said))
	}

	b.rule(session, `{"revision":"r3","mode":"all"}`)
	ours := *paper
	ours.SetAdminRights(tg.ChatAdminRights{PostMessages: true})
	if said := hears(&ours); len(said.Messages) != 1 || !said.Messages[0].ConversationAdmin {
		t.Errorf("run by the account, it says %s", jsonOf(t, said))
	}
	if said := hears(paper, &tg.UpdateChannel{ChannelID: paper.ID}); len(said.Rooms) != 1 || len(said.Rooms[0].Demoted) != 1 {
		t.Errorf("run by it no more, it says %s", jsonOf(t, said))
	}
	if said := hears(paper); len(said.Messages) != 0 {
		t.Errorf("and then it says %s", jsonOf(t, said))
	}

	// a channel an update names and says nothing of
	min := &tg.Channel{ID: 8003, AccessHash: 83, Title: "Wire", Broadcast: true, Min: true, Photo: &tg.ChatPhotoEmpty{}}
	runs, reads := false, f.count("channels.getFullChannel")
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		wire := *min
		wire.Min, wire.Creator = false, runs
		return &tg.MessagesChatFull{FullChat: &tg.ChannelFull{ID: min.ID, ChatPhoto: &tg.PhotoEmpty{}}, Chats: []tg.ChatClass{&wire}}, nil
	})
	if err := session.peers.setHash(b.ctx, "-1000000008003", peerBroadcast, 83); err != nil {
		t.Fatal(err)
	}
	inWire := &tg.PeerChannel{ChannelID: min.ID}
	for range 3 {
		if said := hears(min, message(b.wrote(1, inWire, 0, "x"))); len(said.Messages) != 0 {
			t.Errorf("a channel nobody knows says %s", jsonOf(t, said))
		}
	}
	if n := f.count("channels.getFullChannel") - reads; n != 1 {
		t.Errorf("it is asked about %d times", n)
	}
	runs = true
	b.pass(CHAT_READ_EVERY)
	if said := hears(min, message(b.wrote(2, inWire, 0, "x"))); len(said.Messages) != 1 {
		t.Errorf("a channel of the account's own says %s", jsonOf(t, said))
	}
}

// A rule names the account's own chat by its address or as `self`, and ignores it by one
// over a watch by the other; what it wrote is what it reads back, and what it is judged by
// after a restart. An @handle or a number would match nothing for ever, and is refused at
// the door. Catches a consumer that watches somebody and never hears of them, and a
// `self` that opens no chat.
func TestARuleNamesChatsByWhatItemsCallThem(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	id := 0
	writes := func() bool {
		id++
		b.hears(session, message(b.wrote(id, withMe(), 0, "a note")))
		return len(b.says(session).Messages) == 1
	}
	for rule, admits := range map[string]bool{
		`{"revision":"a","mode":"none","watch":["self"]}`:                        true,
		`{"revision":"b","mode":"none","watch":["777000111"]}`:                   true,
		`{"revision":"c","mode":"all","ignore":["self"]}`:                        false,
		`{"revision":"d","mode":"none","watch":["777000111"],"ignore":["self"]}`: false,
		`{"revision":"e","mode":"none","watch":["self"],"ignore":["777000111"]}`: false,
		`{"revision":"f","mode":"none"}`:                                         false,
		`{"revision":"g","mode":"none","watch":["` + testPhone + `"]}`:           false,
	} {
		if resp, body := b.request("PUT", "/sessions/"+testKey.String()+"/filter", rule); resp.StatusCode != 200 {
			t.Errorf("%s answered %d %s", rule, resp.StatusCode, body)
		}
		if got := writes(); got != admits {
			t.Errorf("%s admits the account's own chat: %v", rule, got)
		}
	}
	b.request("PUT", "/sessions/"+testKey.String()+"/filter", `{"revision":"self","mode":"none","watch":["self"]}`)
	b.restart()
	session = b.Get(testKey)
	b.answering(session)
	if !writes() {
		t.Error("after a restart, `self` admits nothing")
	}
	if _, body := b.request("GET", "/sessions/"+testKey.String()+"/filter", ""); !strings.Contains(string(body), `"watch":["self"]`) {
		t.Errorf("the rule reads back as %s", body)
	}
	for _, ref := range []string{"@bea", "+" + testPhone, "+5491166660200", "me", "Bea", "-", "12a", ""} {
		rule := `{"revision":"x","mode":"none","watch":["` + ref + `"]}`
		if resp, body := b.request("PUT", "/sessions/"+testKey.String()+"/filter", rule); resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("a rule that names %s answered %d %s", ref, resp.StatusCode, body)
		}
		pairing := `{"owner":"acme","delivery":"pull","phone_number":"+` + testPhone + `","filter":` + rule + `}`
		if resp, body := b.request("POST", "/sessions", pairing); resp.StatusCode != http.StatusUnprocessableEntity {
			t.Errorf("a pairing whose rule names %s answered %d %s", ref, resp.StatusCode, body)
		}
	}
}
