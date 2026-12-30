package main

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

func init() { HISTORY_PACE, HISTORY_AHEAD_WAIT = 0, 20*time.Millisecond }

// readsTo makes the fake say how far the other side of every chat has read.
func (f *fakeTelegram) readsTo(id int) {
	when(f, func(req *tg.MessagesGetPeerDialogsRequest) (bin.Encoder, error) {
		answer := &tg.MessagesPeerDialogs{}
		for _, peer := range req.Peers {
			switch peer := peer.(*tg.InputDialogPeer).Peer.(type) {
			case *tg.InputPeerUser:
				answer.Dialogs = append(answer.Dialogs, &tg.Dialog{Peer: &tg.PeerUser{UserID: peer.UserID}, ReadOutboxMaxID: id})
			case *tg.InputPeerChat:
				answer.Dialogs = append(answer.Dialogs, &tg.Dialog{Peer: &tg.PeerChat{ChatID: peer.ChatID}, ReadOutboxMaxID: id})
			case *tg.InputPeerChannel:
				answer.Dialogs = append(answer.Dialogs, &tg.Dialog{Peer: &tg.PeerChannel{ChannelID: peer.ChannelID}, ReadOutboxMaxID: id})
			}
		}
		return answer, nil
	})
}

type historyPage struct {
	Batch WebhookBatch `json:"batch"`
	Next  *string      `json:"next_cursor"`
}

func (b *bridge) page(chat, query string) (historyPage, int, string) {
	b.t.Helper()
	var page historyPage
	resp, body := b.request("GET", "/sessions/"+testKey.String()+"/chats/"+chat+"/messages?"+query, "")
	if resp.StatusCode == 200 {
		decode(b.t, body, &page)
	}
	return page, resp.StatusCode, string(body)
}

// A chat's history is answered in pages, from the newest back, each oldest first,
// until since or the chat's start; the rule has no say in it, and nothing of it is
// left in the stream. Catches a page that skips a message or says one twice.
func TestAChatsHistoryIsReadInPages(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.rule(session, `{"revision":"r1","mode":"none","watch":[]}`)
	f.keeps(b, inForum(), 330)
	f.readsTo(0)
	var pages []string
	query := "limit=150"
	for range 10 {
		page, code, raw := b.page(forumChat, query)
		if code != 200 || !page.Batch.History || page.Batch.Session != testKey.String() {
			t.Fatalf("a page answered %d %s", code, raw)
		}
		pages = append(pages, textsOf(page.Batch.Messages))
		if page.Next == nil {
			break
		}
		query = "limit=150&cursor=" + *page.Next
	}
	run := func(from, to int) string {
		var said []string
		for id := from; id <= to; id++ {
			said = append(said, fmt.Sprint("m", id))
		}
		return strings.Join(said, " ")
	}
	want := []string{run(181, 330), run(31, 180), run(1, 30)}
	if len(pages) != 3 || pages[0] != want[0] || pages[1] != want[1] || pages[2] != want[2] {
		t.Errorf("the pages are %q", pages)
	}
	since, _, _ := b.page(forumChat, "since="+stamp(b.now().Add(-5*time.Minute)))
	if got := textsOf(since.Batch.Messages); got != run(325, 330) || since.Next != nil {
		t.Errorf("since five minutes ago it says %q, and goes on at %v", got, since.Next)
	}
	if items := b.items(session); len(items) != 0 {
		t.Errorf("%d items were left in the stream", len(items))
	}
	for query, want := range map[string]int{"since=yesterday": 400, "cursor=x": 400, "limit=0": 400} {
		if _, code, raw := b.page(forumChat, query); code != want {
			t.Errorf("%s answered %d %s", query, code, raw)
		}
	}
	if _, code, raw := b.page("-1000000009999", ""); code != 404 || !strings.Contains(raw, "unknown_chat") {
		t.Errorf("a chat never met answered %d %s", code, raw)
	}
	when(f, func(*tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "CHANNEL_PRIVATE")
	})
	if _, code, raw := b.page(forumChat, ""); code != 404 {
		t.Errorf("a chat the account left answered %d %s", code, raw)
	}
}

// A message of the past is the line it was, with what became of it: read or only
// sent, the reactions it carries, its medium served as any, and a service message
// as its room line. Catches an old message shown as unread news.
func TestThePastSaysWhatBecameOfAMessage(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.readsTo(3)
	f.holdsFile([]byte("bytes"), "old")
	users, chats := everybody()
	reacted := b.wrote(4, inTeam(), testUser, "unread")
	set := b.reactedBy(inTeam(), 4, map[int64][]string{bea.ID: {"👍"}}).Reactions
	reacted.SetReactions(set)
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		if req.OffsetID != 0 {
			return &tg.MessagesMessages{}, nil
		}
		return &tg.MessagesMessages{Users: users, Chats: chats, Messages: []tg.MessageClass{
			b.withFile(5, inTeam(), 5, "old"), reacted, b.wrote(3, inTeam(), testUser, "read"),
			&tg.MessageService{ID: 2, PeerID: inTeam(), FromID: &tg.PeerUser{UserID: bea.ID}, Date: b.date(), Action: &tg.MessageActionChatEditTitle{Title: "Team"}},
			b.wrote(1, inTeam(), bea.ID, "from her"),
		}}, nil
	})
	page, code, raw := b.page(teamChat, "")
	if code != 200 || page.Next != nil || len(page.Batch.Messages) != 5 || len(page.Batch.Rooms) != 1 {
		t.Fatalf("the page is %d %s", code, raw)
	}
	for i, want := range []struct{ id, status string }{
		{"tgd.777000111.-4001.1", "read"}, {"tgd.777000111.-4001.3", "read"}, {"tgd.777000111.-4001.4", "sent"},
		{"tgd.777000111.-4001.4/reaction/5001/", "read"}, {"tgd.777000111.-4001.5", "read"},
	} {
		line := page.Batch.Messages[i]
		if !strings.HasPrefix(line.ExternalID, want.id) || line.Status[want.status] == nil || len(line.Status) != 1 {
			t.Errorf("line %d is %s", i, jsonOf(t, line))
		}
	}
	if page.Batch.Rooms[0].Name != "Team" {
		t.Errorf("its room line is %s", jsonOf(t, page.Batch.Rooms[0]))
	}
	if resp, body := b.request("GET", "/sessions/"+testKey.String()+"/"+page.Batch.Messages[4].Content.File.URI, ""); resp.StatusCode != 200 || string(body) != "bytes" {
		t.Errorf("its medium answered %d %s", resp.StatusCode, body)
	}
	if items := b.items(session); len(items) != 0 {
		t.Errorf("%d items were left in the stream", len(items))
	}
}

// asksHistory posts a history request and answers its status and its id.
func (b *bridge) asksHistory(chat, body string) (int, string, string) {
	b.t.Helper()
	resp, data := b.request("POST", "/sessions/"+testKey.String()+"/chats/"+chat+"/history", body)
	var answer struct{ Request, Code string }
	decode(b.t, data, &answer)
	return resp.StatusCode, answer.Request, answer.Code
}

// ends serves the session's requests until none is left, and answers the word each
// ended with.
func (b *bridge) ends(session *Session) (done []string) {
	b.t.Helper()
	if err := b.serveRequests(b.ctx, session); err != nil {
		b.t.Fatal(err)
	}
	for _, word := range b.words(session) {
		if word.Event == "history_done" {
			done = append(done, fmt.Sprintf("%v %v %v", word.Extra["chat"], word.Extra["messages"], word.Extra["reason"]))
		}
	}
	return done
}

// A request brings a chat's history through the stream, each batch under its name,
// and ends in a word that says how much and why: its count, its since, the chat's
// start. A process that stops halfway goes on from the last page that landed.
// Catches a history half delivered and called done.
func TestAHistoryRequestIsServedThroughTheStream(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.keeps(b, inForum(), 330)
	f.readsTo(0)
	history, pages := f.answers["messages.getHistory"], 0
	f.answers["messages.getHistory"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if pages++; pages == 3 {
			return nil, errors.New("the line went dead")
		}
		return history(req, key)
	}
	code, id, _ := b.asksHistory(forumChat, `{"since":"2026-12-01T00:00:00Z"}`)
	if code != http.StatusAccepted || id == "" {
		t.Fatalf("a request answered %d", code)
	}
	if code, first, why := b.asksHistory(forumChat, `{"count":5}`); code != 409 || why != "in_flight" || first != id {
		t.Errorf("a second one on the chat answered %d %s, of request %q", code, why, first)
	}
	if err := b.serveRequests(b.ctx, session); err == nil {
		t.Fatal("a page that failed is taken for one that landed")
	}
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	f.keeps(b, inForum(), 330)
	f.readsTo(0)
	if done := b.ends(session); len(done) != 1 || done[0] != forumChat+" 330 start" {
		t.Errorf("it ended %v", done)
	}
	said := map[string]int{}
	for _, batch := range b.batches(session) {
		if len(batch.Messages) > 0 && (!batch.History || batch.Request != id) {
			t.Errorf("a batch of it is history %v, of request %q", batch.History, batch.Request)
		}
		for _, line := range batch.Messages {
			said[line.Content.Text]++
		}
	}
	for n := 1; n <= 330; n++ {
		if said[fmt.Sprint("m", n)] != 1 {
			t.Fatalf("m%d came %d times", n, said[fmt.Sprint("m", n)])
		}
	}
	b.drain(session)

	b.asksHistory(forumChat, `{"count":120}`)
	if done := b.ends(session); len(done) != 1 || done[0] != forumChat+" 120 count" {
		t.Errorf("a count ended %v", done)
	}
	b.drain(session)
	b.asksHistory(forumChat, `{"since":"`+stamp(b.now().Add(-5*time.Minute))+`","count":500}`)
	if done := b.ends(session); len(done) != 1 || done[0] != forumChat+" 6 since" {
		t.Errorf("a since ended %v", done)
	}
}

// Whichever answer of the store's is lost as a history request is kept, one that landed is
// served there and then. Catches a request that failed, that every one after it is told is
// running, and that nobody serves until the session connects again. Runs with
// TEST_POSTGRES_URL.
func TestAHistoryRequestIsServedWhateverAnswerIsLost(t *testing.T) {
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.met(session)
	b.asksHistory(forumChat, `{"count":5}`) // what a request is judged by is read once
	whole, landed := b.store.DB, 0
	defer func() { b.store.DB = whole }()
	for lost := int64(1); ; lost++ {
		if _, err := whole.Exec(`delete from bridge_history_requests`); err != nil {
			t.Fatal(err)
		}
		select {
		case <-session.asked:
		default:
		}
		through, asked := losing(t, b.dsn, lost)
		b.store.DB = limited(t, through, 200*time.Millisecond)
		code, _, _ := b.asksHistory(forumChat, `{"count":5}`)
		b.store.DB = whole
		running, err := b.store.historyRequests(b.ctx, testKey.String())
		if err != nil {
			t.Fatal(err)
		}
		told := false
		select {
		case <-session.asked:
			told = true
		default:
		}
		if len(running) == 1 && !told {
			t.Errorf("answer %d lost: the request answered %d, is kept, and nobody is told to serve it", lost, code)
		}
		if code != http.StatusAccepted && len(running) == 1 {
			landed++
		}
		if asked.Load() < lost {
			if code != http.StatusAccepted || landed == 0 {
				t.Errorf("with every answer a request answers %d, and %d landed with theirs lost", code, landed)
			}
			return
		}
	}
}

// A chat the rule refuses is not asked for, one it refuses halfway is let go, and
// so is one Telegram refuses; what a request says is enough to serve it. Catches a
// request that never ends, and one that leaks an unwatched chat.
func TestAHistoryRequestThatIsNotServed(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.keeps(b, inForum(), 330)
	f.readsTo(0)
	for body, want := range map[string]string{`{}`: "invalid", `{"count":0}`: "invalid", `{"since":"soon"}`: "bad_request"} {
		if code, _, why := b.asksHistory(forumChat, body); why != want {
			t.Errorf("%s answered %d %s", body, code, why)
		}
	}
	b.rule(session, `{"revision":"r1","mode":"none","watch":["-4001"]}`)
	if code, _, why := b.asksHistory(forumChat, `{"count":5}`); code != 409 || why != "outside_filter" {
		t.Errorf("a chat outside the rule answered %d %s", code, why)
	}
	b.rule(session, `{"revision":"r2","mode":"all"}`)
	b.asksHistory(forumChat, `{"count":5}`)
	b.rule(session, `{"revision":"r3","mode":"none","watch":["-4001"]}`)
	if done := b.ends(session); len(done) != 1 || done[0] != forumChat+" 0 refused" || f.count("messages.getHistory") != 0 {
		t.Errorf("a chat let go halfway ended %v, after %d reads", done, f.count("messages.getHistory"))
	}
	for _, batch := range b.batches(session) {
		if len(batch.Messages) > 0 {
			t.Errorf("it said %s", jsonOf(t, batch))
		}
	}
	b.drain(session)
	when(f, func(*tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "CHAT_ID_INVALID")
	})
	b.asksHistory(teamChat, `{"count":5}`)
	if done := b.ends(session); len(done) != 1 || done[0] != teamChat+" 0 refused" {
		t.Errorf("a chat Telegram refuses ended %v", done)
	}
}
