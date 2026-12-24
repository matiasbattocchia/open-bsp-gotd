package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/rpc"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// Telegram takes a message and the line drops before it says so: nobody knows whether
// it went out, and the answer is 504 unconfirmed, with nothing about having been sent.
// Under its key the same send is resolved: Telegram knows it by its id. Catches a
// consumer told that nothing went out, who sends it twice.
func TestAnAnswerThatIsLostIsNotARefusal(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.met(session)
	var ids []int64
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		if ids = append(ids, req.RandomID); len(ids) == 1 {
			return lineDrops{}, nil
		}
		return nil, tgerr.New(500, "RANDOM_ID_DUPLICATE")
	})
	lost := b.dispatch(session, "k1", saying(beaChat, text("See you at 5")))
	if lost.code != http.StatusGatewayTimeout || lost.Code != "unconfirmed" || lost.Sent != nil {
		t.Fatalf("a lost answer is %d %s", lost.code, lost.raw)
	}
	users, chats := everybody()
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		if req.OffsetID != 0 {
			return &tg.MessagesMessages{}, nil
		}
		return &tg.MessagesMessages{Messages: []tg.MessageClass{b.wrote(73, withBea(), testUser, "See you at 5")}, Users: users, Chats: chats}, nil
	})
	b.pass(3 * time.Second)
	var again dispatched
	eventually(t, "the line is up again", func() bool {
		again = b.dispatch(session, "k1", saying(beaChat, text("See you at 5")))
		return again.Code != "not_connected"
	})
	if again.code != 200 || again.ID != external(beaChat, 73) || len(ids) != 2 || ids[0] != ids[1] {
		t.Errorf("sent again under its key, as %v, it answers %d %s", ids, again.code, again.raw)
	}
}

// Whatever changes something says so when its answer is lost, or never comes: a
// reaction, an edit, a contact, a group's making. What never left the bridge is said to
// have never left it. Catches a group made twice.
func TestEveryChangeCanBeUnconfirmed(t *testing.T) {
	b := newBridge(t)
	SEND_TIMEOUT = 50 * time.Millisecond
	t.Cleanup(func() { SEND_TIMEOUT = time.Minute })
	session, f := b.talking("acme")
	b.met(session)
	b.hears(session, message(b.wrote(5, withBea(), bea.ID, "hi")))
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) { return nil, rpc.ErrResultLost })
	when(f, func(*tg.MessagesEditMessageRequest) (bin.Encoder, error) { return nil, rpc.ErrResultLost })
	when(f, func(*tg.ContactsAddContactRequest) (bin.Encoder, error) { return nil, context.Canceled })
	when(f, func(*tg.MessagesCreateChatRequest) (bin.Encoder, error) { return nil, rpc.ErrResultLost })
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		time.Sleep(200 * time.Millisecond)
		return nil, errors.New("too late")
	})
	about := fmt.Sprintf(`"re_message_id":%q`, external(beaChat, 5))
	for what, body := range map[string]string{
		"a reaction":           saying(beaChat, `{"type":"data","kind":"reaction","data":{"action":"add","name":"👍"},`+about+`}`),
		"an edit":              saying(beaChat, `{"type":"data","kind":"edit","text":"new",`+about+`}`),
		"a contact":            `{"type":"contact","contact":{"name":"Bea"},"record":{"conversation_address":"5001"}}`,
		"a text with no reply": saying(beaChat, text("hi")),
	} {
		if answer := b.dispatch(session, "", body); answer.code != 504 || answer.Code != "unconfirmed" {
			t.Errorf("%s answers %d %s", what, answer.code, answer.raw)
		}
	}
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) { // as gotd says it had no line to send it on
		return nil, fmt.Errorf("wait for reconnect: %w", context.DeadlineExceeded)
	})
	if answer := b.dispatch(session, "", saying(beaChat, text("hi"))); answer.code != 503 || answer.Code != "not_connected" {
		t.Errorf("what never left answers %d %s", answer.code, answer.raw)
	}
	if code, body := b.writes("POST", "/chats", `{"name":"Plan","members":["5001"]}`); code != 504 || !strings.Contains(body, "unconfirmed") {
		t.Errorf("a group answers %d %s", code, body)
	}
	when(f, func(*tg.MessagesCreateChatRequest) (bin.Encoder, error) {
		return &tg.MessagesInvitedUsers{Updates: &tg.Updates{}}, nil
	})
	if code, body := b.writes("POST", "/chats", `{"name":"Plan","members":["5001"]}`); code != 504 || !strings.Contains(body, "unconfirmed") {
		t.Errorf("a group made and not named answers %d %s", code, body)
	}
}

// A send made again answers its own message: none another send was answered with, and
// of those left the one nearest to when it was first tried. Catches two messages that
// say the same thing filed as one.
func TestASendIsNotTakenForAnother(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 72)
	if one := b.dispatch(session, "k0", saying(beaChat, text("ok"))); one.ID != external(beaChat, 72) {
		t.Fatalf("the first is answered %s", one.raw)
	}
	if two := b.dispatch(session, "", saying(beaChat, text("ok"))); two.ID != external(beaChat, 73) {
		t.Fatalf("the second is answered %s", two.raw)
	}
	b.pass(20 * time.Second)
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) { return nil, rpc.ErrResultLost })
	b.dispatch(session, "k1", saying(beaChat, text("ok")))
	b.pass(50 * time.Second)
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return nil, tgerr.New(500, "RANDOM_ID_DUPLICATE")
	})
	users, chats := everybody()
	var messages []tg.MessageClass // 73 is dated as k1's first try is, and 75 is written by hand
	for id, ago := range map[int]int{72: 70, 73: 50, 74: 48, 75: 10} {
		one := b.wrote(id, withBea(), testUser, "ok")
		one.Date = b.date() - ago
		messages = append(messages, one)
	}
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		if req.OffsetID != 0 {
			return &tg.MessagesMessages{}, nil
		}
		return &tg.MessagesMessages{Messages: messages, Users: users, Chats: chats}, nil
	})
	if again := b.dispatch(session, "k1", saying(beaChat, text("ok"))); again.code != 200 || again.ID != external(beaChat, 74) {
		t.Errorf("made again it is answered %d %s", again.code, again.raw)
	}
}

// A key used again past its keep is another message, under another id: Telegram, which
// may remember the first, does not take it for that one. One Telegram has and the bridge
// finds nowhere is not said to be sent. Catches a daily message answered `sent` that
// never went out.
func TestAKeyPastItsKeepIsAnotherMessage(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 72)
	b.dispatch(session, "daily", saying(beaChat, text("one")))
	first := last[*tg.MessagesSendMessageRequest](f).RandomID
	b.pass(IDEMPOTENCY_KEEP + time.Minute)
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return nil, tgerr.New(500, "RANDOM_ID_DUPLICATE")
	})
	when(f, func(*tg.MessagesGetHistoryRequest) (bin.Encoder, error) { return &tg.MessagesMessages{}, nil })
	answer := b.dispatch(session, "daily", saying(beaChat, text("two")))
	if second := last[*tg.MessagesSendMessageRequest](f).RandomID; first == second {
		t.Errorf("both go out under %d", first)
	}
	if answer.code != 504 || answer.Code != "unconfirmed" {
		t.Errorf("a message found nowhere is answered %d %s", answer.code, answer.raw)
	}
}

// A button's press that may have been made is not made again under its key, by a retry
// or by the next process, and gotd does not make it again by itself. Catches an order
// placed twice.
func TestAPressIsMadeOnce(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.hears(session, message(b.buttons(5, inline(&tg.InlineButtonTypeCallback{Data: []byte("pay")}))))
	when(f, func(*tg.MessagesGetBotCallbackAnswerRequest) (bin.Encoder, error) { return nil, rpc.ErrResultLost })
	body := saying("5003", fmt.Sprintf(`{"type":"text","text":"Option 1","re_message_id":%q}`, external("5003", 5)))
	first := b.dispatch(session, "k1", body)
	again := b.dispatch(session, "k1", body)
	if first.code != 504 || first.Code != "unconfirmed" || again.raw != first.raw || again.header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("a press answers %d %s, then %d %s", first.code, first.raw, again.code, again.raw)
	}
	var req dispatchRequest
	decode(t, []byte(body), &req)
	hash, _ := bodyHash(req)
	var dead dispatchKeys // the process that ended over it
	if _, err := dead.claim(b.ctx, b.store.DB, testKey.String(), "k2", hash, b.now()); err != nil {
		t.Fatal(err)
	}
	if cut := b.dispatch(session, "k2", body); cut.code != 504 || cut.Code != "unconfirmed" {
		t.Errorf("a press another process was making answers %d %s", cut.code, cut.raw)
	}
	if n := f.count("messages.getBotCallbackAnswer"); n != 1 {
		t.Errorf("the button is pressed %d times", n)
	}
	if wait := readTimeout(&tg.MessagesGetBotCallbackAnswerRequest{}); wait != 0 {
		t.Errorf("gotd presses again after %s", wait)
	}
}

// A file's link is signed anew at each try, and how long the account stays online is
// counted from it: a send that differs in them alone is the same send. Catches a file
// refused for good because its first try failed.
func TestAFileSentAgainWithANewLinkIsTheSameSend(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	f.takesFiles()
	var down atomic.Bool
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		fmt.Fprint(w, "%PDF-1.7")
	}))
	defer storage.Close()
	send := func(signature string) dispatched {
		return b.dispatch(session, "k1", withLink(saying(beaChat, `{"type":"file","kind":"document","file":{"mime_type":"application/pdf","name":"a.pdf"}}`),
			storage.URL+"/a.pdf?signature="+signature))
	}
	down.Store(true)
	if failed := send("one"); failed.code != 503 || strings.Contains(failed.raw, "signature") {
		t.Fatalf("a storage that is down answers %d %s", failed.code, failed.raw)
	}
	down.Store(false)
	sent := send("two")
	if sent.code != 200 {
		t.Fatalf("signed anew it answers %d %s", sent.code, sent.raw)
	}
	if again := send("three"); again.raw != sent.raw || f.count("messages.sendMedia") != 1 {
		t.Errorf("once sent it answers %d %s", again.code, again.raw)
	}
	engaged := func(until string) string {
		return strings.TrimSuffix(saying(beaChat, text("hi")), "}") + `,"engaged_until":"` + until + `"}`
	}
	b.dispatch(session, "k2", engaged("2026-01-01T00:00:00Z"))
	if again := b.dispatch(session, "k2", engaged("2026-01-01T00:01:00Z")); again.header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("engaged for longer it answers %d %s", again.code, again.raw)
	}
}
