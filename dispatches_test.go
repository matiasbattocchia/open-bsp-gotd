package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// saying is a message dispatch's body, its content as the consumer writes it.
func saying(chat, content string) string {
	return fmt.Sprintf(`{"type":"message","record":{"id":"r1","organization_address":%q,"conversation_address":%q,"content":%s}}`,
		testAddress, chat, content)
}

func text(words string) string {
	raw, _ := json.Marshal(words)
	return `{"type":"text","text":` + string(raw) + `}`
}

type dispatched struct {
	Status  string         `json:"status"`
	ID      string         `json:"external_id"`
	Chat    string         `json:"conversation_address"`
	Name    string         `json:"name"`
	Answer  *pressAnswer   `json:"answer"`
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Sent    *bool          `json:"sent"`
	LeftOut []string       `json:"left_out"`
	Extra   map[string]any `json:"-"`
	code    int
	header  http.Header
	raw     string
}

// dispatch posts a dispatch, keyed when key is something.
func (b *bridge) dispatch(session *Session, key, body string) dispatched {
	b.t.Helper()
	var headers []string
	if key != "" {
		headers = []string{"Idempotency-Key", key}
	}
	var said dispatchRequest
	_ = json.Unmarshal([]byte(body), &said)
	heard.keeps(said.Record.Content.Text)
	resp, data := b.request("POST", "/sessions/"+session.key().String()+"/dispatch", body, headers...)
	answer := dispatched{code: resp.StatusCode, header: resp.Header, raw: string(data)}
	decode(b.t, data, &answer)
	if unconfirmed := resp.StatusCode == http.StatusGatewayTimeout; unconfirmed && answer.Sent != nil {
		b.t.Errorf("what may have been sent says %s", data)
	} else if resp.StatusCode >= 400 && !unconfirmed && (answer.Sent == nil || *answer.Sent) {
		b.t.Errorf("a refusal does not say nothing was sent: %s", data)
	}
	return answer
}

// takes makes the fake take every message, numbering them from first, as Telegram
// answers a send: a bare id in a direct chat, the message itself anywhere else.
func (f *fakeTelegram) takes(b *bridge, first int) {
	next := first
	made := func(to tg.InputPeerClass, words string, media tg.MessageMediaClass, randomID int64) (bin.Encoder, error) {
		id := next
		next++
		var at tg.PeerClass
		switch to := to.(type) {
		case *tg.InputPeerUser:
			at = &tg.PeerUser{UserID: to.UserID}
		case *tg.InputPeerSelf:
			at = &tg.PeerUser{UserID: testUser}
		case *tg.InputPeerChat:
			at = &tg.PeerChat{ChatID: to.ChatID}
		case *tg.InputPeerChannel:
			at = &tg.PeerChannel{ChannelID: to.ChannelID}
		}
		if _, direct := at.(*tg.PeerUser); direct && media == nil {
			return &tg.UpdateShortSentMessage{Out: true, ID: id, Pts: 11, PtsCount: 1, Date: b.date()}, nil
		}
		msg := b.wrote(id, at, testUser, words)
		msg.Media = media
		var said tg.UpdateClass = &tg.UpdateNewMessage{Message: msg, Pts: 11, PtsCount: 1}
		if _, channel := at.(*tg.PeerChannel); channel {
			said = &tg.UpdateNewChannelMessage{Message: msg, Pts: 11, PtsCount: 1}
		}
		users, chats := everybody()
		return &tg.Updates{
			Updates: []tg.UpdateClass{&tg.UpdateMessageID{ID: id, RandomID: randomID}, said}, Users: users, Chats: chats, Date: b.date(),
		}, nil
	}
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return made(req.Peer, req.Message, nil, req.RandomID)
	})
	when(f, func(req *tg.MessagesSendMediaRequest) (bin.Encoder, error) {
		return made(req.Peer, req.Message, &tg.MessageMediaEmpty{}, req.RandomID)
	})
	when(f, func(req *tg.MessagesForwardMessagesRequest) (bin.Encoder, error) {
		return made(req.ToPeer, "", nil, req.RandomID[0])
	})
}

// A keyed dispatch is sent once: the same again is the same answer, another body
// under its key is refused, and one with no key is a send of its own each time.
// Telegram is given the key's own random id. Catches a message said twice because
// its consumer lost the answer.
func TestAKeyedDispatchIsSentOnce(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	first := b.dispatch(session, "k1", saying(beaChat, text("See you at 5")))
	if first.code != 200 || first.ID != "tgd.5491155550100.5001.70" || first.Status != "sent" || first.Chat != "" {
		t.Fatalf("the send answered %d %s", first.code, first.raw)
	}
	if req := last[*tg.MessagesSendMessageRequest](f); req.Message != "See you at 5" || req.RandomID != keyedRandomID(testKey.String(), "k1", b.now()) {
		t.Errorf("Telegram was asked %+v", req)
	}
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	f.takes(b, 80)
	again := b.dispatch(session, "k1", saying(beaChat, text("See you at 5")))
	if again.code != 200 || again.raw != first.raw || again.header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("sent again, it answered %d %s", again.code, again.raw)
	}
	other := b.dispatch(session, "k1", saying(beaChat, text("See you at 6")))
	if other.code != 422 || other.Code != "key_reused" {
		t.Errorf("the key with another body answered %d %s", other.code, other.raw)
	}
	if plain := b.dispatch(session, "k1", saying(beaChat, `{"type":"text","text":"See you at 5","entities":[]}`)); plain.Code != "key_reused" {
		t.Errorf("a plain text under a markdown one's key answered %d %s", plain.code, plain.raw)
	}
	if n := f.count("messages.sendMessage"); n != 0 {
		t.Fatalf("%d more went out", n)
	}
	b.dispatch(session, "", saying(beaChat, text("hi")))
	one := last[*tg.MessagesSendMessageRequest](f).RandomID
	b.dispatch(session, "", saying(beaChat, text("hi")))
	if two := last[*tg.MessagesSendMessageRequest](f).RandomID; f.count("messages.sendMessage") != 2 || one == two || one == 0 {
		t.Errorf("two sends of no key went out under %d and %d", one, two)
	}
	b.pass(IDEMPOTENCY_KEEP + time.Minute)
	if late := b.dispatch(session, "k1", saying(beaChat, text("another day"))); late.code != 200 {
		t.Errorf("a key past its keep answered %d %s", late.code, late.raw)
	}
	if long := b.dispatch(session, strings.Repeat("k", 129), saying(beaChat, text("hi"))); long.code != 400 {
		t.Errorf("a key too long answered %d", long.code)
	}
}

// A process that ends between a send and its answer leaves the key being sent: the
// same dispatch again carries the same random id, Telegram refuses it, and the
// answer names the message that went out the first time, not one like it from
// before, nor another said since. Catches a send lost to its consumer, or doubled.
func TestASendCutShortIsFoundAgain(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	body := saying(beaChat, text("**See you** at 5"))
	var req dispatchRequest
	decode(t, []byte(body), &req)
	hash, err := bodyHash(req)
	if err != nil {
		t.Fatal(err)
	}
	var dead dispatchKeys // the process that ended
	if claimed, err := dead.claim(b.ctx, b.store.DB, testKey.String(), "k1", hash, b.now()); err != nil || !claimed.send {
		t.Fatalf("%+v %v", claimed, err)
	}
	sentAt := b.date()
	b.pass(10 * time.Minute)
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return nil, tgerr.New(500, "RANDOM_ID_DUPLICATE")
	})
	users, chats := everybody()
	history := []tg.MessageClass{ // newest first
		b.wrote(74, withBea(), bea.ID, "See you at 5"), b.wrote(73, withBea(), testUser, "and bring the keys"),
		b.wrote(72, withBea(), testUser, "See you at 5"), b.wrote(60, withBea(), testUser, "See you at 5"),
	}
	for i, at := range []int{sentAt + 30, sentAt + 20, sentAt + 1, sentAt - 3600} {
		history[i].(*tg.Message).Date = at
	}
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		if req.OffsetID != 0 {
			return &tg.MessagesMessages{}, nil
		}
		return &tg.MessagesMessagesSlice{Count: 4, Messages: history, Users: users, Chats: chats}, nil
	})
	found := b.dispatch(session, "k1", body)
	if found.code != 200 || found.ID != "tgd.5491155550100.5001.72" {
		t.Errorf("sent again, it answered %d %s", found.code, found.raw)
	}
	if again := b.dispatch(session, "k1", body); again.raw != found.raw || f.count("messages.sendMessage") != 1 {
		t.Errorf("its answer is not kept: %s", again.raw)
	}
}

// A key being sent is refused to a second caller until it is answered. Catches two
// workers of one consumer sending the same message at once.
func TestAKeyBeingSentWaits(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	started, let := make(chan struct{}), make(chan struct{})
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		close(started)
		<-let
		return &tg.UpdateShortSentMessage{ID: 70}, nil
	})
	done := make(chan dispatched)
	go func() { done <- b.dispatch(session, "k1", saying(beaChat, text("hi"))) }()
	<-started
	if second := b.dispatch(session, "k1", saying(beaChat, text("hi"))); second.code != 409 || second.Code != "in_flight" ||
		second.header.Get("Retry-After") != "1" {
		t.Errorf("the second call answered %d %s", second.code, second.raw)
	}
	close(let)
	if first := <-done; first.code != 200 {
		t.Errorf("the first answered %d %s", first.code, first.raw)
	}
}

// A flood answers 429 and says how long; the same key then sends. What Telegram
// refuses for good is refused for good, and kept. A session with no link sends
// nothing, and one whose account is frozen says so. Catches a key that keeps
// answering a flood long over.
func TestWhatIsNotSentAndWhatIsSentAgain(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.limits.now = b.now
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_40") })
	flooded := b.dispatch(session, "k1", saying(beaChat, text("hi")))
	if flooded.code != 429 || flooded.Code != "rate_limited" || flooded.header.Get("Retry-After") != "40" {
		t.Errorf("a flood answered %d %s", flooded.code, flooded.raw)
	}
	if held := b.dispatch(session, "k2", saying(teamChat, text("hi"))); held.code != 429 || f.count("messages.sendMessage") != 1 {
		t.Errorf("the next send answered %d, and Telegram was asked %d times", held.code, f.count("messages.sendMessage"))
	}
	b.pass(time.Minute)
	f.takes(b, 70)
	if sent := b.dispatch(session, "k1", saying(beaChat, text("hi"))); sent.code != 200 {
		t.Errorf("after the flood it answered %d %s", sent.code, sent.raw)
	}

	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) { return nil, tgerr.New(400, "PEER_FLOOD") })
	refused := b.dispatch(session, "k3", saying(beaChat, text("hi")))
	if refused.code != 422 || refused.Code != "refused" || !strings.Contains(refused.Message, "PEER_FLOOD") {
		t.Errorf("a refusal answered %d %s", refused.code, refused.raw)
	}
	f.takes(b, 80)
	if again := b.dispatch(session, "k3", saying(beaChat, text("hi"))); again.code != 422 || again.header.Get("Idempotent-Replayed") != "true" {
		t.Errorf("the refusal again answered %d %s", again.code, again.raw)
	}

	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return nil, tgerr.New(420, "FROZEN_METHOD_INVALID")
	})
	if frozen := b.dispatch(session, "k4", saying(beaChat, text("hi"))); frozen.code != 501 || frozen.Code != "unsupported" {
		t.Errorf("a frozen account answered %d %s", frozen.code, frozen.raw)
	}
	session.link.mu.Lock()
	session.link.up = false
	session.link.mu.Unlock()
	if down := b.dispatch(session, "k5", saying(beaChat, text("hi"))); down.code != 503 || down.Code != "not_connected" {
		t.Errorf("with no link it answered %d %s", down.code, down.raw)
	}
}

// Nothing is forwarded out of a chat the rule ignores, the account's own among them, and
// Telegram is asked nothing; the same dispatch goes once it is ignored no more, and one out
// of a chat that is only not watched goes. Catches an ignored chat's words carried into
// another.
func TestNothingIsForwardedOutOfAnIgnoredChat(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	forward := func(from string) string {
		return saying(teamChat, fmt.Sprintf(`{"type":"text","text":"as it was","forwarded":true,"re_message_id":%q}`, external(from, 33)))
	}
	own := session.ownChat()
	f.calls = nil
	b.rule(session, `{"revision":"r1","mode":"none","watch":["-4001"],"ignore":["5001","5491155550100"]}`)
	for _, from := range []string{beaChat, own} {
		refused := b.dispatch(session, "k-"+from, forward(from))
		if refused.code != 409 || refused.Code != "outside_filter" || refused.Sent == nil || *refused.Sent || len(f.calls) != 0 {
			t.Errorf("a forward out of %s, which is ignored, answered %d %s, by %d calls", from, refused.code, refused.raw, len(f.calls))
		}
	}
	b.rule(session, `{"revision":"r2","mode":"none","watch":["-4001"]}`)
	for _, from := range []string{beaChat, own} {
		if sent := b.dispatch(session, "k-"+from, forward(from)); sent.code != 200 || !slices.Equal(sent.LeftOut, []string{"text"}) {
			t.Errorf("a forward out of %s, which is only not watched, answered %d %s", from, sent.code, sent.raw)
		}
	}
	if n := f.count("messages.forwardMessages"); n != 2 {
		t.Errorf("Telegram forwarded %d messages", n)
	}
}

// Nothing goes into a chat the rule refuses, however it is written. A chat is
// watched as Telegram files it or as the consumer writes it, but a handle on watch
// opens no chat on ignore. The address book is no chat. Catches a consumer writing
// where it cannot read the answer.
func TestNothingIsSentOutsideTheRule(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	users, _ := everybody()
	when(f, func(req *tg.ContactsResolveUsernameRequest) (bin.Encoder, error) {
		if req.Username != "bea" {
			return nil, tgerr.New(400, "USERNAME_NOT_OCCUPIED")
		}
		return &tg.ContactsResolvedPeer{Peer: withBea(), Users: users}, nil
	})
	b.rule(session, `{"revision":"r1","mode":"none","watch":["-4001"]}`)
	outside := b.dispatch(session, "k1", saying("@bea", text("hi")))
	if outside.code != 409 || outside.Code != "outside_filter" || f.count("messages.sendMessage") != 0 {
		t.Fatalf("outside the rule it answered %d %s", outside.code, outside.raw)
	}
	if typing := b.dispatch(session, "", `{"type":"status","record":{"conversation_address":"5001","status":{"typing":"2026-12-17T10:00:00Z"}}}`); typing.code != 409 {
		t.Errorf("a typing outside the rule answered %d", typing.code)
	}
	b.rule(session, `{"revision":"r1","mode":"none","watch":["@bea"]}`)
	watched := b.dispatch(session, "k1", saying("@bea", text("hi")))
	if watched.code != 200 || watched.Chat != beaChat || watched.ID != "tgd.5491155550100.5001.70" {
		t.Errorf("watched as written it answered %d %s", watched.code, watched.raw)
	}
	b.rule(session, `{"revision":"r1","mode":"none","watch":["@bea"],"ignore":["5001"]}`)
	if ignored := b.dispatch(session, "k2", saying("@bea", text("hi"))); ignored.code != 409 {
		t.Errorf("an ignored chat answered %d %s", ignored.code, ignored.raw)
	}
	if nobody := b.dispatch(session, "k3", saying("@nobody", text("hi"))); nobody.code != 422 || nobody.Code != "refused" {
		t.Errorf("a handle nobody has answered %d %s", nobody.code, nobody.raw)
	}
	if stranger := b.dispatch(session, "k4", saying("999", text("hi"))); stranger.code != 404 && stranger.code != 409 {
		t.Errorf("somebody never met answered %d %s", stranger.code, stranger.raw)
	}
	when(f, func(*tg.ContactsAddContactRequest) (bin.Encoder, error) { return &tg.Updates{}, nil })
	if saved := b.dispatch(session, "", `{"type":"contact","record":{"conversation_address":"5001"},"contact":{}}`); saved.code != 200 {
		t.Errorf("a contact save answered %d %s", saved.code, saved.raw)
	}
}

// A dispatch that can never be sent is 422, and says why. Catches one a consumer
// tries for ever.
func TestADispatchThatMeansNothingIsInvalid(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	for name, body := range map[string]string{
		"no chat":          `{"type":"message","record":{"content":{"type":"text","text":"hi"}}}`,
		"another number":   `{"type":"message","record":{"organization_address":"111","conversation_address":"5001","content":{"type":"text","text":"hi"}}}`,
		"another type":     `{"type":"call","record":{"conversation_address":"5001"}}`,
		"no such chat":     saying("Bea", text("hi")),
		"an empty text":    saying(beaChat, text(" ")),
		"an unknown kind":  saying(beaChat, `{"type":"data","kind":"poll","data":{}}`),
		"a file with none": saying(beaChat, `{"type":"file","kind":"image"}`),
		"an edit of none":  saying(beaChat, `{"type":"data","kind":"edit","text":"hi"}`),
		"a revoke elsewhere": saying(beaChat,
			`{"type":"data","kind":"revoke","re_message_id":"tgd.5491155550100.-4001.5"}`),
		"two cards":          saying(beaChat, `{"type":"data","kind":"contacts","data":[{"name":{}},{"name":{}}]}`),
		"a contact of none":  `{"type":"contact","record":{"conversation_address":"5001"}}`,
		"a group as contact": `{"type":"contact","record":{"conversation_address":"-4001"},"contact":{"name":"x"}}`,
	} {
		if answer := b.dispatch(session, "", body); answer.code != 422 || answer.Code != "invalid" {
			t.Errorf("%s: %d %s", name, answer.code, answer.raw)
		}
	}
	if garbled := b.dispatch(session, "", `{"type":`); garbled.code != 400 {
		t.Errorf("a body that is no JSON: %d", garbled.code)
	}
	if n := f.count("messages.sendMessage"); n != 0 {
		t.Errorf("%d went out", n)
	}
}
