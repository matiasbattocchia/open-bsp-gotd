package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// A NUL in what somebody wrote, a text, the name on a forward, a button, is in nothing a
// consumer is given, pulled, posted or refused, and is all that is missing: what is marked
// in a text is still where it says, a text that spells a NUL's escape keeps it, and a button
// is pressed by the words given for it. Catches a consumer on Postgres that can keep no item
// after such a one.
func TestANULReachesNoConsumer(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	text := b.wrote(4, inTeam(), bea.ID, "a\x00\\u0000 b\x00ld")
	text.SetEntities([]tg.MessageEntityClass{&tg.MessageEntityItalic{Offset: 0, Length: 1}, &tg.MessageEntityBold{Offset: 9, Length: 4}})
	text.SetFwdFrom(tg.MessageFwdHeader{FromName: "Som\x00ebody", Date: text.Date})
	markup := inline(&tg.InlineButtonTypeCallback{Data: []byte{0, 1}})
	markup.Rows[0].Buttons[0].Text = "Pay\x00 now"
	b.hears(session, message(text), message(b.buttons(5, markup)))

	plain := func(what string, raw []byte) {
		t.Helper()
		var said any
		decode(t, raw, &said)
		if again, _ := json.Marshal(said); strings.Contains(strings.ReplaceAll(string(again), `\\`, ""), `\u0000`) {
			t.Errorf("%s holds a NUL: %s", what, raw)
		}
	}
	path := "/sessions/" + testKey.String()
	_, pulled := b.request("POST", path+"/pull", `{"wait":0}`)
	plain("a pull", pulled)
	for _, words := range []string{
		`"text":"a\\u0000 bld"`, `{"type":"italic","offset":0,"length":1}`, `{"type":"bold","offset":8,"length":3}`,
		`"name":"Somebody"`, `"title":"Pay now"`, `"id":"hex:0001"`,
	} {
		if !strings.Contains(string(pulled), words) {
			t.Errorf("no %s in %s", words, pulled)
		}
	}

	when(f, func(req *tg.MessagesGetBotCallbackAnswerRequest) (bin.Encoder, error) {
		return &tg.MessagesBotCallbackAnswer{Message: "Bo\x00oked " + fmt.Sprintf("%x", req.Data)}, nil
	})
	reply := func(words string) string {
		return saying("5003", fmt.Sprintf(`{"type":"text","text":%q,"re_message_id":%q}`, words, external("5003", 5)))
	}
	if pressed := b.dispatch(session, "k1", reply("pay now")); pressed.code != http.StatusOK || pressed.Answer == nil || pressed.Answer.Text != "Booked 0001" {
		t.Errorf("the press answers %d %s", pressed.code, pressed.raw)
	}
	if none := b.dispatch(session, "", reply("later")); none.code != http.StatusUnprocessableEntity || !strings.Contains(none.Message, `"Pay now"`) {
		t.Errorf("no such option answers %d %s", none.code, none.raw)
	}

	c := newConsumer(t, nil)
	b.pushTo(testKey.String(), postedTo(c.at.URL))
	b.owesNothing(session)
	for _, post := range c.seen() {
		plain("a post", post.body)
	}
	if posts := c.seen(); len(posts) == 0 || !strings.Contains(string(posts[0].body), `"text":"a\\u0000 bld"`) {
		t.Errorf("posted %q", posts)
	}
}
