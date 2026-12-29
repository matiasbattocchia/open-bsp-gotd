package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// A text goes out with its styles beside it: its markdown's, or the entities it
// brings and nothing read into it. It names people by address or by token, answers
// a message and the part quoted, and one that answers a message long gone goes out
// all the same. Catches marks shown as they are written, and a mention of nobody.
func TestATextGoesOutAsItIsWritten(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	var leftOut []string // of the last one sent
	sent := func(content string) *tg.MessagesSendMessageRequest {
		t.Helper()
		answer := b.dispatch(session, "", saying(teamChat, content))
		if answer.code != 200 {
			t.Fatalf("%s answered %d %s", content, answer.code, answer.raw)
		}
		leftOut = answer.LeftOut
		return last[*tg.MessagesSendMessageRequest](f)
	}
	if req := sent(text("**See** you")); req.Message != "See you" || jsonOf(t, req.Entities) != `[{"Offset":0,"Length":3}]` {
		t.Errorf("markdown went out as %q %s", req.Message, jsonOf(t, req.Entities))
	}
	if req := sent(`{"type":"text","text":"**See** you","entities":[]}`); req.Message != "**See** you" || req.Entities != nil {
		t.Errorf("a plain text went out as %q %s", req.Message, jsonOf(t, req.Entities))
	}
	req := sent(`{"type":"text","text":"Bea, @Carl and me","entities":[
		{"type":"mention","offset":0,"length":3,"address":"5001"},{"type":"spoiler","offset":5,"length":5},{"type":"url","offset":0,"length":1},
		{"type":"mention","offset":15,"length":2,"address":"777000111"}],"mentions":[{"name":"Carl","address":"5002"},{"name":"me","address":"99"}]}`)
	var named []string
	for _, class := range req.Entities {
		if one, ok := class.(*tg.InputMessageEntityMentionName); ok {
			named = append(named, fmt.Sprintf("%d+%d %s", one.Offset, one.Length, one.UserID.TypeName()))
		} else {
			named = append(named, class.TypeName())
		}
	}
	if got := strings.Join(named, ", "); got != "0+3 inputUser, messageEntitySpoiler, 5+5 inputUser, 15+2 inputUserSelf" &&
		got != "0+3 inputUser, 5+5 inputUser, messageEntitySpoiler, 15+2 inputUserSelf" {
		t.Errorf("mentions went out as %s", got)
	}

	req = sent(`{"type":"text","text":"yes","re_message_id":"tgd.777000111.-4001.9","quote":{"text":"half","offset":4,"entities":[{"type":"bold","offset":0,"length":4}]}}`)
	reply, _ := req.ReplyTo.(*tg.InputReplyToMessage)
	if reply == nil || reply.ReplyToMsgID != 9 || reply.QuoteText != "half" || reply.QuoteOffset != 4 || len(reply.QuoteEntities) != 1 || reply.ReplyToPeerID != nil {
		t.Errorf("a quoting reply went out as %+v", reply)
	}
	req = sent(`{"type":"text","text":"yes","re_message_id":"tgd.777000111.-1000000007001.9"}`)
	if reply, _ = req.ReplyTo.(*tg.InputReplyToMessage); reply == nil || reply.ReplyToPeerID == nil {
		t.Errorf("a reply to another chat's message went out as %+v", reply)
	}
	if req = sent(`{"type":"text","text":"yes","re_message_id":"3EB0F00"}`); req.ReplyTo != nil || !slices.Equal(leftOut, []string{"re_message_id"}) {
		t.Errorf("a reply to no message of Telegram's went out as %+v", req.ReplyTo)
	}
	take := f.answers["messages.sendMessage"]
	f.answers["messages.sendMessage"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if req.(*tg.MessagesSendMessageRequest).ReplyTo != nil {
			return nil, tgerr.New(400, "REPLY_MESSAGE_ID_INVALID")
		}
		return take(req, key)
	}
	if req = sent(`{"type":"text","text":"yes","re_message_id":"tgd.777000111.-4001.9"}`); req.ReplyTo != nil || !slices.Equal(leftOut, []string{"re_message_id"}) {
		t.Errorf("a reply to a message gone went out as %+v", req.ReplyTo)
	}
}

// buttons is a bot's message in its own chat, offering choices.
func (b *bridge) buttons(id int, markup tg.ReplyMarkupClass) *tg.Message {
	msg := b.wrote(id, &tg.PeerUser{UserID: bot.ID}, 0, "Which one?")
	msg.SetReplyMarkup(markup)
	return msg
}

func inline(buttons ...tg.InlineButtonTypeClass) *tg.ReplyInlineMarkup {
	row := tg.KeyboardInlineButtonRow{}
	for i, kind := range buttons {
		row.Buttons = append(row.Buttons, tg.KeyboardInlineButton{Text: fmt.Sprint("Option ", i+1), Type: kind})
	}
	return &tg.ReplyInlineMarkup{Rows: []tg.KeyboardInlineButtonRow{row}}
}

// A reply that names one of a bot's options presses it: an inline button by a call
// that says what the bot answered, a keyboard's by its text. One that names none is
// refused, listing them. A message the bridge does not remember is read once, and
// a bot too slow to answer was pressed all the same. Catches a button "pressed" by
// a message the bot never reads.
func TestAReplyNamingAnOptionPressesIt(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	b.hears(session, message(b.buttons(5, inline(
		&tg.InlineButtonTypeCallback{Data: []byte("one")}, &tg.InlineButtonTypeCallback{Data: []byte{0xff, 1}},
		&tg.InlineButtonTypeURL{URL: "https://example.com"},
	))))
	when(f, func(req *tg.MessagesGetBotCallbackAnswerRequest) (bin.Encoder, error) {
		if string(req.Data) != "one" {
			return nil, tgerr.New(400, "BOT_RESPONSE_TIMEOUT")
		}
		return &tg.MessagesBotCallbackAnswer{Alert: true, Message: "Booked"}, nil
	})
	reply := func(id int, words string) string {
		return saying("5003", fmt.Sprintf(`{"type":"text","text":%q,"re_message_id":"tgd.777000111.5003.%d"}`, words, id))
	}
	pressed := b.dispatch(session, "k1", reply(5, " option 1"))
	if pressed.code != 200 || pressed.At != "" || pressed.Answer == nil || *pressed.Answer != (pressAnswer{Text: "Booked", Alert: true}) ||
		!strings.HasPrefix(pressed.ID, "tgd.777000111.5003.5/press/") {
		t.Errorf("a press answered %d %s", pressed.code, pressed.raw)
	}
	slow := b.dispatch(session, "", reply(5, "hex:ff01"))
	if slow.code != 200 || slow.Answer != nil || slow.ID == pressed.ID {
		t.Errorf("a slow bot's press answered %d %s", slow.code, slow.raw)
	}
	none := b.dispatch(session, "", reply(5, "Option 3"))
	if none.code != 422 || none.Code != "invalid" || !strings.Contains(none.Message, `"Option 1", "Option 2"`) {
		t.Errorf("no such option answered %d %s", none.code, none.raw)
	}
	if n := f.count("messages.sendMessage"); n != 0 {
		t.Fatalf("%d messages went out", n)
	}

	users, chats := everybody()
	keyboard := b.buttons(6, &tg.ReplyKeyboardMarkup{Rows: []tg.KeyboardButtonRow{
		{Buttons: []tg.KeyboardButton{{Text: "Tea *hot*", Type: &tg.ButtonTypeDefault{}}}},
	}})
	when(f, func(*tg.MessagesGetMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesMessages{Messages: []tg.MessageClass{keyboard}, Users: users, Chats: chats}, nil
	})
	if tea := b.dispatch(session, "", reply(6, "tea *hot*")); tea.code != 200 || tea.ID != "tgd.777000111.5003.70" {
		t.Errorf("a keyboard's press answered %d %s", tea.code, tea.raw)
	}
	if req := last[*tg.MessagesSendMessageRequest](f); req.Message != "Tea *hot*" || req.Entities != nil || req.ReplyTo == nil {
		t.Errorf("a keyboard's press went out as %+v", req)
	}
	// words that answer a person's message are words
	if answer := b.dispatch(session, "", saying(beaChat, `{"type":"text","text":"Option 1","re_message_id":"tgd.777000111.5001.4"}`)); answer.code != 200 {
		t.Errorf("an answer to a person %d %s", answer.code, answer.raw)
	}
	if n := f.count("messages.getMessages"); n != 1 {
		t.Errorf("%d messages were read", n)
	}
}

// ogg is an Ogg stream of Opus that lasts so many seconds.
func ogg(seconds int) []byte {
	page := func(granule int64, body []byte) []byte {
		raw := append([]byte("OggS\x00\x00"), make([]byte, 21)...)
		binary.LittleEndian.PutUint64(raw[6:], uint64(granule))
		raw[26] = 1
		return append(append(raw, byte(len(body))), body...)
	}
	head := append([]byte("OpusHead\x01\x01"), 0x38, 0x01, 0, 0, 0, 0, 0, 0, 0) // a pre-skip of 312
	return append(page(0, head), page(int64(312+48000*seconds), []byte{1, 2, 3})...)
}

// mp4 is the headers of an MP4 file of a shape.
func mp4(width, height, seconds int, turned bool) []byte {
	box := func(kind string, body []byte) []byte {
		return append(binary.BigEndian.AppendUint32(nil, uint32(len(body)+8)), append([]byte(kind), body...)...)
	}
	mvhd := make([]byte, 100)
	binary.BigEndian.PutUint32(mvhd[12:], 1000)
	binary.BigEndian.PutUint32(mvhd[16:], uint32(seconds*1000))
	tkhd := make([]byte, 84)
	matrix := tkhd[40:]
	if turned {
		binary.BigEndian.PutUint32(matrix[4:], 1<<16)
	} else {
		binary.BigEndian.PutUint32(matrix, 1<<16)
	}
	binary.BigEndian.PutUint32(tkhd[76:], uint32(width)<<16)
	binary.BigEndian.PutUint32(tkhd[80:], uint32(height)<<16)
	sound := make([]byte, 84)
	return append(box("ftyp", []byte("isom")), box("moov", slices.Concat(
		box("mvhd", mvhd), box("trak", box("tkhd", sound)), box("trak", box("tkhd", tkhd)),
	))...)
}

// A file is fetched from its consumer, uploaded, and sent as its kind says, with
// what Telegram's apps show it by; an image that is no photo goes as the file it
// is. Storage that answers no is no for good, one that fails is tried again, and a
// file nobody can reach or too large is refused before anything. Catches a voice
// note sent as a song, and an image lost for its size.
func TestAFileGoesOutAsItsKind(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	files := map[string][]byte{
		"/photo.jpg": []byte("jpeg"), "/voice.ogg": ogg(3), "/song.mp3": []byte("ID3 song"),
		"/video.mp4": mp4(640, 360, 12, false), "/tall.mp4": mp4(640, 360, 2, true), "/doc.pdf": []byte("%PDF-1.7"),
		"/large.jpg": bytes.Repeat([]byte("x"), PHOTO_MAX+1),
	}
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, ok := files[r.URL.Path]
		switch {
		case r.URL.Path == "/down":
			w.WriteHeader(http.StatusBadGateway)
		case !ok:
			w.WriteHeader(http.StatusNotFound)
		default:
			w.Write(data)
		}
	}))
	defer storage.Close()
	var uploaded atomic.Int64 // its parts go up together
	when(f, func(req *tg.UploadSaveFilePartRequest) (bin.Encoder, error) {
		uploaded.Add(int64(len(req.Bytes)))
		return &tg.BoolTrue{}, nil
	})
	when(f, func(req *tg.UploadSaveBigFilePartRequest) (bin.Encoder, error) {
		uploaded.Add(int64(len(req.Bytes)))
		return &tg.BoolTrue{}, nil
	})
	send := func(kind, mime, path, more string) dispatched {
		body := saying(teamChat, fmt.Sprintf(`{"type":"file","kind":%q,"text":"*look*","file":{"mime_type":%q,"uri":"x","size":1%s}}`, kind, mime, more))
		return b.dispatch(session, "", strings.TrimSuffix(body, "}")+fmt.Sprintf(`,"media_url":%q}`, storage.URL+path))
	}
	for _, c := range []struct{ kind, mime, path, more, want string }{
		{"image", "image/jpeg", "/photo.jpg", "", `inputMediaUploadedPhoto`},
		{"image", "image/jpeg", "/large.jpg", "", `inputMediaUploadedDocument image/jpeg force=true [{"FileName":"image.jpg"}]`},
		{"audio", "audio/ogg; codecs=opus", "/voice.ogg", "", `inputMediaUploadedDocument audio/ogg force=false [{"Voice":true,"Duration":3}]`},
		{"audio", "audio/mpeg", "/song.mp3", `,"name":"a song.mp3"`, `inputMediaUploadedDocument audio/mpeg force=false [{"FileName":"a song.mp3"},{"Voice":false,"Duration":0}]`},
		{"video", "video/mp4", "/video.mp4", "", `inputMediaUploadedDocument video/mp4 force=false [{"FileName":"video.mp4"},{"Round":false,"Duration":12,"W":640,"H":360}]`},
		{"video", "video/mp4", "/tall.mp4", `,"round":true`, `inputMediaUploadedDocument video/mp4 force=false [{"FileName":"video.mp4"},{"Round":true,"Duration":2,"W":360,"H":640}]`},
		{"video", "video/mp4", "/video.mp4", `,"animation":true`, `inputMediaUploadedDocument video/mp4 force=false [{"FileName":"video.mp4"},{"Round":false,"Duration":12,"W":640,"H":360},{}]`},
		{"sticker", "image/webp", "/photo.jpg", "", `inputMediaUploadedDocument image/webp force=false [{"FileName":"sticker.webp"},{"Sticker":true}]`},
		{"document", "application/pdf", "/doc.pdf", `,"name":"../plan.pdf"`, `inputMediaUploadedDocument application/pdf force=true [{"FileName":"plan.pdf"}]`},
	} {
		uploaded.Store(0)
		answer := send(c.kind, c.mime, c.path, c.more)
		if answer.code != 200 || !strings.HasPrefix(answer.ID, "tgd.777000111.-4001.7") {
			t.Errorf("%s %s answered %d %s", c.kind, c.path, answer.code, answer.raw)
			continue
		}
		req := last[*tg.MessagesSendMediaRequest](f)
		if got := mediaOf(t, req.Media); got != c.want || req.Message != "look" || int(uploaded.Load()) != len(files[c.path]) {
			t.Errorf("%s %s went out as\n%s under %q, %d bytes, not\n%s", c.kind, c.path, got, req.Message, uploaded.Load(), c.want)
		}
	}

	take := f.answers["messages.sendMedia"]
	f.answers["messages.sendMedia"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if _, photo := req.(*tg.MessagesSendMediaRequest).Media.(*tg.InputMediaUploadedPhoto); photo {
			return nil, tgerr.New(400, "PHOTO_INVALID_DIMENSIONS")
		}
		return take(req, key)
	}
	if answer := send("image", "image/jpeg", "/photo.jpg", ""); answer.code != 200 {
		t.Errorf("an image that is no photo answered %d %s", answer.code, answer.raw)
	}
	before := f.count("messages.sendMedia")
	if gone := send("image", "image/jpeg", "/gone.jpg", ""); gone.code != 422 || gone.Code != "invalid" {
		t.Errorf("a file storage lacks answered %d %s", gone.code, gone.raw)
	}
	if down := send("image", "image/jpeg", "/down", ""); down.code != 503 || down.Code != "unavailable" {
		t.Errorf("a storage that is down answered %d %s", down.code, down.raw)
	}
	part := f.answers["upload.saveFilePart"]
	for _, err := range []error{tgerr.New(500, "RPC_CALL_FAIL"), tgerr.New(400, "FILE_PARTS_INVALID")} {
		when(f, func(*tg.UploadSaveFilePartRequest) (bin.Encoder, error) { return nil, err })
		if lost := send("image", "image/jpeg", "/photo.jpg", ""); lost.code != 503 || lost.Code != "unavailable" {
			t.Errorf("a file Telegram does not take, %v, answered %d %s", err, lost.code, lost.raw)
		}
	}
	f.answers["upload.saveFilePart"] = part
	if large := send("document", "application/pdf", "/doc.pdf", `,"size":100000001`); large.code != 422 {
		t.Errorf("a file too large answered %d %s", large.code, large.raw)
	}
	relative := strings.TrimSuffix(saying(teamChat, `{"type":"file","kind":"image","file":{"mime_type":"image/jpeg"}}`), "}") + `,"media_url":"media/x"}`
	if answer := b.dispatch(session, "", relative); answer.code != 422 {
		t.Errorf("a relative media_url answered %d %s", answer.code, answer.raw)
	}
	if n := f.count("messages.sendMedia"); n != before {
		t.Errorf("%d of them went out", n-before)
	}
}

func mediaOf(t *testing.T, class tg.InputMediaClass) string {
	media, ok := class.(*tg.InputMediaUploadedDocument)
	if !ok {
		return class.TypeName()
	}
	var attributes []any
	for _, class := range media.Attributes {
		switch one := class.(type) {
		case *tg.DocumentAttributeVideo:
			attributes = append(attributes, struct {
				Round    bool
				Duration float64
				W, H     int
			}{one.RoundMessage, one.Duration, one.W, one.H})
		case *tg.DocumentAttributeAudio:
			attributes = append(attributes, struct {
				Voice    bool
				Duration int
			}{one.Voice, one.Duration})
		case *tg.DocumentAttributeSticker:
			attributes = append(attributes, struct{ Sticker bool }{true})
		default:
			attributes = append(attributes, one)
		}
	}
	return fmt.Sprintf("%s %s force=%v %s", media.TypeName(), media.MimeType, media.ForceFile, jsonOf(t, attributes))
}

// A place and a card go out as Telegram's own. Catches a venue losing its name, and
// a card whose number no address book reads.
func TestAPlaceAndACardGoOutAsTheirs(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	sent := func(content string) tg.InputMediaClass {
		if answer := b.dispatch(session, "", saying(beaChat, content)); answer.code != 200 || answer.ID == "" {
			t.Fatalf("%s answered %d %s", content, answer.code, answer.raw)
		}
		return last[*tg.MessagesSendMediaRequest](f).Media
	}
	if at, ok := sent(`{"type":"data","kind":"location","data":{"latitude":-34.6,"longitude":-58.4}}`).(*tg.InputMediaGeoPoint); !ok ||
		at.GeoPoint.(*tg.InputGeoPoint).Lat != -34.6 {
		t.Errorf("a place went out as %+v", at)
	}
	if at, ok := sent(`{"type":"data","kind":"location","data":{"latitude":-34.6,"longitude":-58.4,"name":"Office","address":"Main 1"}}`).(*tg.InputMediaVenue); !ok ||
		at.Title != "Office" || at.Address != "Main 1" {
		t.Errorf("a named place went out as %+v", at)
	}
	card, ok := sent(`{"type":"data","kind":"contacts","data":[{"name":{"formatted_name":"Ana; Pérez"},"phones":[{"phone":"+54 9 11 0000-0200"}]}]}`).(*tg.InputMediaContact)
	if !ok || card.PhoneNumber != "+54 9 11 0000-0200" || card.FirstName != "Ana; Pérez" || !strings.Contains(card.Vcard, `FN:Ana\; Pérez`) {
		t.Errorf("a card went out as %+v", card)
	}
}

// The account's reaction stands in the place of the one it had, and is taken back;
// the dispatch answers the id its line on the stream has. Catches a reaction nobody
// can match to its send.
func TestTheAccountReacts(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.hearsItself(session)
	users, chats := everybody()
	when(f, func(req *tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		by := map[int64][]string{bea.ID: {"👍"}}
		for _, class := range req.Reaction {
			by[testUser] = append(by[testUser], class.(*tg.ReactionEmoji).Emoticon)
		}
		return &tg.Updates{Updates: []tg.UpdateClass{b.reactedBy(inTeam(), req.MsgID, by)}, Users: users, Chats: chats}, nil
	})
	react := func(data string) dispatched {
		t.Helper()
		answer := b.dispatch(session, "", saying(teamChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.-4001.9","data":`+data+`}`))
		if answer.code != 200 {
			t.Fatalf("%s answered %d %s", data, answer.code, answer.raw)
		}
		return answer
	}
	own := func() (lines []WebhookMessage) {
		for _, line := range b.says(session).Messages {
			if line.SenderAddress == testAddress {
				lines = append(lines, line)
			}
		}
		return lines
	}
	added := react(`{"action":"added","unicode":"❤️"}`)
	if req := last[*tg.MessagesSendReactionRequest](f); req.Reaction[0].(*tg.ReactionEmoji).Emoticon != "❤" {
		t.Errorf("a heart went out as %q", req.Reaction[0].(*tg.ReactionEmoji).Emoticon)
	}
	if lines := own(); len(lines) != 1 || lines[0].ExternalID != added.ID {
		t.Errorf("%s, and the stream says %s", added.raw, jsonOf(t, lines))
	}
	b.pass(time.Minute)
	swapped := react(`{"action":"added","unicode":"🔥"}`)
	if lines := own(); len(lines) != 2 || !slices.ContainsFunc(lines, func(line WebhookMessage) bool { return line.ExternalID == swapped.ID }) {
		t.Errorf("%s, and the stream says %s", swapped.raw, jsonOf(t, lines))
	}
	b.pass(time.Minute)
	removed := react(`{"action":"removed","unicode":"🔥"}`)
	if req := last[*tg.MessagesSendReactionRequest](f); len(req.Reaction) != 0 {
		t.Errorf("taken back, %d stay", len(req.Reaction))
	}
	if lines := own(); len(lines) != 1 || lines[0].ExternalID != removed.ID || !strings.HasSuffix(removed.ID, "/removed") {
		t.Errorf("%s, and the stream says %s", removed.raw, jsonOf(t, lines))
	}
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "REACTION_INVALID")
	})
	if wrong := b.dispatch(session, "", saying(teamChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.-4001.9","data":{"action":"added","unicode":"x"}}`)); wrong.code != 422 || wrong.Code != "refused" {
		t.Errorf("no emoji of Telegram's answered %d %s", wrong.code, wrong.raw)
	}
}

// A dispatch answers when Telegram says it was done, which is what its line on the stream
// says, and no time where Telegram gives none. Telegram's clock here is not the bridge's.
// Catches the bridge's own time, or another message's, given as the platform's.
func TestADispatchIsDatedByTelegram(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	users, chats := everybody()
	at := b.date() - 40
	answers := func(updates ...tg.UpdateClass) (bin.Encoder, error) {
		return &tg.Updates{Updates: updates, Users: users, Chats: chats, Date: at + 9}, nil
	}
	about := func(kind, more string) string {
		return saying(teamChat, fmt.Sprintf(`{"type":"data","kind":%q,"re_message_id":"tgd.777000111.-4001.9"%s}`, kind, more))
	}
	dated := func(what, body string, want bool) {
		t.Helper()
		answer, says := b.dispatch(session, "", body), ""
		if want {
			says = stamp(unix(at))
		}
		if answer.code != 200 || answer.ID == "" || answer.At != says {
			t.Errorf("%s answered %d %s, not dated %q", what, answer.code, answer.raw, says)
		}
	}

	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return &tg.UpdateShortSentMessage{Out: true, ID: 70, Pts: 11, PtsCount: 1, Date: at}, nil
	})
	dated("a text to a person", saying(beaChat, text("hi")), true)
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		other, own := b.wrote(71, inTeam(), testUser, "before it"), b.wrote(72, inTeam(), testUser, req.Message)
		other.Date, own.Date = at-3, at
		return answers(&tg.UpdateMessageID{ID: 72, RandomID: req.RandomID}, message(other), message(own))
	})
	dated("a text to a group", saying(teamChat, text("hi")), true)
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return answers(&tg.UpdateMessageID{ID: 73, RandomID: req.RandomID})
	})
	dated("a text Telegram names and does not show", saying(teamChat, text("hi")), false)

	when(f, func(req *tg.MessagesEditMessageRequest) (bin.Encoder, error) {
		msg := b.wrote(req.ID, inTeam(), testUser, req.Message)
		msg.SetEditDate(at)
		return answers(&tg.UpdateEditMessage{Message: msg})
	})
	dated("an edit", about("edit", `,"text":"new"`), true)
	when(f, func(*tg.MessagesEditMessageRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "MESSAGE_NOT_MODIFIED")
	})
	dated("an edit that changes nothing", about("edit", `,"text":"new"`), false)

	b.says(session)
	b.hearsItself(session)
	var set tg.MessageReactions
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		return answers(&tg.UpdateMessageReactions{Peer: inTeam(), MsgID: 9, Reactions: set})
	})
	counted := func(emoji string) tg.MessageReactions {
		return tg.MessageReactions{Results: []tg.ReactionCount{{Reaction: &tg.ReactionEmoji{Emoticon: emoji}, Count: 1}}}
	}
	listed := func(emoji string) tg.MessageReactions {
		set := counted(emoji)
		set.SetRecentReactions([]tg.MessagePeerReaction{{PeerID: &tg.PeerUser{UserID: testUser}, Date: at, Reaction: &tg.ReactionEmoji{Emoticon: emoji}}})
		return set
	}
	lines := func() (said []string) {
		for _, line := range b.says(session).Messages {
			said = append(said, line.Timestamp)
		}
		return said
	}
	set = listed("👍")
	thumb := about("reaction", `,"data":{"action":"added","unicode":"👍"}`)
	dated("a reaction", thumb, true)
	if said := lines(); !slices.Equal(said, []string{stamp(unix(at))}) {
		t.Errorf("the reaction's line is dated %s", said)
	}
	dated("a reaction it has already", thumb, false)
	set = listed("❤") // which another of the account's devices put
	dated("a reaction taken back", about("reaction", `,"data":{"action":"removed","unicode":"👍"}`), false)
	set = counted("🔥")
	dated("a reaction only counted", about("reaction", `,"data":{"action":"added","unicode":"🔥"}`), false)
	lines()
	direct := func(emoji string) string {
		return saying(beaChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.5001.9","data":{"action":"added","unicode":"`+emoji+`"}}`)
	}
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		return answers(&tg.UpdateMessageReactions{Peer: withBea(), MsgID: 9, Reactions: setOf(had("🎉", 1, true))})
	})
	dated("one a direct chat's set does not date", direct("🎉"), false)
	if said := lines(); !slices.Equal(said, []string{stamp(b.now())}) {
		t.Errorf("its line is dated %s", said)
	}
	hidden, brought := true, setOf(had("🎉", 1, true), had("👍", 1, true))
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		msg := b.wrote(9, withBea(), bea.ID, "hi")
		msg.SetEditDate(at)
		msg.EditHide = hidden
		msg.SetReactions(brought)
		return answers(&tg.UpdateEditMessage{Message: msg})
	})
	dated("one the edit that brings it dates", direct("👍"), true)
	if said := lines(); !slices.Equal(said, []string{stamp(unix(at))}) {
		t.Errorf("its line is dated %s", said)
	}
	hidden, brought = false, setOf(had("🎉", 1, true), had("👍", 1, true), had("🔥", 1, true))
	dated("one brought by an edit of its author's date", direct("🔥"), false)
	if said := lines(); !slices.Equal(said, []string{stamp(b.now())}) {
		t.Errorf("its line is dated %s", said)
	}

	when(f, func(*tg.MessagesDeleteMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesAffectedMessages{Pts: 12, PtsCount: 1}, nil
	})
	dated("a revoke", about("revoke", ""), false)
}

// Words sent under what Telegram gives none are named as left out, as the message it
// made shows; under what keeps them, and where there were none, nothing is. Catches a
// text dropped with nobody told.
func TestWordsTelegramDropsAreLeftOut(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	take := f.answers["messages.sendMedia"]
	f.answers["messages.sendMedia"] = func(req bin.Object, key string) (bin.Encoder, error) {
		bare := *req.(*tg.MessagesSendMediaRequest)
		if _, venue := bare.Media.(*tg.InputMediaVenue); !venue {
			bare.Message = ""
		}
		return take(&bare, key)
	}
	for what, c := range map[string]struct {
		content string
		left    []string
	}{
		"a place, dropped": {`{"type":"data","kind":"location","text":"*here*","data":{"latitude":-34.6,"longitude":-58.4}}`, []string{"text"}},
		"a venue, kept":    {`{"type":"data","kind":"location","text":"*here*","data":{"latitude":-34.6,"longitude":-58.4,"name":"Office"}}`, nil},
		"a place alone":    {`{"type":"data","kind":"location","data":{"latitude":-34.6,"longitude":-58.4}}`, nil},
	} {
		if answer := b.dispatch(session, "", saying(teamChat, c.content)); answer.code != 200 || !slices.Equal(answer.LeftOut, c.left) {
			t.Errorf("%s answered %d %s", what, answer.code, answer.raw)
		}
	}
}

// An edit, a revoke and a forward act on the message named, and answer the id the
// action's line has. Catches an edit that reaches another chat's message.
func TestAMessageIsEditedRevokedAndForwarded(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	users, chats := everybody()
	when(f, func(req *tg.MessagesEditMessageRequest) (bin.Encoder, error) {
		msg := b.wrote(req.ID, inTeam(), testUser, req.Message)
		msg.Entities = req.Entities
		msg.SetEditDate(b.date())
		return &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateEditMessage{Message: msg}}, Users: users, Chats: chats}, nil
	})
	edited := b.dispatch(session, "", saying(teamChat, `{"type":"data","kind":"edit","text":"*now* this","re_message_id":"tgd.777000111.-4001.9"}`))
	if req := last[*tg.MessagesEditMessageRequest](f); edited.code != 200 || req.Message != "now this" || req.ID != 9 || len(req.Entities) != 1 {
		t.Fatalf("an edit answered %d %s, and went out as %+v", edited.code, edited.raw, req)
	}
	msg := b.wrote(9, inTeam(), testUser, "now this")
	msg.Entities = []tg.MessageEntityClass{&tg.MessageEntityItalic{Offset: 0, Length: 3}}
	msg.SetEditDate(b.date())
	b.hears(session, &tg.UpdateEditMessage{Message: msg})
	if said := b.says(session); len(said.Edits) != 1 || said.Edits[0].ExternalID != edited.ID {
		t.Errorf("the edit answered %s, and its line is %s", edited.ID, jsonOf(t, said.Edits))
	}

	when(f, func(*tg.MessagesDeleteMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesAffectedMessages{Pts: 12, PtsCount: 1}, nil
	})
	when(f, func(*tg.ChannelsDeleteMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesAffectedMessages{Pts: 12, PtsCount: 1}, nil
	})
	revoked := b.dispatch(session, "", saying(teamChat, `{"type":"data","kind":"revoke","re_message_id":"tgd.777000111.-4001.9"}`))
	if req := last[*tg.MessagesDeleteMessagesRequest](f); revoked.code != 200 || !req.Revoke || !slices.Equal(req.ID, []int{9}) || revoked.ID != "tgd.777000111.-4001.9/deleted" {
		t.Errorf("a revoke answered %d %s", revoked.code, revoked.raw)
	}
	b.dispatch(session, "", saying(forumChat, `{"type":"data","kind":"revoke","re_message_id":"tgd.777000111.-1000000007001.9"}`))
	if n := f.count("channels.deleteMessages"); n != 1 {
		t.Errorf("a channel's message is deleted %d times", n)
	}

	forward := b.dispatch(session, "", saying(teamChat, `{"type":"text","forwarded":true,"re_message_id":"tgd.777000111.5001.33"}`))
	req := last[*tg.MessagesForwardMessagesRequest](f)
	if forward.code != 200 || forward.LeftOut != nil || forward.ID != "tgd.777000111.-4001.70" || !slices.Equal(req.ID, []int{33}) || req.FromPeer.(*tg.InputPeerUser).UserID != bea.ID {
		t.Errorf("a forward answered %d %s, and went out as %+v", forward.code, forward.raw, req)
	}
	if copied := b.dispatch(session, "", saying(teamChat, `{"type":"text","text":"as it is","forwarded":true}`)); copied.code != 200 || f.count("messages.sendMessage") != 1 || !slices.Equal(copied.LeftOut, []string{"forwarded"}) {
		t.Errorf("a forward of no message answered %d %s", copied.code, copied.raw)
	}
}

// A forward that names a message is that message, whatever the body carries for a
// platform that marks what it is given, and the answer names what was put aside; one that
// names no message of this account's goes out as what it carries. Catches a body that
// forwards on one platform and is a bare copy on the other.
func TestOneBodyForwardsOnBothPlatforms(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	const named = `"forwarded":true,"re_message_id":"tgd.777000111.5001.33"}`
	for content, aside := range map[string][]string{
		`{"type":"text","text":"as it was",` + named:                                                                {"text"},
		`{"type":"file","kind":"image","text":"a caption","file":{"mime_type":"image/png","name":"a.png"},` + named: {"text", "file"},
		`{"type":"data","kind":"location","data":{"latitude":1,"longitude":2},` + named:                             {"data"},
	} {
		f.calls = nil
		sent := b.dispatch(session, "", saying(teamChat, content))
		if sent.code != 200 || f.count("messages.forwardMessages") != 1 || len(f.calls) != 1 || !slices.Equal(sent.LeftOut, aside) {
			t.Errorf("%s answered %d %s, by %d calls", content, sent.code, sent.raw, len(f.calls))
			continue
		}
		if req := last[*tg.MessagesForwardMessagesRequest](f); !slices.Equal(req.ID, []int{33}) || req.FromPeer.(*tg.InputPeerUser).UserID != bea.ID {
			t.Errorf("%s went out as %+v", content, req)
		}
	}
	f.calls = nil
	copied := b.dispatch(session, "", saying(teamChat, `{"type":"text","text":"as it was","forwarded":true,"re_message_id":"wmw.777000111.1.A"}`))
	if req := last[*tg.MessagesSendMessageRequest](f); copied.code != 200 || req.Message != "as it was" || req.ReplyTo != nil || len(f.calls) != 1 || !slices.Equal(copied.LeftOut, []string{"re_message_id", "forwarded"}) {
		t.Errorf("a forward of another platform's message answered %d %s, and went out as %+v", copied.code, copied.raw, req)
	}
}

// A chat is marked read, and shown typing, when the row says it happened within the
// minute; the address book takes a name and gives it up. Catches a read of hours
// ago sent as one of now, and a person saved with no name.
func TestReadsTypingAndTheAddressBook(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	when(f, func(*tg.MessagesReadHistoryRequest) (bin.Encoder, error) {
		return &tg.MessagesAffectedMessages{Pts: 11, PtsCount: 1}, nil
	})
	when(f, func(*tg.ChannelsReadHistoryRequest) (bin.Encoder, error) { return &tg.BoolTrue{}, nil })
	when(f, func(*tg.MessagesSetTypingRequest) (bin.Encoder, error) { return &tg.BoolTrue{}, nil })
	status := func(chat, id, what string, at time.Time) dispatched {
		return b.dispatch(session, "", fmt.Sprintf(
			`{"type":"status","record":{"external_id":%q,"conversation_address":%q,"status":{%q:%q}}}`, id, chat, what, stamp(at)))
	}
	if answer := status(beaChat, "tgd.777000111.5001.9", "read", b.now()); answer.code != 200 || last[*tg.MessagesReadHistoryRequest](f).MaxID != 9 {
		t.Errorf("a read answered %d %s", answer.code, answer.raw)
	}
	status(beaChat, "tgd.777000111.5001.9", "read", b.now().Add(-time.Hour))
	status(forumChat, "tgd.777000111.-1000000007001.9", "read", b.now())
	status(beaChat, "", "typing", b.now())
	for call, want := range map[string]int{"messages.readHistory": 1, "channels.readHistory": 1, "messages.setTyping": 1} {
		if n := f.count(call); n != want {
			t.Errorf("%s was called %d times", call, n)
		}
	}

	users, _ := everybody()
	when(f, func(*tg.ContactsAddContactRequest) (bin.Encoder, error) { return &tg.Updates{Users: users}, nil })
	when(f, func(*tg.ContactsDeleteContactsRequest) (bin.Encoder, error) { return &tg.Updates{Users: users}, nil })
	write := func(contact string) dispatched {
		return b.dispatch(session, "", `{"type":"contact","record":{"conversation_address":"5001"},"contact":`+contact+`}`)
	}
	if saved := write(`{"name":"Bea from the shop"}`); saved.code != 200 || saved.Name != "Bea from the shop" {
		t.Errorf("a save answered %d %s", saved.code, saved.raw)
	}
	if req := last[*tg.ContactsAddContactRequest](f); req.FirstName != "Bea" || req.LastName != "from the shop" || req.AddPhonePrivacyException {
		t.Errorf("it saved %+v", req)
	}
	if saved := write(`{}`); saved.Name != "Bea Ruiz" {
		t.Errorf("a save with no name answered %s", saved.raw)
	}
	if gone := write(`{"remove":true}`); gone.code != 200 || gone.Name != "" || f.count("contacts.deleteContacts") != 1 {
		t.Errorf("a removal answered %d %s", gone.code, gone.raw)
	}
}

// While a conversation is engaged the account shows online, said again before
// Telegram forgets it, and offline once it is over. Catches an account online for
// ever, whose phone rings no more.
func TestAnEngagedConversationShowsTheAccountOnline(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	said := make(chan bool, 8)
	when(f, func(req *tg.AccountUpdateStatusRequest) (bin.Encoder, error) {
		said <- !req.Offline
		return &tg.BoolTrue{}, nil
	})
	engaged := func(until time.Time) {
		b.dispatch(session, "", strings.TrimSuffix(saying(beaChat, text("hi")), "}")+fmt.Sprintf(`,"engaged_until":%q}`, stamp(until)))
	}
	engaged(b.now().Add(-time.Minute))
	select {
	case <-said:
		t.Fatal("a conversation over already shows the account online")
	case <-time.After(50 * time.Millisecond):
	}
	b.at.Store(time.Date(2026, 12, 17, 10, 0, 0, 900e6, time.UTC).UnixMilli())
	engaged(b.now().Add(time.Second)) // a tenth of one: a stamp holds whole seconds
	if online := <-said; !online {
		t.Error("an engaged conversation does not show the account online")
	}
	b.pass(2 * time.Second)
	if online := <-said; online {
		t.Error("the account stays online")
	}
}

// The account's own sends come back on the stream under the id the dispatch
// answered: a channel's in the answer itself, a direct chat's by asking what was
// missed, since its answer says no more than an id. Catches a send its consumer
// never sees, or sees as another message.
func TestASendComesBackUnderItsId(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.met(session)
	eventually(t, "the start's catch-up", func() bool { return f.count("updates.getDifference") >= 1 })
	b.says(session)
	users, chats := everybody()
	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		echo := b.wrote(70, withBea(), testUser, req.Message)
		when(f, func(req *tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
			if req.Pts >= 11 {
				return &tg.UpdatesDifferenceEmpty{Date: b.date(), Seq: 1}, nil
			}
			return &tg.UpdatesDifference{
				NewMessages: []tg.MessageClass{echo}, Users: users, Chats: chats,
				State: tg.UpdatesState{Pts: 11, Date: b.date(), Seq: 1},
			}, nil
		})
		return &tg.UpdateShortSentMessage{Out: true, ID: 70, Pts: 11, PtsCount: 1, Date: b.date()}, nil
	})
	comesBack := func(chat, id string) {
		t.Helper()
		answer := b.dispatch(session, "", saying(chat, text("hello")))
		if answer.code != 200 || answer.ID != id {
			t.Fatalf("the send to %s answered %d %s", chat, answer.code, answer.raw)
		}
		eventually(t, "it comes back", func() bool {
			for _, batch := range b.batches(session) {
				for _, line := range batch.Messages {
					if line.ExternalID == id && line.SenderAddress == testAddress && line.Content.Text == "hello" {
						return true
					}
				}
			}
			return false
		})
	}
	comesBack(beaChat, "tgd.777000111.5001.70")
	f.takes(b, 90)
	comesBack(forumChat, "tgd.777000111.-1000000007001.90")
}
