package main

import (
	"slices"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// aReport is a document as a bot sends one: a picture, a point on a map, a page to open,
// a block the bridge does not read, and buttons inside it and under it.
func (b *bridge) aReport(id int, picture string, blocks ...tg.PageBlockClass) *tg.Message {
	plain := func(text string) tg.RichTextClass { return &tg.TextPlain{Text: text} }
	none := tg.PageCaption{Text: &tg.TextEmpty{}, Credit: &tg.TextEmpty{}}
	msg := b.wrote(id, inTeam(), bot.ID, "")
	rich := tg.RichMessage{
		Blocks: append([]tg.PageBlockClass{
			&tg.PageBlockHeading2{Text: plain("Día")},
			&tg.PageBlockPhoto{PhotoID: 41, Caption: tg.PageCaption{Text: plain("The plan"), Credit: &tg.TextEmpty{}}},
			&tg.PageBlockMap{Geo: &tg.GeoPoint{Lat: -34.5, Long: -58.25}, Caption: none},
			&tg.PageBlockButtonRow{Buttons: []tg.PageButton{
				{Text: plain("Approve"), Type: &tg.InlineButtonTypeCallback{Data: []byte("ok")}},
				{Text: plain("Open"), Type: &tg.InlineButtonTypeURL{URL: "https://site.example"}},
			}},
			&tg.PageBlockUnsupported{},
			&tg.PageBlockDocument{DocumentID: 31, Caption: none},
		}, blocks...),
		Photos:    []tg.PhotoClass{&tg.Photo{ID: 41, AccessHash: 4, FileReference: []byte(picture), Sizes: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "x", Size: 4}}}},
		Documents: []tg.DocumentClass{b.withFile(id, inTeam(), 4, picture).Media.(*tg.MessageMediaDocument).Document},
	}
	msg.SetRichMessage(rich)
	msg.SetReplyMarkup(&tg.ReplyInlineMarkup{Rows: []tg.KeyboardInlineButtonRow{{Buttons: []tg.KeyboardInlineButton{
		{Text: "Later", Type: &tg.InlineButtonTypeCallback{Data: []byte("later")}},
	}}}})
	return msg
}

// A bot's document is read whole: its text, its first picture as the message's file, its
// buttons as options a reply presses, and beside them its blocks in their order, each
// over its own words, every medium in it fetchable and what the bridge does not read
// named. Catches a report whose picture and button nobody is told of.
func TestADocumentIsWhole(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.hears(session, message(b.aReport(5, "new")))
	var said MessageContent // what the stream still holds, its media with it
	for _, batch := range b.batches(session) {
		for _, line := range batch.Messages {
			said = line.Content
		}
	}
	uris := []string{said.File.URI}
	said.Rich.files(func(file *FilePayload) { uris = append(uris, file.URI) })
	if len(uris) != 3 || uris[0] != uris[1] || uris[1] == uris[2] || uris[2] == "" {
		t.Errorf("its files are %q", uris)
	}
	if got, want := jsonOf(t, said.withoutURIs()), `{"version":"1","type":"file","kind":"image",`+
		`"text":"Día\nThe plan\n-34.5, -58.25\nApprove Open\n[unsupported]","file":{"mime_type":"image/jpeg","size":4},`+
		`"entities":[{"type":"bold","offset":0,"length":3},{"type":"link","offset":35,"length":4,"url":"https://site.example"}],`+
		`"interactive":{"form":"inline_keyboard","options":[{"id":"ok","title":"Approve","row":0},{"id":"later","title":"Later","row":1}],"links":[{"title":"Open","url":"https://site.example","row":0}]},`+
		`"rich":{"blocks":[{"type":"heading2","offset":0,"length":3},`+
		`{"type":"photo","offset":4,"length":8,"kind":"image","file":{"mime_type":"image/jpeg","size":4}},`+
		`{"type":"map","offset":13,"length":13,"location":{"latitude":-34.5,"longitude":-58.25}},`+
		`{"type":"buttonRow","offset":27,"length":12},`+
		`{"type":"unsupported","offset":40,"length":13,"unread":true},`+
		`{"type":"document","offset":53,"length":0,"kind":"document","file":{"mime_type":"application/pdf","name":"plan.pdf","size":4}}]}}`; got != want {
		t.Errorf("it reads\n%s\nnot\n%s", got, want)
	}

	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		if at, ok := req.Location.(*tg.InputPhotoFileLocation); ok && string(at.FileReference) == "newer" {
			return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: []byte("jpeg")}, nil
		}
		return nil, tgerr.New(400, "FILE_REFERENCE_EXPIRED")
	})
	users, chats := everybody()
	when(f, func(*tg.MessagesGetMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesMessages{Messages: []tg.MessageClass{b.aReport(5, "newer")}, Users: users, Chats: chats}, nil
	})
	if resp, bytes := b.request("GET", "/sessions/"+session.key().String()+"/"+uris[0], ""); resp.StatusCode != 200 || string(bytes) != "jpeg" {
		t.Errorf("its picture answers %d %s", resp.StatusCode, bytes)
	}
	when(f, func(*tg.MessagesGetBotCallbackAnswerRequest) (bin.Encoder, error) {
		return &tg.MessagesBotCallbackAnswer{}, nil
	})
	pressed := b.dispatch(session, "", saying(teamChat, `{"version":"1","type":"text","kind":"text","text":"Approve","re_message_id":"`+external(teamChat, 5)+`"}`))
	if req := last[*tg.MessagesGetBotCallbackAnswerRequest](f); pressed.code != 200 || string(req.Data) != "ok" {
		t.Errorf("its button presses %q: %s", req.Data, pressed.raw)
	}

	// what Telegram edits by itself says nothing of a document that is the same, and one
	// whose words changed is told whole
	b.says(session)
	hidden := func(msg *tg.Message) tg.UpdateClass {
		msg.SetEditDate(b.date())
		msg.EditHide = true
		return &tg.UpdateEditMessage{Message: msg}
	}
	b.hears(session, hidden(b.aReport(5, "newer")))
	b.hears(session, hidden(b.aReport(5, "newer", &tg.PageBlockParagraph{Text: &tg.TextPlain{Text: "More"}})))
	var edits []WebhookEdit
	for _, batch := range b.batches(session) {
		edits = append(edits, batch.Edits...)
	}
	if len(edits) != 1 || edits[0].File != nil || edits[0].Rich == nil || !strings.HasSuffix(edits[0].Text, "\nMore") {
		t.Fatalf("its edits are %s", jsonOf(t, edits))
	}
	edits[0].Rich.files(func(file *FilePayload) {
		if medium, err := b.stream.Medium(b.ctx, session.key().String(), strings.TrimPrefix(file.URI, keptPrefix)); err != nil || medium == nil {
			t.Errorf("an edit's file %q opens nothing: %v", file.URI, err)
		}
	})
}

// A mark that only a document's text can have is an entity by its own name. Catches a 10²
// that reads 102.
func TestAMarkOnlyDocumentsHaveIsNamed(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.met(session)
	plain := func(text string) tg.RichTextClass { return &tg.TextPlain{Text: text} }
	msg := b.wrote(5, inTeam(), bot.ID, "")
	msg.SetRichMessage(tg.RichMessage{Blocks: []tg.PageBlockClass{&tg.PageBlockParagraph{Text: &tg.TextConcat{Texts: []tg.RichTextClass{
		plain("10"), &tg.TextSuperscript{Text: plain("2")}, plain(" H"), &tg.TextSubscript{Text: plain("2")}, plain("O "), &tg.TextMarked{Text: plain("now")},
	}}}}})
	b.hears(session, message(msg))
	said := b.says(session).Messages
	if len(said) != 1 || said[0].Content.Text != "102 H2O now" || jsonOf(t, said[0].Content.Entities) !=
		`[{"type":"superscript","offset":2,"length":1},{"type":"subscript","offset":5,"length":1},{"type":"marked","offset":8,"length":3}]` {
		t.Errorf("it reads %s", jsonOf(t, said))
	}
}

// A document Telegram sends in part is read whole before it is told, and one it does not
// hand over says it is cut. Catches a report that ends in the middle with no sign of it.
func TestADocumentSentInPartIsReadWhole(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	inPart := func(id int) *tg.Message {
		msg := b.aReport(id, "new")
		msg.RichMessage.Part, msg.RichMessage.Blocks = true, msg.RichMessage.Blocks[:1]
		return msg
	}
	users, chats := everybody()
	when(f, func(req *tg.MessagesGetRichMessageRequest) (bin.Encoder, error) {
		if req.ID == 6 {
			return nil, tgerr.New(400, "MSG_ID_INVALID")
		}
		return &tg.MessagesMessages{Messages: []tg.MessageClass{b.aReport(req.ID, "new")}, Users: users, Chats: chats}, nil
	})
	b.hears(session, message(inPart(5)), message(inPart(6)))
	said := slices.DeleteFunc(b.says(session).Messages, func(line WebhookMessage) bool { return line.Content.Rich == nil })
	if len(said) != 2 {
		t.Fatalf("the documents told are %s", jsonOf(t, said))
	}
	if whole := said[0].Content; whole.Rich.Truncated || len(whole.Rich.Blocks) != 6 || whole.File == nil {
		t.Errorf("one sent in part reads %s", jsonOf(t, whole))
	}
	if cut := said[1].Content; !cut.Rich.Truncated || cut.Text != "Día" || !strings.Contains(string(cut.Data), `"Later"`) {
		t.Errorf("one whose rest is not handed over reads %s", jsonOf(t, cut))
	}
}

// A push session's document hands over each of its media, and goes on without the one
// it cannot have. Catches a uri no receiver can open.
func TestADocumentsMediaAreHandedOver(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, f := b.pushing(r)
	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		if _, ok := req.Location.(*tg.InputPhotoFileLocation); ok {
			return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: []byte("jpeg")}, nil
		}
		return nil, tgerr.New(400, "FILE_ID_INVALID")
	})
	b.hears(session, message(b.aReport(5, "new")))
	b.owesNothing()
	line := r.batch(external(teamChat, 5)).Messages[0]
	var uris []string
	line.Content.Rich.files(func(file *FilePayload) { uris = append(uris, file.URI) })
	if !strings.HasPrefix(line.Content.File.URI, "internal://media/") || !slices.Equal(uris, []string{line.Content.File.URI, ""}) || line.Status["errors"] == nil {
		t.Errorf("it is posted with %q: %s", uris, jsonOf(t, line))
	}
}
