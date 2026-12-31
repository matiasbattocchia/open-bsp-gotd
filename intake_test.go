package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// Whom the test's account knows, and the chats it is in.
var (
	bea  = &tg.User{ID: 5001, AccessHash: 51, FirstName: "Bea", LastName: "Ruiz", Username: "bea"}
	carl = &tg.User{ID: 5002, AccessHash: 52, FirstName: "Carl", Contact: true, Photo: &tg.UserProfilePhoto{PhotoID: 99, DCID: 2}}
	bot  = &tg.User{ID: 5003, AccessHash: 53, FirstName: "Helper", Username: "helper_bot", Bot: true}
	me   = &tg.User{ID: testUser, AccessHash: 1, Self: true, FirstName: "Ana", LastName: "Test"}

	team  = &tg.Chat{ID: 4001, Title: "Team", ParticipantsCount: 4, Photo: &tg.ChatPhotoEmpty{}}
	forum = &tg.Channel{ID: 7001, AccessHash: 71, Title: "Forum", Megagroup: true, Photo: &tg.ChatPhoto{PhotoID: 78, DCID: 2}}
	news  = &tg.Channel{ID: 8001, AccessHash: 81, Title: "News", Broadcast: true, Creator: true, Photo: &tg.ChatPhotoEmpty{}}
)

const (
	teamChat  = "-4001"
	forumChat = "-1000000007001"
	newsChat  = "-1000000008001"
	beaChat   = "5001"
)

// everybody is all of them, as copies: a type of tg's writes itself as it encodes.
func everybody() ([]tg.UserClass, []tg.ChatClass) {
	b, c, h, m, t, f, n := *bea, *carl, *bot, *me, *team, *forum, *news
	return []tg.UserClass{&b, &c, &h, &m}, []tg.ChatClass{&t, &f, &n}
}

// talking gives a session a Telegram to call, with no client: the fake answers its
// calls, and the test hands it its updates (hears). A chat read whole says nothing
// unless the test says otherwise.
func (b *bridge) talking(owner string) (*Session, *fakeTelegram) {
	b.t.Helper()
	session := b.pair(owner)
	return session, b.answering(session)
}

func (b *bridge) answering(session *Session) *fakeTelegram {
	f := newFakeTelegram(b.t)
	when(f, func(req *tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
		return &tg.MessagesChatFull{FullChat: &tg.ChatFull{ID: req.ChatID, Participants: &tg.ChatParticipantsForbidden{}}}, nil
	})
	when(f, func(req *tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		id := req.Channel.(*tg.InputChannel).ChannelID
		full := &tg.ChannelFull{ID: id, ChatPhoto: &tg.PhotoEmpty{}}
		full.SetParticipantsCount(300)
		return &tg.MessagesChatFull{FullChat: full}, nil
	})
	session.learnSelf(me)
	session.link.mu.Lock()
	session.link.api, session.link.up = tg.NewClient(f), true
	session.link.mu.Unlock()
	return f
}

// inItsTurn is where a session with no client hears the answers to its calls: there is
// nothing before them, and each is taken in as it comes.
type inItsTurn struct {
	b       *bridge
	session *Session
}

func (turn inItsTurn) Handle(ctx context.Context, answer tg.UpdatesClass) error {
	updates, users, chats := named(answer)
	return turn.b.intake(ctx, turn.session, &tg.Updates{Updates: updates, Users: users, Chats: chats})
}

func (inItsTurn) HandleAffected(context.Context, int64, int, int) error { return nil }

// hearsItself has a session with no client hear the answers to its calls.
func (b *bridge) hearsItself(session *Session) {
	session.link.mu.Lock()
	defer session.link.mu.Unlock()
	session.link.updates = inItsTurn{b, session}
}

// hears hands the session updates as gotd does, naming everybody.
func (b *bridge) hears(session *Session, updates ...tg.UpdateClass) {
	b.t.Helper()
	users, chats := everybody()
	b.names(session, users, chats, updates...)
}

// names hands the session updates that name those people and chats alone.
func (b *bridge) names(session *Session, users []tg.UserClass, chats []tg.ChatClass, updates ...tg.UpdateClass) {
	b.t.Helper()
	if err := b.intake(b.ctx, session, &tg.Updates{Updates: updates, Users: users, Chats: chats}); err != nil {
		b.t.Fatal(err)
	}
}

// says is everything the stream holds as one batch, which it is then rid of.
func (b *bridge) says(session *Session) WebhookBatch {
	b.t.Helper()
	var all WebhookBatch
	items := b.items(session)
	for _, batch := range b.batchesIn(items) {
		all.Messages = append(all.Messages, batch.Messages...)
		all.Statuses = append(all.Statuses, batch.Statuses...)
		all.Contacts = append(all.Contacts, batch.Contacts...)
		all.Rooms = append(all.Rooms, batch.Rooms...)
		all.Edits = append(all.Edits, batch.Edits...)
		all.Revokes = append(all.Revokes, batch.Revokes...)
		all.Typing = append(all.Typing, batch.Typing...)
		all.ChatSeen = append(all.ChatSeen, batch.ChatSeen...)
	}
	b.acknowledges(session, items)
	return all
}

func (b *bridge) date() int { return int(b.now().Unix()) }

// wrote is a message from somebody, in a chat.
func (b *bridge) wrote(id int, chat tg.PeerClass, from int64, text string) *tg.Message {
	heard.keeps(text)
	msg := &tg.Message{ID: id, PeerID: chat, Date: b.date(), Message: text}
	if from == testUser {
		msg.Out = true
	}
	if from != 0 {
		msg.SetFromID(&tg.PeerUser{UserID: from})
	}
	return msg
}

func message(msg tg.MessageClass) tg.UpdateClass { return &tg.UpdateNewMessage{Message: msg} }

func inTeam() tg.PeerClass  { return &tg.PeerChat{ChatID: team.ID} }
func inForum() tg.PeerClass { return &tg.PeerChannel{ChannelID: forum.ID} }
func inNews() tg.PeerClass  { return &tg.PeerChannel{ChannelID: news.ID} }
func withBea() tg.PeerClass { return &tg.PeerUser{UserID: bea.ID} }
func withMe() tg.PeerClass  { return &tg.PeerUser{UserID: testUser} }

// reactedBy is a message's whole set: each person and the emoji they left.
func (b *bridge) reactedBy(chat tg.PeerClass, id int, by map[int64][]string) *tg.UpdateMessageReactions {
	set := tg.MessageReactions{CanSeeList: true}
	var recent []tg.MessagePeerReaction
	counts := map[string]int{}
	for who, emojis := range by {
		for _, emoji := range emojis {
			recent = append(recent, tg.MessagePeerReaction{PeerID: &tg.PeerUser{UserID: who}, Date: b.date(), Reaction: &tg.ReactionEmoji{Emoticon: emoji}})
			counts[emoji]++
		}
	}
	for emoji, n := range counts {
		set.Results = append(set.Results, tg.ReactionCount{Reaction: &tg.ReactionEmoji{Emoticon: emoji}, Count: n})
	}
	set.SetRecentReactions(recent)
	return &tg.UpdateMessageReactions{Peer: chat, MsgID: id, Reactions: set}
}

// met has the session know everybody, as one update of anybody's does.
func (b *bridge) met(session *Session) {
	b.t.Helper()
	b.hears(session)
	users, chats := everybody()
	if err := session.peers.meet(b.ctx, users, chats); err != nil {
		b.t.Fatal(err)
	}
}

func jsonOf(t *testing.T, of any) string {
	t.Helper()
	raw, err := json.Marshal(of)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// Who wrote a message is the account by its address whatever it wrote it as, the
// other side of a direct chat, a channel for its post, or the group for an admin
// nobody may name; and its chat is told by its marked id, with what is known of it.
// Catches the account's own words taken for somebody else's.
func TestAMessageSaysWhoWroteItAndWhere(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	post := b.wrote(7, inNews(), 0, "a post")
	post.Post, post.PostAuthor = true, "The editor"
	anonymous := b.wrote(8, inForum(), 0, "an admin")
	asChannel := b.wrote(9, inForum(), 0, "as a channel")
	asChannel.SetFromID(inNews())
	b.hears(session,
		message(b.wrote(1, withBea(), 0, "from her")),
		message(b.wrote(2, withBea(), testUser, "to her")),
		message(b.wrote(3, withMe(), 0, "to myself")),
		message(b.wrote(4, inTeam(), carl.ID, "in the group")),
		message(b.wrote(5, inTeam(), testUser, "mine")),
		message(post), message(anonymous), message(asChannel),
	)
	said := b.says(session)
	at := stamp(b.now())
	own := `"status":{"sent":"` + at + `"},`
	text := func(words string) string {
		return `"content":{"version":"1","type":"text","kind":"text","text":"` + words + `"},`
	}
	for i, want := range []string{
		`{"external_id":"tgd.777000111.5001.1","conversation_address":"5001","sender_address":"5001","sender_name":"Bea Ruiz","sender_username":"bea","conversation_name":"Bea Ruiz",` + text("from her"),
		`{"external_id":"tgd.777000111.5001.2","conversation_address":"5001","sender_address":"777000111","sender_name":"Ana Test","conversation_name":"Bea Ruiz",` + text("to her") + own,
		`{"external_id":"tgd.777000111.777000111.3","conversation_address":"777000111","sender_address":"777000111","sender_name":"Ana Test","conversation_name":"Ana Test",` + text("to myself") + own,
		`{"external_id":"tgd.777000111.-4001.4","conversation_address":"-4001","sender_address":"5002","sender_name":"Carl","conversation_name":"Team","sender_saved":true,"sender_picture":{"id":"99","visibility":{"personal":false,"min":false,"contact":true,"mutual":false}},"conversation_members":4,"conversation_announce":false,` + text("in the group"),
		`{"external_id":"tgd.777000111.-4001.5","conversation_address":"-4001","sender_address":"777000111","sender_name":"Ana Test","conversation_name":"Team","conversation_members":4,"conversation_announce":false,` + text("mine") + own,
		`{"external_id":"tgd.777000111.-1000000008001.7","conversation_address":"-1000000008001","sender_address":"-1000000008001","sender_name":"The editor","conversation_name":"News","conversation_members":300,"conversation_admin":true,"conversation_broadcast":true,` + text("a post"),
		`{"external_id":"tgd.777000111.-1000000007001.8","conversation_address":"-1000000007001","sender_address":"-1000000007001","sender_name":"Forum","conversation_name":"Forum","conversation_members":300,"conversation_announce":false,` + text("an admin"),
		`{"external_id":"tgd.777000111.-1000000007001.9","conversation_address":"-1000000007001","sender_address":"-1000000008001","sender_name":"News","conversation_name":"Forum","conversation_members":300,"conversation_announce":false,` + text("as a channel"),
	} {
		want += `"timestamp":"` + at + `"}`
		if i >= len(said.Messages) {
			t.Fatalf("%d messages said", len(said.Messages))
		}
		if got := jsonOf(t, said.Messages[i]); got != want {
			t.Errorf("message %d is\n%s\nnot\n%s", i, got, want)
		}
	}
}

// Every medium Telegram sends is the part its kind is on WhatsApp, or names itself;
// a file is named, never fetched. Catches a medium passing unnamed.
func TestEachMediumIsItsPart(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	place := &tg.GeoPoint{Lat: -34.6, Long: -58.4}
	file := func(mime string, attributes ...tg.DocumentAttributeClass) *tg.MessageMediaDocument {
		media := &tg.MessageMediaDocument{}
		media.SetDocument(&tg.Document{ID: 31, AccessHash: 3, FileReference: []byte{1}, MimeType: mime, Size: 9, DCID: 2, Attributes: attributes})
		return media
	}
	once := file("video/mp4")
	once.SetTTLSeconds(5)
	photo := &tg.MessageMediaPhoto{}
	photo.SetPhoto(&tg.Photo{ID: 21, AccessHash: 2, FileReference: []byte{1}, DCID: 2, Sizes: []tg.PhotoSizeClass{
		&tg.PhotoStrippedSize{Type: "i", Bytes: []byte{1}}, &tg.PhotoSize{Type: "m", Size: 100},
		&tg.PhotoSizeProgressive{Type: "y", Sizes: []int{50, 900}},
	}})
	poll := tg.Poll{ID: 1, Question: tg.TextWithEntities{Text: "When?"}, MultipleChoice: true, Answers: []tg.PollAnswerClass{
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Mon"}, Option: []byte{0}},
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Tue"}, Option: []byte{1}},
	}}
	list := &tg.MessageMediaToDo{Todo: tg.TodoList{Title: tg.TextWithEntities{Text: "Trip"}, List: []tg.TodoItem{
		{ID: 1, Title: tg.TextWithEntities{Text: "Pack"}}, {ID: 2, Title: tg.TextWithEntities{Text: "Go"}},
	}}}
	list.SetCompletions([]tg.TodoCompletion{{ID: 1, CompletedBy: &tg.PeerUser{UserID: testUser}, Date: 1}})
	invoice := &tg.MessageMediaInvoice{Title: "Tea", Description: "Green", Currency: "EUR", TotalAmount: 450, StartParam: "x"}

	for _, tc := range []struct {
		name  string
		media tg.MessageMediaClass
		want  string // of the content, a file's uri as URI
	}{
		{"a photo", photo, `"type":"file","kind":"image","text":"look","file":{"mime_type":"image/jpeg","uri":"URI","size":900}`},
		{"a photo gone", &tg.MessageMediaPhoto{}, `"type":"data","kind":"media_placeholder","text":"look","file":{"mime_type":"image/jpeg"},"data":{}`},
		{"a voice note", file("audio/ogg", &tg.DocumentAttributeAudio{Voice: true, Duration: 3}), `"type":"file","kind":"audio","text":"look","file":{"mime_type":"audio/ogg","uri":"URI","size":9,"voice":true}`},
		{"a song", file("audio/mpeg", &tg.DocumentAttributeAudio{Duration: 3}, &tg.DocumentAttributeFilename{FileName: "a.mp3"}), `"type":"file","kind":"audio","text":"look","file":{"mime_type":"audio/mpeg","uri":"URI","name":"a.mp3","size":9}`},
		{"a round video", file("video/mp4", &tg.DocumentAttributeVideo{RoundMessage: true}), `"type":"file","kind":"video","text":"look","file":{"mime_type":"video/mp4","uri":"URI","size":9,"round":true}`},
		{"a gif", file("video/mp4", &tg.DocumentAttributeVideo{}, &tg.DocumentAttributeAnimated{}), `"type":"file","kind":"video","text":"look","file":{"mime_type":"video/mp4","uri":"URI","size":9,"animation":true}`},
		{"a sticker", file("video/webm", &tg.DocumentAttributeVideo{}, &tg.DocumentAttributeSticker{Stickerset: &tg.InputStickerSetEmpty{}}), `"type":"file","kind":"sticker","text":"look","file":{"mime_type":"video/webm","uri":"URI","size":9}`},
		{"a document", file("application/pdf", &tg.DocumentAttributeFilename{FileName: "a.pdf"}), `"type":"file","kind":"document","text":"look","file":{"mime_type":"application/pdf","uri":"URI","name":"a.pdf","size":9}`},
		{"seen once", once, `"type":"data","kind":"unsupported","text":"look","data":{"type":"viewOnce"}`},
		{"a place", &tg.MessageMediaGeo{Geo: place}, `"type":"data","kind":"location","text":"look","data":{"latitude":-34.6,"longitude":-58.4}`},
		{"a live place", &tg.MessageMediaGeoLive{Geo: place, Period: 900}, `"type":"data","kind":"location","text":"look","data":{"latitude":-34.6,"longitude":-58.4,"live":true,"period":900}`},
		{"a venue", &tg.MessageMediaVenue{Geo: place, Title: "Bar", Address: "Main 1"}, `"type":"data","kind":"location","text":"look","data":{"latitude":-34.6,"longitude":-58.4,"name":"Bar","address":"Main 1"}`},
		{"a contact", &tg.MessageMediaContact{PhoneNumber: "+1555", FirstName: "Bea", LastName: "Ruiz", UserID: bea.ID}, `"type":"data","kind":"contacts","text":"look","data":[{"name":{"formatted_name":"Bea Ruiz","first_name":"Bea","last_name":"Ruiz"},"phones":[{"phone":"+1555"}],"address":"5001"}]`},
		{"a contact card", &tg.MessageMediaContact{PhoneNumber: "1", Vcard: "BEGIN:VCARD\nFN:Bea\\, R\nitem1.TEL;TYPE=work:+1555\nEND:VCARD"}, `"type":"data","kind":"contacts","text":"look","data":[{"name":{"formatted_name":"Bea, R"},"phones":[{"phone":"+1555","type":"work"}]}]`},
		{"a poll", &tg.MessageMediaPoll{Poll: poll}, `"type":"data","kind":"poll","text":"look","data":{"question":"When?","options":["Mon","Tue"],"selectable_count":0}`},
		{"a die", &tg.MessageMediaDice{Emoticon: "🎲", Value: 4}, `"type":"data","kind":"dice","text":"look","data":{"emoji":"🎲","value":4}`},
		{"a checklist", list, `"type":"data","kind":"checklist","text":"look","data":{"title":"Trip","items":[{"id":1,"title":"Pack","done":true,"by":"777000111"},{"id":2,"title":"Go","done":false}]}`},
		{"an invoice", invoice, `"type":"data","kind":"invoice","text":"look","data":{"title":"Tea","description":"Green","currency":"EUR","total":450,"paid":false}`},
		{"a game", &tg.MessageMediaGame{Game: tg.Game{Title: "Chess", ShortName: "chess", Photo: &tg.PhotoEmpty{}}}, `"type":"data","kind":"game","text":"look","data":{"title":"Chess","short_name":"chess"}`},
		{"a link's preview", &tg.MessageMediaWebPage{Webpage: &tg.WebPageEmpty{}}, `"type":"text","kind":"text","text":"look"`},
		{"a story", &tg.MessageMediaStory{Peer: withBea(), ID: 3}, `"type":"data","kind":"unsupported","text":"look","data":{"type":"story"}`},
		{"a medium newer than the bridge", &tg.MessageMediaUnsupported{}, `"type":"data","kind":"unsupported","text":"look","data":{"type":"unsupported"}`},
	} {
		msg := b.wrote(1, inTeam(), bea.ID, "look")
		msg.SetMedia(tc.media)
		b.hears(session, message(msg))
		said := b.items(session)
		var batch WebhookBatch
		for _, item := range said {
			var one WebhookBatch
			decode(t, item.Body, &one)
			batch.Messages = append(batch.Messages, one.Messages...)
		}
		if len(batch.Messages) != 1 {
			t.Fatalf("%s said %s", tc.name, jsonOf(t, said))
		}
		line := batch.Messages[0]
		if line.Content.File != nil && line.Content.File.URI != "" {
			id := strings.TrimPrefix(line.Content.File.URI, "media/")
			held, err := b.stream.Medium(b.ctx, session.key().String(), id)
			if err != nil || held == nil || held.Source.ID == 0 || held.Source.Chat != teamChat || held.Source.Message != 1 {
				t.Errorf("%s: its bytes are held as %+v (%v)", tc.name, held, err)
			}
			line.Content.File.URI = "URI"
		}
		if got, want := jsonOf(t, line.Content), `{"version":"1",`+tc.want+`}`; got != want {
			t.Errorf("%s is\n%s\nnot\n%s", tc.name, got, want)
		}
		if placeholder := line.Content.Kind == "media_placeholder"; placeholder != (line.Status["errors"] != nil) {
			t.Errorf("%s: its status is %v", tc.name, line.Status)
		}
		b.drain(session)
	}
	if n := f.count("upload.getFile"); n != 0 {
		t.Errorf("fetched %d files nobody asked for", n)
	}
}

// What a message says around its words is kept: what it answers and quotes, where
// it came from, whom it names, its formatting, and what its bot offers. Catches a
// rich message flattened to its text.
func TestAMessageKeepsWhatIsAroundItsWords(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	msg := b.wrote(5, inTeam(), bot.ID, "🙂 Ann @bea bold")
	msg.SetEntities([]tg.MessageEntityClass{
		&tg.MessageEntityMentionName{Offset: 3, Length: 3, UserID: testUser},
		&tg.MessageEntityMention{Offset: 7, Length: 4}, &tg.MessageEntityBold{Offset: 12, Length: 4},
	})
	reply := &tg.MessageReplyHeader{}
	reply.SetReplyToMsgID(2)
	reply.SetQuoteText("part")
	reply.SetQuoteOffset(6)
	msg.SetReplyTo(reply)
	from := tg.MessageFwdHeader{Date: b.date()}
	from.SetFromName("Somebody")
	msg.SetFwdFrom(from)
	msg.SetViaBotID(bot.ID)
	msg.SetReplyMarkup(&tg.ReplyInlineMarkup{Rows: []tg.KeyboardInlineButtonRow{
		{Buttons: []tg.KeyboardInlineButton{
			{Text: "Yes", Type: &tg.InlineButtonTypeCallback{Data: []byte("yes")}},
			{Text: "No", Type: &tg.InlineButtonTypeCallback{Data: []byte{0xff, 0}}},
		}},
		{Buttons: []tg.KeyboardInlineButton{
			{Text: "Site", Type: &tg.InlineButtonTypeURL{URL: "https://example.com"}},
			{Text: "Pay", Type: &tg.InlineButtonTypeBuy{}},
		}},
	}})
	keyboard := b.wrote(6, inTeam(), bot.ID, "Pick")
	keyboard.SetReplyMarkup(&tg.ReplyKeyboardMarkup{Rows: []tg.KeyboardButtonRow{
		{Buttons: []tg.KeyboardButton{{Text: "Tea", Type: &tg.ButtonTypeDefault{}}, {Text: "Call me", Type: &tg.ButtonTypeRequestPhone{}}}},
	}})
	topic := b.wrote(7, inForum(), bea.ID, "in a topic")
	stands := &tg.MessageReplyHeader{ForumTopic: true}
	stands.SetReplyToMsgID(3)
	topic.SetReplyTo(stands)
	b.hears(session, message(msg), message(keyboard), message(topic))
	said := b.says(session).Messages
	for i, want := range []string{
		`{"version":"1","type":"data","kind":"interactive","text":"🙂 Ann @bea bold","data":{"form":"inline_keyboard","options":[{"id":"yes","title":"Yes","row":0},{"id":"hex:ff00","title":"No","row":0}],"links":[{"title":"Site","url":"https://example.com","row":1},{"title":"Pay","action":"buy","row":1}]},` +
			`"entities":[{"type":"mention","offset":3,"length":3,"address":"777000111"},{"type":"mention","offset":7,"length":4},{"type":"bold","offset":12,"length":4}],"re_message_id":"tgd.777000111.-4001.2","quote":{"text":"part","offset":6},` +
			`"forwarded":true,"forwarded_from":{"name":"Somebody","date":"` + stamp(b.now()) + `"},"via_bot":"5003","mentions":[{"address":"777000111","name":"Ann"},{"address":"5001","name":"@bea","username":"bea"}]}`,
		`{"version":"1","type":"data","kind":"interactive","text":"Pick","data":{"form":"reply_keyboard","options":[{"id":"Tea","title":"Tea","row":0}],"links":[{"title":"Call me","action":"requestPhone","row":0}]}}`,
		`{"version":"1","type":"text","kind":"text","text":"in a topic"}`,
	} {
		if got := jsonOf(t, said[i].Content); got != want {
			t.Errorf("message %d is\n%s\nnot\n%s", i, got, want)
		}
	}
	for _, id := range []string{"yes", "hex:ff00"} {
		if back := callbackID(callbackData(id)); back != id {
			t.Errorf("the option %s presses %s", id, back)
		}
	}
}

// A document sent as a message is its lines, with its marks over them. Catches a
// message that arrives empty because it is richer than text.
func TestARichMessageIsItsText(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	plain := func(text string) tg.RichTextClass { return &tg.TextPlain{Text: text} }
	msg := b.wrote(5, inTeam(), bot.ID, "")
	msg.SetRichMessage(tg.RichMessage{Blocks: []tg.PageBlockClass{
		&tg.PageBlockTitle{Text: plain("Día")},
		&tg.PageBlockParagraph{Text: &tg.TextConcat{Texts: []tg.RichTextClass{plain("see "), &tg.TextURL{Text: plain("this"), URL: "https://example.com"}}}},
		&tg.PageBlockList{Items: []tg.PageListItemClass{
			&tg.PageListItemText{Text: plain("one")}, &tg.PageListItemText{Checkbox: true, Checked: true, Text: plain("two")},
		}},
		&tg.PageBlockTable{Title: &tg.TextEmpty{}, Rows: []tg.PageTableRow{{Cells: tableCells(plain("a"), plain("b"))}}},
	}})
	b.hears(session, message(msg))
	got := b.says(session).Messages[0].Content
	if got.Text != "Día\nsee this\n- one\n- [x] two\na | b" {
		t.Errorf("reads %q", got.Text)
	}
	if want := `[{"type":"bold","offset":0,"length":3},{"type":"link","offset":8,"length":4,"url":"https://example.com"}]`; jsonOf(t, got.Entities) != want {
		t.Errorf("marked %s", jsonOf(t, got.Entities))
	}
}

func tableCells(texts ...tg.RichTextClass) []tg.PageTableCell {
	cells := make([]tg.PageTableCell, len(texts))
	for i, text := range texts {
		cells[i].SetText(text)
	}
	return cells
}

// An edit says what the message now is: its words, its medium when that changed,
// its buttons. One Telegram makes itself says nothing, unless it moved the buttons.
// Catches a consumer told of an edit nobody made, or never told a bot answered by
// changing its message.
func TestAnEditSaysWhatTheMessageNowIs(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	photo := func(id int64) *tg.MessageMediaPhoto {
		media := &tg.MessageMediaPhoto{}
		media.SetPhoto(&tg.Photo{ID: id, Sizes: []tg.PhotoSizeClass{&tg.PhotoSize{Type: "x", Size: 10}}})
		return media
	}
	edited := func(text string, change func(*tg.Message)) tg.UpdateClass {
		msg := b.wrote(5, inTeam(), bot.ID, text)
		msg.SetEditDate(b.date() + 3)
		if change != nil {
			change(msg)
		}
		return &tg.UpdateEditMessage{Message: msg}
	}
	b.hears(session, message(b.wrote(5, inTeam(), bot.ID, "first")))
	b.says(session)

	b.hears(session, edited("second", nil))
	said := b.says(session)
	if len(said.Edits) != 1 || said.Edits[0].Text != "second" || said.Edits[0].File != nil || said.Edits[0].Interactive != nil ||
		said.Edits[0].OriginalMessageID != "tgd.777000111.-4001.5" || said.Edits[0].SenderAddress != "5003" ||
		said.Edits[0].ConversationName != "Team" || said.Edits[0].Timestamp != stamp(b.now().Add(3*time.Second)) {
		t.Errorf("an edit is %s", jsonOf(t, said))
	}
	b.hears(session, edited("second", func(msg *tg.Message) { msg.EditHide = true }), &tg.UpdateEditMessage{Message: b.wrote(5, inTeam(), bot.ID, "second")})
	if said := b.items(session); len(said) != 0 {
		t.Errorf("an edit nobody made said %s", jsonOf(t, said))
	}
	b.hears(session, edited("second", func(msg *tg.Message) {
		msg.EditHide = true
		msg.SetReplyMarkup(&tg.ReplyInlineMarkup{Rows: []tg.KeyboardInlineButtonRow{
			{Buttons: []tg.KeyboardInlineButton{{Text: "Go", Type: &tg.InlineButtonTypeCallback{Data: []byte("go")}}}},
		}})
	}))
	if said := b.says(session); len(said.Edits) != 1 || said.Edits[0].Interactive == nil || said.Edits[0].Interactive.Options[0].ID != "go" {
		t.Errorf("buttons that moved said %s", jsonOf(t, said))
	}
	b.hears(session, edited("with a photo", func(msg *tg.Message) { msg.SetMedia(photo(1)) }))
	b.hears(session, edited("another caption", func(msg *tg.Message) { msg.SetMedia(photo(1)) }))
	if said := b.says(session); len(said.Edits) != 2 || said.Edits[0].File == nil || said.Edits[0].File.URI == "" || said.Edits[1].File != nil ||
		said.Edits[0].ExternalID == said.Edits[1].ExternalID {
		t.Errorf("a changed medium said %s", jsonOf(t, said))
	}

	list := func(done bool) *tg.MessageMediaToDo {
		media := &tg.MessageMediaToDo{Todo: tg.TodoList{List: []tg.TodoItem{{ID: 1, Title: tg.TextWithEntities{Text: "Pack"}}}}}
		if done {
			media.SetCompletions([]tg.TodoCompletion{{ID: 1, CompletedBy: withBea()}})
		}
		return media
	}
	todo := b.wrote(6, inTeam(), bea.ID, "")
	todo.SetMedia(list(false))
	ticked := b.wrote(6, inTeam(), bea.ID, "")
	ticked.SetMedia(list(true))
	ticked.SetEditDate(b.date())
	b.hears(session, message(todo), &tg.UpdateEditMessage{Message: ticked})
	if said := b.says(session); len(said.Messages) != 2 || said.Messages[1].Content.ReMessageID != "tgd.777000111.-4001.6" ||
		said.Messages[1].Content.Kind != "checklist" || !strings.Contains(string(said.Messages[1].Content.Data), `"done":true,"by":"5001"`) {
		t.Errorf("a tick said %s", jsonOf(t, said))
	}
}

// A delete names its chat when the bridge remembers the message, and says it does
// not know when it does not. Catches a deletion lost because Telegram names no chat.
func TestADeleteFindsItsChat(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.hears(session, message(b.wrote(5, inTeam(), bea.ID, "a")), message(b.wrote(6, inForum(), bea.ID, "b")))
	b.says(session)
	b.hears(session, &tg.UpdateDeleteMessages{Messages: []int{5, 99}}, &tg.UpdateDeleteChannelMessages{ChannelID: forum.ID, Messages: []int{6}},
		&tg.UpdateDeleteMessages{Messages: []int{6}}) // 6 is the forum's number, not the account's
	want := `[{"external_id":"tgd.777000111.-4001.5/deleted","original_message_id":"tgd.777000111.-4001.5","conversation_address":"-4001","timestamp":"T"},` +
		`{"external_id":"tgd.777000111..99/deleted","original_message_id":"tgd.777000111..99","conversation_address":null,"timestamp":"T"},` +
		`{"external_id":"tgd.777000111.-1000000007001.6/deleted","original_message_id":"tgd.777000111.-1000000007001.6","conversation_address":"-1000000007001","timestamp":"T"},` +
		`{"external_id":"tgd.777000111..6/deleted","original_message_id":"tgd.777000111..6","conversation_address":null,"timestamp":"T"}]`
	if got := strings.ReplaceAll(jsonOf(t, b.says(session).Revokes), stamp(b.now()), "T"); got != want {
		t.Errorf("deletes said\n%s\nnot\n%s", got, want)
	}
}

// reacts is a message's whole set of reactions, each by somebody.
func reacts(id int, total int, by ...tg.MessagePeerReaction) *tg.UpdateMessageReactions {
	set := tg.MessageReactions{Results: []tg.ReactionCount{{Reaction: &tg.ReactionEmoji{Emoticon: "👍"}, Count: total}}}
	set.SetRecentReactions(by)
	return &tg.UpdateMessageReactions{Peer: inTeam(), MsgID: id, Reactions: set}
}

func thumb(who int64, emoji string, at int) tg.MessagePeerReaction {
	return tg.MessagePeerReaction{PeerID: &tg.PeerUser{UserID: who}, Date: at, Reaction: &tg.ReactionEmoji{Emoticon: emoji}}
}

// Telegram says a message's reactions as a whole set; the bridge says what moved.
// A set that does not name everybody takes nobody's reaction back. Catches a
// reaction said twice, and one taken back that was only not named.
func TestReactionsSayWhatMoved(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	says := func() string {
		var said []string
		for _, line := range b.says(session).Messages {
			var data struct{ Action, Name string }
			decode(t, line.Content.Data, &data)
			said = append(said, line.SenderAddress+" "+data.Action+" "+data.Name+" "+line.Content.ReMessageID[len("tgd.777000111."):])
		}
		return strings.Join(said, "; ")
	}
	at := b.date()
	b.hears(session, reacts(5, 1, thumb(bea.ID, "👍", at)))
	if got := says(); got != "5001 added 👍 -4001.5" {
		t.Errorf("a first reaction said %q", got)
	}
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	b.hears(session, reacts(5, 3, thumb(bea.ID, "👍", at), thumb(bea.ID, "🔥", at), thumb(testUser, "👍", at)))
	if got := says(); got != "5001 added 🔥 -4001.5; 777000111 added 👍 -4001.5" {
		t.Errorf("two more said %q", got)
	}
	b.hears(session, reacts(5, 1, thumb(testUser, "👍", at)))
	if got := says(); got != "5001 removed 👍 -4001.5; 5001 removed 🔥 -4001.5" {
		t.Errorf("one person's taken back said %q", got)
	}

	// one changed for another: a consumer that keeps one each has the new one last
	b.hears(session, reacts(5, 1, thumb(testUser, "🎉", at+30)))
	if got := says(); got != "777000111 removed 👍 -4001.5; 777000111 added 🎉 -4001.5" {
		t.Errorf("a reaction changed for another said %q", got)
	}
	b.hears(session, reacts(5, 1, thumb(testUser, "👍", at)))
	b.says(session)

	// many reacted, and the list is refused
	many := reacts(5, 40, thumb(carl.ID, "👍", at))
	many.Reactions.CanSeeList = true
	b.hears(session, many)
	if got := says(); got != "5002 added 👍 -4001.5" {
		t.Errorf("a set that is not whole said %q", got)
	}
	when(f, func(*tg.MessagesGetMessageReactionsListRequest) (bin.Encoder, error) {
		users, _ := everybody()
		return &tg.MessagesMessageReactionsList{Count: 1, Users: users, Reactions: []tg.MessagePeerReaction{thumb(carl.ID, "👍", at)}}, nil
	})
	b.hears(session, many)
	if got := says(); got != "777000111 removed 👍 -4001.5" {
		t.Errorf("a set read whole said %q", got)
	}
}

// How far a chat is read, a voice note heard, somebody writing, a poll's count.
// Catches a mention looked at taken for a voice note heard.
func TestWhatIsDoneInAChat(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	voice := b.wrote(5, inTeam(), bea.ID, "")
	media := &tg.MessageMediaDocument{}
	media.SetDocument(&tg.Document{ID: 31, MimeType: "audio/ogg", Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeAudio{Voice: true}}})
	voice.SetMedia(media)
	poll := tg.Poll{ID: 77, Question: tg.TextWithEntities{Text: "When?"}, Answers: []tg.PollAnswerClass{
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Mon"}, Option: []byte{0}},
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Tue"}, Option: []byte{1}},
	}}
	asked := b.wrote(7, inTeam(), bea.ID, "")
	asked.SetMedia(&tg.MessageMediaPoll{Poll: poll})
	b.hears(session, message(voice), message(b.wrote(6, inTeam(), bea.ID, "hey")), message(asked))
	b.says(session)
	b.pass(time.Minute)

	counted := &tg.UpdateMessagePoll{PollID: 77, Results: tg.PollResults{}}
	counted.SetPoll(poll)
	counted.Results.SetResults([]tg.PollAnswerVoters{{Option: []byte{0}, Voters: 3}, {Option: []byte{1}, Voters: 1, Chosen: true}})
	b.hears(session,
		&tg.UpdateReadHistoryOutbox{Peer: withBea(), MaxID: 9}, &tg.UpdateReadChannelInbox{ChannelID: forum.ID, MaxID: 4},
		&tg.UpdateReadChannelOutbox{ChannelID: forum.ID, MaxID: 5},
		&tg.UpdateReadMessagesContents{Messages: []int{5, 6, 1000}}, counted,
		&tg.UpdateUserTyping{UserID: bea.ID, Action: &tg.SendMessageTypingAction{}},
		&tg.UpdateChatUserTyping{ChatID: team.ID, FromID: withBea(), Action: &tg.SendMessageRecordAudioAction{}},
		&tg.UpdateChannelUserTyping{ChannelID: forum.ID, FromID: withBea(), Action: &tg.SendMessageCancelAction{}},
		&tg.UpdateUserTyping{UserID: bea.ID, Action: &tg.SendMessageGamePlayAction{}},
	)
	said := b.says(session)
	got := strings.ReplaceAll(jsonOf(t, []any{said.Statuses, said.Typing, said.Messages[0].Content}), stamp(b.now()), "T")
	want := `[[{"external_id":"tgd.777000111.5001.9","conversation_address":"5001","status":{"read":"T"},"up_to":true,"by":"5001"},` +
		`{"external_id":"tgd.777000111.-1000000007001.4","conversation_address":"-1000000007001","status":{"read":{"777000111":"T"}},"up_to":true,"by":"777000111"},` +
		`{"external_id":"tgd.777000111.-1000000007001.5","conversation_address":"-1000000007001","status":{"read":"T"},"up_to":true},` +
		`{"external_id":"tgd.777000111.-4001.5","conversation_address":"-4001","status":{"played":{"777000111":"T"}},"by":"777000111"}],` +
		`[{"conversation_address":"5001","sender_address":"5001","state":"composing","timestamp":"T"},` +
		`{"conversation_address":"-4001","sender_address":"5001","state":"composing","media":"audio","timestamp":"T"},` +
		`{"conversation_address":"-1000000007001","sender_address":"5001","state":"paused","timestamp":"T"}],` +
		`{"version":"1","type":"data","kind":"poll_vote","data":{"question":"When?","selected":["Tue"],"results":[{"option":"Mon","votes":3,"voters":[]},{"option":"Tue","votes":1,"voters":["777000111"]}]},"re_message_id":"tgd.777000111.-4001.7"}]`
	if got != want {
		t.Errorf("said\n%s\nnot\n%s", got, want)
	}
}

// A chat the rule refuses yields its chat_seen and nothing else: no line, no trace
// of its messages in the store, and no call to Telegram made for it. Catches a
// refused chat leaking by an update nobody thought of.
func TestARefusedChatLeaksNothing(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"none","watch":["-1000000008001"]}`)
	f.calls = nil
	action := func(action tg.MessageActionClass) tg.UpdateClass {
		msg := &tg.MessageService{ID: 8, PeerID: inTeam(), Date: b.date(), Action: action}
		msg.SetFromID(withBea())
		return message(msg)
	}
	edit := b.wrote(5, inTeam(), bea.ID, "SECRET")
	edit.SetEditDate(b.date())
	counted := &tg.UpdateMessagePoll{PollID: 77}
	counted.SetPeer(inTeam())
	counted.SetMsgID(5)
	folders := &tg.UpdateFolderPeers{FolderPeers: []tg.FolderPeer{{Peer: inTeam(), FolderID: 1}}}
	updates := []tg.UpdateClass{
		message(b.wrote(5, inTeam(), bea.ID, "SECRET")), &tg.UpdateEditMessage{Message: edit},
		&tg.UpdateNewEphemeralMessage{Message: tg.EphemeralMessage{ID: 1, PeerID: inTeam(), FromID: withBea(), Message: "SECRET"}},
		reacts(5, 40, thumb(bea.ID, "👍", 1)), counted,
		&tg.UpdateReadHistoryInbox{Peer: inTeam(), MaxID: 5}, &tg.UpdateReadHistoryOutbox{Peer: inTeam(), MaxID: 5},
		&tg.UpdateChatUserTyping{ChatID: team.ID, FromID: withBea(), Action: &tg.SendMessageTypingAction{}},
		action(&tg.MessageActionChatAddUser{Users: []int64{carl.ID}}), action(&tg.MessageActionChatEditTitle{Title: "SECRET"}),
		action(&tg.MessageActionPinMessage{}), action(&tg.MessageActionScreenshotTaken{}),
		&tg.UpdateChat{ChatID: team.ID}, &tg.UpdateChatParticipantAdmin{ChatID: team.ID, UserID: bea.ID, IsAdmin: true},
		&tg.UpdateChatDefaultBannedRights{Peer: inTeam()}, &tg.UpdatePinnedMessages{Peer: inTeam(), Messages: []int{5}},
		&tg.UpdateNotifySettings{Peer: &tg.NotifyPeer{Peer: inTeam()}, NotifySettings: muteUntil(MUTED_FOREVER)}, folders,
		&tg.UpdateDialogPinned{Pinned: true, Peer: &tg.DialogPeer{Peer: inTeam()}}, &tg.UpdateDialogUnreadMark{Peer: &tg.DialogPeer{Peer: inTeam()}},
		&tg.UpdatePeerBlocked{Blocked: true, PeerID: withBea()}, &tg.UpdateUserName{UserID: bea.ID, FirstName: "SECRET"},
	}
	b.hears(session, updates...)
	for _, item := range b.items(session) {
		var batch map[string]any
		decode(t, item.Body, &batch)
		delete(batch, "session")
		delete(batch, "organization_address")
		if item.Type != itemBatch || len(batch) != 1 || batch["chat_seen"] == nil || strings.Contains(string(item.Body), "SECRET") {
			t.Errorf("a refused chat said %s", item.Body)
		}
	}
	if len(f.calls) != 0 {
		t.Errorf("Telegram was asked %v for a refused chat", f.calls)
	}
	for _, table := range []string{"bridge_messages", "bridge_reactions", "bridge_chat_state", "bridge_profiles", "bridge_stream_media"} {
		var n int
		if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&n); err != nil || n != 0 {
			t.Errorf("%s keeps %d rows of a refused chat (%v)", table, n, err)
		}
	}
	b.drain(session)
	b.hears(session, message(b.wrote(9, inNews(), 0, "watched")))
	if said := b.says(session); len(said.Messages) != 1 {
		t.Errorf("a watched chat said %s", jsonOf(t, said))
	}
}

func muteUntil(until int) tg.PeerNotifySettings {
	var settings tg.PeerNotifySettings
	settings.SetMuteUntil(until)
	return settings
}

// What an update says is in the store before Telegram is told it was heard. A
// store that refuses is tried until it takes; a bridge that stops meanwhile has not
// moved on, and hears it again. Catches a message lost between the two.
func TestAnUpdateIsHeardOnceItIsWritten(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	if _, err := b.store.DB.Exec(`alter table bridge_stream rename to away`); err != nil {
		t.Fatal(err)
	}
	users, chats := everybody()
	hearing := func(ctx context.Context) error {
		return b.intake(ctx, session, &tg.Updates{Updates: []tg.UpdateClass{message(b.wrote(5, inTeam(), bea.ID, "kept"))}, Users: users, Chats: chats})
	}
	ctx, stop := context.WithTimeout(b.ctx, 200*time.Millisecond)
	defer stop()
	if err := hearing(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a bridge that stops while writing answers %v", err)
	}
	var n int
	if err := b.store.DB.QueryRow(`select count(*) from bridge_messages`).Scan(&n); err != nil || n != 0 {
		t.Errorf("%d messages are remembered with no line (%v)", n, err)
	}
	done := make(chan error, 1)
	go func() { done <- hearing(b.ctx) }()
	time.Sleep(100 * time.Millisecond)
	if _, err := b.store.DB.Exec(`alter table away rename to bridge_stream`); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if said := b.says(session); len(said.Messages) != 1 || said.Messages[0].Content.Text != "kept" {
		t.Errorf("said %s", jsonOf(t, said))
	}
}

// An update that cannot be read is let go with a gap that names its chat, after
// its tries, and those around it land. Catches one bad update stopping a session,
// or passing in silence.
func TestAnUpdateThatCannotBeReadIsAGap(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	poison := b.wrote(6, inTeam(), bea.ID, "poison")
	poison.SetMedia(&tg.MessageMediaToDo{Completions: []tg.TodoCompletion{{}}})
	poison.Entities = []tg.MessageEntityClass{nil}
	b.hears(session, message(b.wrote(5, inTeam(), bea.ID, "before")), message(poison), message(b.wrote(7, inTeam(), bea.ID, "after")))
	words := b.words(session)
	said := b.says(session).Messages
	if len(said) != 2 || said[0].Content.Text != "before" || said[1].Content.Text != "after" {
		t.Errorf("around it: %s", jsonOf(t, said))
	}
	if len(words) != 1 || words[0].Event != "gap" || words[0].Extra["cause"] != "intake" || jsonOf(t, words[0].Extra["chats"]) != `["-4001"]` {
		t.Errorf("the gap is %+v", words)
	}
}

// An update waits for as long as its rule cannot be read. Catches a chat the rule
// refuses let through because the store hiccuped.
func TestAnUpdateWaitsForItsRule(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	key := session.key().String()
	if _, err := b.store.DB.Exec(`insert into bridge_filters (session, revision, rule, updated_at) values ($1, 'r1', 'no rule', 0)`, key); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.hears(session, message(b.wrote(5, inTeam(), bea.ID, "hidden")))
	}()
	time.Sleep(300 * time.Millisecond) // more than INTAKE_TRIES tries
	if said := b.items(session); len(said) != 0 {
		t.Errorf("said unjudged %s", jsonOf(t, said))
	}
	if _, err := b.store.DB.Exec(`update bridge_filters set rule = '{"mode":"none"}'`); err != nil {
		t.Fatal(err)
	}
	<-done
	if said := b.says(session); len(said.Messages) != 0 || len(said.ChatSeen) != 1 || len(b.words(session)) != 0 {
		t.Errorf("judged, it said %s", jsonOf(t, said))
	}
}

// Long messages go in as many batches as keep each small, in their order and none left out,
// and one that is larger by itself goes alone. Catches an item no consumer has room for.
func TestABatchIsSmall(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	r := b.newRun(session, nil, nil)
	for i := range 60 {
		line, size := messageBatch(teamChat, fmt.Sprint(i)).Messages[0], 30_000
		if i == 40 {
			size = BATCH_BYTES
		}
		line.Content.Text = strings.Repeat("a", size)
		r.message(line)
	}
	if err := r.write(b.ctx, nil); err != nil {
		t.Fatal(err)
	}
	next := 0
	for _, item := range b.items(session) {
		var batch WebhookBatch
		decode(t, item.Body, &batch)
		if len(item.Body) > BATCH_BYTES && len(batch.Messages) > 1 {
			t.Errorf("a batch of %d messages takes %d bytes", len(batch.Messages), len(item.Body))
		}
		for _, message := range batch.Messages {
			if message.ExternalID != fmt.Sprint(next) {
				t.Fatalf("message %s comes where %d is", message.ExternalID, next)
			}
			next++
		}
	}
	if next != 60 {
		t.Errorf("%d messages come of 60", next)
	}
}

// A run the store refuses every time while it takes others is let go with a gap.
// Catches a session that waits on one bad write forever.
func TestARunTheStoreRefusesIsAGap(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	r := b.newRun(session, nil, nil)
	r.message(messageBatch(teamChat, "x").Messages[0])
	r.writes = append(r.writes, func(context.Context, *sql.Tx) error { return errors.New("never") })
	if err := b.landRun(b.ctx, r); err != nil {
		t.Fatal(err)
	}
	words := b.words(session)
	if len(words) != 1 || words[0].Extra["cause"] != "intake" || jsonOf(t, words[0].Extra["chats"]) != `["-4001"]` || len(b.says(session).Messages) != 0 {
		t.Errorf("said %+v", words)
	}
}

// A run whose write landed, and was answered by a line that died, is written: it is in the
// store once, and no gap says it is lost. Catches a gap for a message that is there.
func TestARunThatLandedIsNotSaidToBeLost(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	said := message(b.withFile(5, inTeam(), 4, "new"))
	users, chats := everybody()
	r := b.newRun(session, users, chats)
	if err := errors.Join(b.meetAll(b.ctx, session, users, chats), b.takeOrHold(b.ctx, r, said)); err != nil {
		t.Fatal(err)
	}
	if err := r.write(b.ctx, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.landRun(b.ctx, r); err != nil {
		t.Fatal(err)
	}
	if words, lines := b.words(session), b.says(session).Messages; len(words) != 0 || len(lines) != 1 {
		t.Errorf("it says %+v, and the message %d times", words, len(lines))
	}
}

// A bridge that stops between hearing a message and writing it hears it again when
// it starts, since the session's place in Telegram's updates had not moved. Catches
// a message lost to a crash, end to end.
func TestAMessageHeardAndNotWrittenIsHeardAgain(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	f.push(session.Device, &tg.UpdateNewMessage{Message: b.wrote(1, withBea(), 0, "landed"), Pts: 11, PtsCount: 1})
	eventually(t, "a message lands", func() bool { return len(b.batches(session)) > 0 })
	eventually(t, "its place is kept", func() bool {
		state, _, _ := session.sync.GetState(b.ctx, 0)
		return state.Pts == 11
	})
	if _, err := b.store.DB.Exec(`alter table bridge_stream rename to away`); err != nil {
		t.Fatal(err)
	}
	lost := b.wrote(2, withBea(), 0, "heard twice")
	f.push(session.Device, &tg.UpdateNewMessage{Message: lost, Pts: 12, PtsCount: 1})
	time.Sleep(300 * time.Millisecond)
	when(f, func(req *tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		if req.Pts != 11 {
			return &tg.UpdatesDifferenceEmpty{Date: f.state.Date, Seq: f.state.Seq}, nil
		}
		return &tg.UpdatesDifference{NewMessages: []tg.MessageClass{lost}, Users: []tg.UserClass{bea},
			State: tg.UpdatesState{Pts: 12, Date: f.state.Date, Seq: f.state.Seq}}, nil
	})
	b.restart() // which makes the stream's table again
	session = b.Get(testKey)
	eventually(t, "the message is heard again", func() bool {
		var texts []string
		for _, batch := range b.batches(session) {
			for _, line := range batch.Messages {
				texts = append(texts, line.Content.Text)
			}
		}
		return len(texts) > 0 && texts[0] == "heard twice"
	})
}

// The index forgets a message INDEX_KEPT after it was sent, and no earlier.
// Catches an index that grows for the life of an account.
func TestTheIndexForgets(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	old := b.wrote(1, withBea(), 0, "old")
	old.Date = int(b.now().Add(-INDEX_KEPT - time.Hour).Unix())
	b.hears(session, message(old), message(b.wrote(2, withBea(), 0, "new")))
	ctx, stop := context.WithCancel(b.ctx)
	defer stop()
	go b.sweepIndex(ctx)
	kept := func() (ids []int) {
		rows, err := b.store.DB.Query(`select id from bridge_messages order by id`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var id int
			if err := rows.Scan(&id); err != nil {
				t.Fatal(err)
			}
			ids = append(ids, id)
		}
		return ids
	}
	eventually(t, "the old one is forgotten", func() bool { return fmt.Sprint(kept()) == "[2]" })
}

// A name no store takes is one it can: a NUL is left out, and what is no UTF-8 replaced.
// Catches a session stopped for good by one person's name.
func TestANameNoStoreTakesStopsNobody(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	ctx, cancel := context.WithTimeout(b.ctx, 10*time.Second)
	defer cancel()
	odd, group := *bea, *team
	odd.FirstName, odd.Username, group.Title = "Be\x00a\xff", "be\x00a", "Te\x00am\xff"
	file := b.withFile(2, inTeam(), 4, "new")
	file.Media.(*tg.MessageMediaDocument).Document.(*tg.Document).Attributes = []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: "pl\x00an\xff.pdf"}}
	if err := b.intake(ctx, session, &tg.Updates{
		Updates: []tg.UpdateClass{message(b.wrote(1, inTeam(), bea.ID, "h\x00i")), message(file)},
		Users:   []tg.UserClass{&odd}, Chats: []tg.ChatClass{&group},
	}); err != nil {
		t.Fatalf("the update is not taken: %v", err)
	}
	said := b.says(session)
	if len(said.Messages) != 2 || said.Messages[0].SenderName != "Bea\uFFFD Ruiz" || said.Messages[0].ConversationName != "Team\uFFFD" ||
		said.Messages[1].Content.File == nil || said.Messages[1].Content.File.Name != "plan\uFFFD.pdf" {
		t.Errorf("they say %s", jsonOf(t, said))
	}
	if known, _, _ := session.peers.get(b.ctx, beaChat); known.name != "Bea\uFFFD Ruiz" || known.username != "bea" {
		t.Errorf("Bea is kept as %+v", known)
	}
}

// Telegram marks some edits hidden, and one of a message's own words is told all the
// same. Catches a bot's answer left at its first line.
func TestAHiddenEditOfTheWordsIsTold(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.hears(session, message(b.wrote(5, inTeam(), bot.ID, "Thinking")))
	b.says(session)
	edit := func(words string) tg.UpdateClass {
		msg := b.wrote(5, inTeam(), bot.ID, words)
		msg.SetEditDate(b.date())
		msg.EditHide = true
		return &tg.UpdateEditMessage{Message: msg}
	}
	b.hears(session, edit("Thinking"), edit("It is four"), edit("It is four"))
	if said := b.says(session); len(said.Edits) != 1 || said.Edits[0].Text != "It is four" {
		t.Errorf("it says %s", jsonOf(t, said))
	}
}
