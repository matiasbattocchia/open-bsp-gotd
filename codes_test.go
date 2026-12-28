package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// What the chats that hand out codes say in these tests, and who says it.
const (
	codeSaid = "Login code: 12345"
	codeDesk = "Codes Desk"
)

// ofCodes finds one of those chats named, by its address or in a message's id: the test's
// own account, 777000111, begins as one of them does.
var ofCodes = regexp.MustCompile(`\b(777000|333000|42777|489000)\b|` + codeSaid + `|` + codeDesk)

// desk is whom one of those chats is with, or bea for hers.
func desk(chat string) *tg.User {
	if chat == beaChat {
		her := *bea
		return &her
	}
	id, _ := strconv.ParseInt(chat, 10, 64)
	return &tg.User{ID: id, AccessHash: 9, FirstName: codeDesk, Username: "codes", Contact: true, Photo: &tg.UserProfilePhoto{PhotoID: 5, DCID: 2}}
}

func atDesk(chat string) tg.PeerClass { return &tg.PeerUser{UserID: desk(chat).ID} }

// withDesks is everybody, and all of those the chats are with.
func withDesks() ([]tg.UserClass, []tg.ChatClass) {
	heard.keeps(codeDesk)
	users, chats := everybody()
	for _, chat := range codeChats {
		users = append(users, desk(chat))
	}
	return users, chats
}

// quietOf fails when anything the session's stream holds is of such a chat, and drains it.
func (b *bridge) quietOf(session *Session, what string) {
	b.t.Helper()
	for _, item := range b.items(session) {
		if ofCodes.Match(item.Body) {
			b.t.Errorf("%s: the stream says %s", what, item.Body)
		}
	}
	b.drain(session)
}

// Nothing that happens in a chat where Telegram hands out codes leaves the bridge, whatever
// the rule says of it, though the same leaves it of any other chat. Nothing is asked of
// Telegram for it, and nothing kept but its messages' numbers. Catches a login code in a
// consumer's inbox, by each update there is.
func TestNothingLeavesAChatThatHandsOutCodes(t *testing.T) {
	when := tg.Poll{ID: 77, Question: tg.TextWithEntities{Text: "When?"}, Answers: []tg.PollAnswerClass{
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Mon"}, Option: []byte{0}},
	}}
	ways := []struct {
		name string
		of   func(b *bridge, chat string) []tg.UpdateClass
	}{
		{"a message", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{message(b.wrote(5, atDesk(chat), 0, codeSaid))}
		}},
		{"what the account writes there", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{message(b.wrote(6, atDesk(chat), testUser, codeSaid))}
		}},
		{"a file", func(b *bridge, chat string) []tg.UpdateClass {
			msg := b.withFile(7, atDesk(chat), 4, "new")
			msg.FromID = nil
			return []tg.UpdateClass{message(msg)}
		}},
		{"an edit", func(b *bridge, chat string) []tg.UpdateClass {
			msg := b.wrote(5, atDesk(chat), 0, codeSaid+" again")
			msg.SetEditDate(b.date())
			return []tg.UpdateClass{&tg.UpdateEditMessage{Message: msg}}
		}},
		{"a line about the chat", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{message(&tg.MessageService{ID: 8, PeerID: atDesk(chat), Date: b.date(), Action: &tg.MessageActionSetMessagesTTL{Period: 60}})}
		}},
		{"a reaction", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{b.reactedBy(atDesk(chat), 5, map[int64][]string{testUser: {"👍"}})}
		}},
		{"a read by the account", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateReadHistoryInbox{Peer: atDesk(chat), MaxID: 5}}
		}},
		{"a read by the other side", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateReadHistoryOutbox{Peer: atDesk(chat), MaxID: 6}}
		}},
		{"typing", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateUserTyping{UserID: desk(chat).ID, Action: &tg.SendMessageTypingAction{}}}
		}},
		{"a mute", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateNotifySettings{Peer: &tg.NotifyPeer{Peer: atDesk(chat)}, NotifySettings: muteUntil(MUTED_FOREVER)}}
		}},
		{"an archive", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateFolderPeers{FolderPeers: []tg.FolderPeer{{Peer: atDesk(chat), FolderID: 1}}}}
		}},
		{"a pin", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateDialogPinned{Pinned: true, Peer: &tg.DialogPeer{Peer: atDesk(chat)}}}
		}},
		{"a mark of unread", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateDialogUnreadMark{Unread: true, Peer: &tg.DialogPeer{Peer: atDesk(chat)}}}
		}},
		{"a block", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdatePeerBlocked{Blocked: true, PeerID: atDesk(chat)}}
		}},
		{"a name", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateUserName{UserID: desk(chat).ID, FirstName: codeDesk + " 2"}}
		}},
		// and what comes with the number of a message, or of a poll, and no chat
		{"a voice note", func(b *bridge, chat string) []tg.UpdateClass {
			voice, media := b.wrote(9, atDesk(chat), 0, ""), &tg.MessageMediaDocument{}
			media.SetDocument(&tg.Document{ID: 32, MimeType: "audio/ogg", Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeAudio{Voice: true}}})
			voice.SetMedia(media)
			return []tg.UpdateClass{message(voice)}
		}},
		{"a voice note heard", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateReadMessagesContents{Messages: []int{9}}}
		}},
		{"a poll", func(b *bridge, chat string) []tg.UpdateClass {
			asked := b.wrote(10, atDesk(chat), 0, "")
			asked.SetMedia(&tg.MessageMediaPoll{Poll: when})
			return []tg.UpdateClass{message(asked)}
		}},
		{"a poll's count", func(b *bridge, chat string) []tg.UpdateClass {
			counted := &tg.UpdateMessagePoll{PollID: when.ID}
			counted.SetPoll(when)
			counted.Results.SetResults([]tg.PollAnswerVoters{{Option: []byte{0}, Voters: 3}})
			return []tg.UpdateClass{counted}
		}},
		{"a delete", func(b *bridge, chat string) []tg.UpdateClass {
			return []tg.UpdateClass{&tg.UpdateDeleteMessages{Messages: []int{5}}}
		}},
	}
	for _, rule := range []string{
		``,
		`{"revision":"r1","mode":"all"}`,
		`{"revision":"r1","mode":"none","watch":["777000","333000","42777","489000","5001"]}`,
	} {
		for _, chat := range append(slices.Clone(codeChats), beaChat) {
			b := newBridge(t)
			session, f := b.talking("acme")
			if rule != "" {
				b.rule(session, rule)
			}
			f.calls = nil
			users, chats := withDesks()
			for _, way := range ways {
				b.names(session, users, chats, way.of(b, chat)...)
				items := b.items(session)
				b.drain(session)
				switch {
				case chat != beaChat && len(items) > 0:
					t.Errorf("rule %q, %s in %s left the bridge: %s", rule, way.name, chat, jsonOf(t, items))
				case chat == beaChat && len(items) == 0:
					t.Errorf("rule %q, %s in bea's chat says nothing: it proves nothing of the others", rule, way.name)
				}
			}
			if chat == beaChat {
				continue
			}
			if len(f.calls) != 0 || len(session.people.waiting) != 0 {
				t.Errorf("Telegram was asked %v for %s, and is to be for %v", f.calls, chat, session.people.waiting)
			}
			for _, table := range []string{"bridge_chats", "bridge_reactions", "bridge_chat_state", "bridge_profiles", "bridge_stream_media", "bridge_held"} {
				var n int
				if err := b.store.DB.QueryRow(`select count(*) from ` + table).Scan(&n); err != nil || n != 0 {
					t.Errorf("%s keeps %d rows of %s (%v)", table, n, chat, err)
				}
			}
			var told int
			if err := b.store.DB.QueryRow(`select count(*) from bridge_messages where said or medium <> '' or choices <> '' or words <> ''`).Scan(&told); err != nil || told != 0 {
				t.Errorf("more than their numbers is kept of %d messages of %s (%v)", told, chat, err)
			}
		}
	}
}

// Whoever such a chat is with is on no contacts line, though they are met where the rule
// admits them, and in no answer of the address book. Catches the chat known by its person.
func TestWhoHandsOutCodesIsNoContact(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	users, chats := withDesks()
	var said []tg.UpdateClass
	for i, chat := range codeChats {
		said = append(said, message(b.wrote(20+i, inTeam(), desk(chat).ID, "in the group")))
	}
	b.names(session, users, chats, append(said, message(b.wrote(30, inTeam(), bea.ID, "and her")))...)
	if got, want := jsonOf(t, b.says(session).Contacts), `[{"address":"5001","extra":{"name":"Bea Ruiz","username":"bea"}}]`; got != want {
		t.Errorf("met\n%s\nnot\n%s", got, want)
	}
	when(f, func(*tg.ContactsGetContactsRequest) (bin.Encoder, error) {
		book := []tg.UserClass{&tg.User{ID: 1, AccessHash: 1, FirstName: "Codes", LastName: "of dress", Contact: true}}
		for _, chat := range codeChats {
			book = append(book, desk(chat))
		}
		return &tg.ContactsContacts{Users: book}, nil
	})
	if code, body := b.read("/contacts?q=codes"); code != 200 || body != `{"contacts":[{"address":"1","name":"Codes of dress"}]}` {
		t.Errorf("the book answers %d %s", code, body)
	}
}

// A consumer that asks for such a chat, or for whom it is with, is told the account knows no
// such one, by id, handle or number, and Telegram is asked nothing of it. Catches the codes
// read from the API with a rule or without.
func TestAChatThatHandsOutCodesIsUnknown(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	users, chats := withDesks()
	b.names(session, users, chats)
	if err := session.peers.meet(b.ctx, users, chats); err != nil {
		t.Fatal(err)
	}
	b.rule(session, `{"revision":"r1","mode":"all","watch":["777000","333000","42777","489000"]}`)
	at := codeChats[0]
	when(f, func(*tg.ContactsResolveUsernameRequest) (bin.Encoder, error) {
		return &tg.ContactsResolvedPeer{Peer: atDesk(at), Users: users}, nil
	})
	when(f, func(*tg.ContactsResolvePhoneRequest) (bin.Encoder, error) {
		return &tg.ContactsResolvedPeer{Peer: atDesk(at), Users: users}, nil
	})
	for _, at = range codeChats {
		for i, named := range []string{at, "@codes" + at, "%2B" + at} {
			f.calls = nil
			for path, want := range map[string]string{
				"GET /chats/" + named:                  "unknown_chat",
				"GET /chats/" + named + "/messages":    "unknown_chat",
				"GET /chats/" + named + "/members":     "unknown_chat",
				"GET /chats/" + named + "/picture":     "unknown_chat",
				"POST /chats/" + named + "/history":    "unknown_chat",
				"GET /people/" + named:                 "unknown_peer",
				"GET /people/" + named + "/picture":    "unknown_peer",
				"POST /chats/" + teamChat + "/members": "unmet",
			} {
				method, path, _ := strings.Cut(path, " ")
				body := ""
				if method == "POST" {
					body = fmt.Sprintf(`{"count":5,"members":[%q]}`, strings.Replace(named, "%2B", "+", 1))
				}
				code, answer := b.writes(method, path, body)
				if want == "unmet" { // a write names whom it does not do, and why
					if code < 400 || f.count("messages.addChatUser") != 0 {
						t.Errorf("%s is seated: %d %s", named, code, answer)
					}
				} else if code != http.StatusNotFound || !strings.Contains(answer, want) {
					t.Errorf("%s %s answers %d %s", method, path, code, answer)
				}
				if strings.Contains(answer, codeDesk) {
					t.Errorf("%s %s tells whose it is: %s", method, path, answer)
				}
			}
			if asked := min(i, 1); len(f.calls) != asked {
				t.Errorf("Telegram was asked %v of %s", f.calls, named)
			}
		}
	}
	b.quietOf(session, "the asking")
	if code, body := b.read("/chats/" + beaChat); code != 200 {
		t.Errorf("bea's chat is %d %s", code, body)
	}
}

// The chat list has no such chat, though Telegram lists it, and though an earlier version
// kept what it knew of it. Catches a consumer that finds it there, and its last activity.
func TestNoChatThatHandsOutCodesIsListed(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	f.lists(b)
	users, chats := withDesks()
	when(f, func(req *tg.MessagesGetDialogsRequest) (bin.Encoder, error) {
		if req.FolderID == 1 || req.OffsetID != 0 {
			return &tg.MessagesDialogs{}, nil
		}
		listed := &tg.MessagesDialogs{Users: users, Chats: chats}
		for i, chat := range append(slices.Clone(codeChats), beaChat) {
			listed.Dialogs = append(listed.Dialogs, &tg.Dialog{Peer: atDesk(chat), TopMessage: 50 + i})
			listed.Messages = append(listed.Messages, b.wrote(50+i, atDesk(chat), 0, codeSaid))
		}
		return listed, nil
	})
	for _, chat := range codeChats {
		if _, err := b.store.DB.Exec(`insert into bridge_chat_state (session, chat, state) values ($1, $2, '{"title":"`+codeDesk+`"}')`, session.key().String(), chat); err != nil {
			t.Fatal(err)
		}
	}
	if code, body := b.read("/chats"); code != 200 || ofCodes.MatchString(body) || !strings.Contains(body, `"address":"5001"`) {
		t.Errorf("the list is %d %s", code, body)
	}
	b.quietOf(session, "the listing")
}

// What was missed of such a chat is not read, a request for its past that an earlier version
// took ends with nothing served, and no gap names it. Catches the codes that come by the
// ways that go around what Telegram pushes.
func TestThePastOfAChatThatHandsOutCodesStays(t *testing.T) {
	for _, chat := range codeChats {
		b := newBridge(t)
		session, f := b.talking("acme")
		users, chats := withDesks()
		if err := session.peers.meet(b.ctx, users, chats); err != nil {
			t.Fatal(err)
		}
		when(f, func(*tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
			return &tg.MessagesChannelMessages{Count: 1, Messages: []tg.MessageClass{b.wrote(5, atDesk(chat), 0, codeSaid)}, Users: users, Chats: chats}, nil
		})
		f.readsTo(0)
		b.owes(session, readBack{chat: chat, since: b.now().Add(-time.Hour)})
		if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err != nil {
			t.Fatal(err)
		}
		if owed := b.owed(session); len(owed) != 0 {
			t.Errorf("%+v is still owed", owed)
		}
		b.quietOf(session, "what was read back")

		if code, _, why := b.asksHistory(beaChat, `{"count":5}`); code != http.StatusAccepted {
			t.Fatalf("a request answers %d %s", code, why)
		}
		if _, err := b.store.DB.Exec(`update bridge_history_requests set chat = $1`, chat); err != nil {
			t.Fatal(err)
		}
		if done := b.ends(session); len(done) != 1 || done[0] != chat+" 0 refused" || len(b.batches(session)) != 0 {
			t.Errorf("the request ended %v, with %s", done, jsonOf(t, b.batches(session)))
		}
		if n := f.count("messages.getHistory"); n != 0 {
			t.Errorf("the past of %s was read %d times", chat, n)
		}
		b.drain(session)

		r := b.newRun(session, nil, nil)
		r.message(messageBatch(chat, "x").Messages[0])
		r.message(messageBatch(teamChat, "y").Messages[0])
		r.writes = append(r.writes, func(context.Context, *sql.Tx) error { return errors.New("never") })
		if err := b.landRun(b.ctx, r); err != nil {
			t.Fatal(err)
		}
		if words := b.words(session); len(words) != 1 || jsonOf(t, words[0].Extra["chats"]) != `["-4001"]` {
			t.Errorf("a gap says %s", jsonOf(t, words))
		}
	}
}

// Nothing is sent to such a chat, and no message of one is forwarded or quoted elsewhere,
// under its own id or with its number under another chat's, whatever Telegram would do.
// Catches a consumer that has the code sent to where it reads.
func TestNoCodeIsForwardedOrQuoted(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	users, chats := withDesks()
	for i, chat := range codeChats {
		b.names(session, users, chats, message(b.wrote(33+i, atDesk(chat), 0, codeSaid)))
	}
	if err := session.peers.meet(b.ctx, users, chats); err != nil {
		t.Fatal(err)
	}
	f.takes(b, 70)
	f.calls = nil
	for i, chat := range codeChats {
		if refused := b.dispatch(session, "", saying(chat, text("hello"))); refused.code != 404 || refused.Code != "unknown_peer" {
			t.Errorf("a message to %s answered %d %s", chat, refused.code, refused.raw)
		}
		for _, from := range []string{chat, beaChat, teamChat, testAddress} {
			named := external(from, 33+i)
			refused := b.dispatch(session, "", saying(teamChat, fmt.Sprintf(`{"type":"text","forwarded":true,"re_message_id":%q}`, named)))
			if refused.code != 404 || refused.Code != "unknown_peer" || len(f.calls) != 0 {
				t.Errorf("a forward of %s answered %d %s, by the calls %v", named, refused.code, refused.raw, f.calls)
			}
			answered := b.dispatch(session, "", saying(teamChat, fmt.Sprintf(`{"type":"text","text":"so","re_message_id":%q,"quote":{"text":"12345","offset":12}}`, named)))
			if req := last[*tg.MessagesSendMessageRequest](f); answered.code != 200 || req.ReplyTo != nil || !slices.Equal(answered.LeftOut, []string{"re_message_id"}) {
				t.Errorf("an answer to %s went out as %+v, and answered %d %s", named, req, answered.code, answered.raw)
			}
			f.calls = nil
		}
	}
	// a large group's messages have numbers of their own
	if sent := b.dispatch(session, "", saying(teamChat, fmt.Sprintf(`{"type":"text","forwarded":true,"re_message_id":%q}`, external(forumChat, 33)))); sent.code != 200 {
		t.Errorf("a forward out of the forum answered %d %s", sent.code, sent.raw)
	}
}

// A message read by its number is the chat's it is asked of, or none: Telegram answers for a
// number of the account's own whatever chat's message has it. Catches a code read as what
// bea wrote.
func TestAMessageReadIsTheChatsItIsAskedOf(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	when(f, func(req *tg.MessagesGetMessagesRequest) (bin.Encoder, error) {
		users, chats := withDesks()
		return &tg.MessagesMessages{Messages: []tg.MessageClass{b.wrote(5, atDesk("777000"), 0, codeSaid)}, Users: users, Chats: chats}, nil
	})
	if found, err := b.newRun(session, nil, nil).messageAt(b.ctx, messageKey{beaChat, 5}); !errors.Is(err, errNoMessage) {
		t.Errorf("bea's message 5 is %v (%v)", found, err)
	}
}

// What an earlier version left for a consumer to read is rid of such chats as the bridge
// starts: a batch of them alone goes, one that has others' lines keeps those as they were,
// and a gap names them no more. Their files are not served either. Catches the codes that
// were waiting while the bridge was upgraded.
func TestWhatWasOwedOfAChatThatHandsOutCodesIsDropped(t *testing.T) {
	for _, chat := range codeChats {
		b := newBridge(t)
		session, _ := b.talking("acme")
		key := session.key().String()
		file := func(id, of string) StreamMedium {
			return StreamMedium{ID: id, MimeType: "application/pdf", Source: mediumSource{Kind: "document", ID: 31, Chat: of, Message: 5}}
		}
		b.deliver(session, messageBatch(chat, "alone"), file("theirs", chat))
		b.deliver(session, messageBatch(chat, "their picture"), StreamMedium{ID: "face", Source: mediumSource{Kind: "profile", ID: 5, Peer: chat}})
		mixed := messageBatch(chat, "beside")
		others := messageBatch(teamChat, "the team's").Messages[0]
		others.Content.ForwardedFrom = &ForwardedFrom{Name: "Telegram", Address: chat} // forwarded by whoever got it
		mixed.Messages = append(mixed.Messages, others)
		in := chat
		mixed.Edits = []WebhookEdit{{ConversationAddress: chat, OriginalMessageID: "x"}}
		mixed.Revokes = []WebhookRevoke{{ConversationAddress: &in, OriginalMessageID: "x"}, {OriginalMessageID: "nobody can tell whose"}}
		mixed.Rooms = []WebhookRoom{{Address: chat}}
		mixed.Contacts = []WebhookContact{{Address: chat}, {Address: beaChat}}
		mixed.ChatSeen = []ChatSeen{{Address: chat}}
		b.deliver(session, mixed, file("ours", teamChat))
		lost, err := b.stream.wordEntry(keyWord(key, "", "gap", map[string]any{"cause": "expired", "count": 2, "chats": []string{chat, teamChat}}))
		if err == nil {
			err = b.stream.Append(b.ctx, session, []streamEntry{lost})
		}
		if err != nil {
			t.Fatal(err)
		}
		before := b.items(session)

		b.restart()
		session = b.Get(testKey)
		after := b.items(session) // and after them that the session is connected
		if len(before) != 4 || len(after) < 2 || after[0].Cursor != before[2].Cursor || after[1].Cursor != before[3].Cursor {
			t.Fatalf("of %d items %s are left", len(before), jsonOf(t, after))
		}
		var kept WebhookBatch
		decode(t, after[0].Body, &kept)
		want := WebhookBatch{
			Session: key, OrganizationAddress: testAddress, Messages: []WebhookMessage{others},
			Revokes: []WebhookRevoke{{OriginalMessageID: "nobody can tell whose"}}, Contacts: []WebhookContact{{Address: beaChat}},
		}
		if got := jsonOf(t, kept); got != jsonOf(t, want) {
			t.Errorf("the batch is\n%s\nnot\n%s", got, jsonOf(t, want))
		}
		if words := b.words(session); jsonOf(t, words[0].Extra) != `{"cause":"expired","chats":["-4001"],"count":2}` {
			t.Errorf("the gap says %s", jsonOf(t, words))
		}
		for id, served := range map[string]bool{"theirs": false, "face": false, "ours": true} {
			if medium, err := b.stream.Medium(b.ctx, key, id); err != nil || (medium != nil) != served {
				t.Errorf("the medium %s is %+v (%v)", id, medium, err)
			}
		}
		b.restart() // which finds nothing more to do
		if again := b.items(b.Get(testKey)); jsonOf(t, again[:2]) != jsonOf(t, after[:2]) {
			t.Errorf("a second start left %s", jsonOf(t, again))
		}
	}
}

// The log says nothing of such a chat, at DEBUG either. Catches it named by its verdict, or
// by a refusal.
func TestTheLogDoesNotNameAChatThatHandsOutCodes(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	var kept bytes.Buffer
	b.log = newLogger(&kept, "DEBUG")
	users, chats := withDesks()
	for _, chat := range codeChats {
		b.names(session, users, chats, message(b.wrote(5, atDesk(chat), 0, codeSaid)), &tg.UpdateDeleteMessages{Messages: []int{5}})
		b.deliver(session, messageBatch(chat, codeSaid))
	}
	if err := b.store.dropCodes(b.ctx); err != nil {
		t.Fatal(err)
	}
	if ofCodes.Match(kept.Bytes()) {
		t.Errorf("the log says %s", kept.String())
	}
	b.quietOf(session, "after the drop")
}

// A code somebody forwards is a message of theirs, and goes out as any other does, with the
// name of who wrote it. A rule may name such a chat, on either list. Catches a refusal that
// reaches further than the chat.
func TestWhatIsForwardedOutOfAChatThatHandsOutCodesIsTheirs(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	for _, rule := range []string{
		`{"revision":"r1","mode":"all","ignore":["777000","333000","42777","489000"]}`,
		`{"revision":"r2","mode":"all","watch":["777000","333000","42777","489000"]}`,
	} {
		if code, body := b.writes("PUT", "/filter", rule); code != 200 {
			t.Errorf("the rule %s answers %d %s", rule, code, body)
		}
	}
	msg := b.wrote(5, withBea(), testUser, codeSaid)
	from := tg.MessageFwdHeader{Date: b.date()}
	from.SetFromID(atDesk("777000"))
	msg.SetFwdFrom(from)
	users, chats := withDesks()
	b.names(session, users, chats, message(msg))
	said := b.says(session).Messages
	if len(said) != 1 || said[0].Content.Text != codeSaid || said[0].Content.ForwardedFrom == nil || said[0].Content.ForwardedFrom.Name != codeDesk {
		t.Errorf("it said %s", jsonOf(t, said))
	}
}
