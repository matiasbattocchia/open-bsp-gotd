package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/proto"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// read is a GET under the session's path: its status and its body.
func (b *bridge) read(path string) (int, string) {
	b.t.Helper()
	resp, body := b.request("GET", "/sessions/"+testKey.String()+path, "")
	return resp.StatusCode, strings.TrimSpace(string(body))
}

// goesBy makes the fake know bea by her handle and her number, and nobody else.
func (f *fakeTelegram) goesBy() {
	users, _ := everybody()
	when(f, func(req *tg.ContactsResolveUsernameRequest) (bin.Encoder, error) {
		if req.Username != "bea" {
			return nil, tgerr.New(400, "USERNAME_NOT_OCCUPIED")
		}
		return &tg.ContactsResolvedPeer{Peer: withBea(), Users: users}, nil
	})
	when(f, func(req *tg.ContactsResolvePhoneRequest) (bin.Encoder, error) {
		if req.Phone != "5491100000200" {
			return nil, tgerr.New(400, "PHONE_NOT_OCCUPIED")
		}
		return &tg.ContactsResolvedPeer{Peer: withBea(), Users: users}, nil
	})
}

// A person is found by id, handle or number, asked of Telegram once, and their
// profile read afresh goes out on the contacts feed too; the account's own does
// not. A number with no account is an answer, a handle or an id nobody has is not.
// Catches a consumer told that a number it cannot reach does not exist, and the
// other way round.
func TestAPersonIsReadByIdHandleOrNumber(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.goesBy()
	when(f, func(req *tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		user, about := *bea, "tea"
		if _, self := req.ID.(*tg.InputUserSelf); self {
			user, about = *me, "me"
		}
		return &tg.UsersUserFull{FullUser: tg.UserFull{ID: user.ID, About: about}, Users: []tg.UserClass{&user}}, nil
	})
	for _, who := range []string{"5001", "@Bea", "%2B5491100000200", "@bea"} {
		code, body := b.read("/people/" + who)
		if code != 200 || !strings.HasPrefix(body, `{"address":"5001","on_platform":true,"name":"Bea Ruiz","username":"bea","profile":{"about":"tea"`) {
			t.Errorf("%s is %d %s", who, code, body)
		}
	}
	if n := f.count("contacts.resolveUsername"); n != 1 {
		t.Errorf("a handle was asked for %d times", n)
	}
	if posted := b.says(session).Contacts; len(posted) != 4 || posted[0].Address != "5001" || posted[0].Extra["profile"] == nil {
		t.Errorf("the feed says %s", jsonOf(t, posted))
	}
	for _, who := range []string{"self", testAddress} {
		if code, body := b.read("/people/" + who); code != 200 || !strings.Contains(body, `"address":"777000111"`) || !strings.Contains(body, `"about":"me"`) {
			t.Errorf("%s is %d %s", who, code, body)
		}
	}
	if items := b.items(session); len(items) != 0 {
		t.Errorf("the account's own profile left %d items", len(items))
	}
	if code, body := b.read("/people/%2B15550001"); code != 200 || body != `{"address":"15550001","on_platform":false,"name":null,"username":null,"profile":null}` {
		t.Errorf("a number with no account is %d %s", code, body)
	}
	for who, want := range map[string]int{"@nobody": 404, "999": 404, "-4001": 400, "Bea": 400} {
		if code, body := b.read("/people/" + who); code != want {
			t.Errorf("%s is %d %s", who, code, body)
		}
	}
}

// A person's picture is its bytes and its id, or none. Catches the picture of
// somebody who took it down.
func TestAPictureIsItsBytes(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	when(f, func(req *tg.UsersGetUsersRequest) (bin.Encoder, error) {
		user := *bea
		if req.ID[0].(*tg.InputUser).UserID == carl.ID {
			user = *carl
		}
		return &tg.UserClassVector{Elems: []tg.UserClass{&user}}, nil
	})
	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		at := req.Location.(*tg.InputPeerPhotoFileLocation)
		return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: fmt.Append(nil, at.PhotoID, at.Big)}, nil
	})
	resp, body := b.request("GET", "/sessions/"+testKey.String()+"/people/5002/picture?size=large", "")
	if resp.StatusCode != 200 || string(body) != "99 true" || resp.Header.Get("Picture-Id") != "99" || resp.Header.Get("Content-Type") != "image/jpeg" {
		t.Errorf("a picture is %d %s %v", resp.StatusCode, body, resp.Header)
	}
	if code, body := b.read("/people/5001/picture"); code != 404 || !strings.Contains(body, "no_picture") {
		t.Errorf("no picture is %d %s", code, body)
	}
	if code, _ := b.read("/people/5002/picture?size=huge"); code != 400 {
		t.Errorf("a size of no kind is %d", code)
	}
}

// A chat's picture is a person's way: its bytes, by the id Telegram gives now, and
// no_picture for a chat without one. Catches a picture asked for by the id once kept, and
// a chat the account is out of taken for one with no picture.
func TestAChatsPictureIsItsBytes(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	withPicture := *team
	withPicture.Photo = &tg.ChatPhoto{PhotoID: 77, DCID: 2}
	var group tg.ChatClass = &withPicture
	when(f, func(req *tg.MessagesGetChatsRequest) (bin.Encoder, error) {
		if !slices.Equal(req.ID, []int64{team.ID}) {
			t.Errorf("Telegram is asked for %v", req.ID)
		}
		return &tg.MessagesChats{Chats: []tg.ChatClass{group}}, nil
	})
	when(f, func(req *tg.ChannelsGetChannelsRequest) (bin.Encoder, error) {
		_, chats := everybody()
		if req.ID[0].(*tg.InputChannel).ChannelID == news.ID {
			return &tg.MessagesChats{Chats: chats[2:]}, nil
		}
		return &tg.MessagesChats{Chats: chats[1:2]}, nil
	})
	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		at, of := req.Location.(*tg.InputPeerPhotoFileLocation), ""
		switch peer := at.Peer.(type) {
		case *tg.InputPeerChat:
			of = fmt.Sprint("group ", peer.ChatID)
		case *tg.InputPeerChannel:
			of = fmt.Sprint("channel ", peer.ChannelID, " ", peer.AccessHash)
		}
		return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: fmt.Append(nil, of, ": ", at.PhotoID, " ", at.Big)}, nil
	})
	for path, want := range map[string][2]string{
		"-4001/picture":                   {"group 4001: 77 false", "77"},
		"-4001/picture?size=small":        {"group 4001: 77 false", "77"},
		forumChat + "/picture?size=large": {"channel 7001 71: 78 true", "78"},
	} {
		resp, body := b.request("GET", "/sessions/"+testKey.String()+"/chats/"+path, "")
		if resp.StatusCode != 200 || string(body) != want[0] || resp.Header.Get("Picture-Id") != want[1] || resp.Header.Get("Content-Type") != "image/jpeg" {
			t.Errorf("%s is %d %s %v", path, resp.StatusCode, body, resp.Header)
		}
	}
	asked := f.count("messages.getChats")
	for path, want := range map[string]string{
		newsChat + "/picture":     `404 "code":"no_picture"`,
		"-4999/picture":           `404 "code":"unknown_chat"`,
		"5002/picture":            `422 "code":"invalid"`,
		"-4001/picture?size=huge": `400 `,
	} {
		code, body := b.read("/chats/" + path)
		if status, says, _ := strings.Cut(want, " "); fmt.Sprint(code) != status || !strings.Contains(body, says) {
			t.Errorf("%s is %d %s, not %s", path, code, body, want)
		}
	}
	if n := f.count("messages.getChats"); n != asked {
		t.Errorf("Telegram was asked %d times for what is refused before it", n-asked)
	}
	group = &tg.ChatForbidden{ID: team.ID, Title: team.Title}
	if code, body := b.read("/chats/-4001/picture"); code != 404 || !strings.Contains(body, "unknown_chat") {
		t.Errorf("a group the account is out of is %d %s", code, body)
	}
}

// A chat's picture_id is the picture it has as of the last that named it: another one, one
// taken off, and what says nothing of it. Catches a consumer that never fetches the new
// picture, or takes a glimpse of a chat for its picture being taken off.
func TestAChatsPictureIDMovesWithIt(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.met(session)
	has := func(want string) {
		t.Helper()
		if code, body := b.read("/chats/" + forumChat); code != 200 || strings.Contains(body, "picture_id") != (want != "") || !strings.Contains(body, want) {
			t.Errorf("the chat is %d %s, not with %s", code, body, want)
		}
	}
	id := 40
	says := func(photo tg.ChatPhotoClass, glimpse bool, action tg.MessageActionClass) {
		t.Helper()
		id++
		now := *forum
		now.Photo, now.Min = photo, glimpse
		users, _ := everybody()
		msg := &tg.MessageService{ID: id, PeerID: &tg.PeerChannel{ChannelID: forum.ID}, Date: b.date(), Action: action}
		msg.SetFromID(&tg.PeerUser{UserID: bea.ID})
		b.names(session, users, []tg.ChatClass{&now}, &tg.UpdateNewChannelMessage{Message: msg, Pts: id, PtsCount: 1})
	}
	has("")
	says(&tg.ChatPhoto{PhotoID: 79}, false, &tg.MessageActionChatEditPhoto{Photo: &tg.PhotoEmpty{}})
	has(`"picture_id":"79"`)
	says(&tg.ChatPhotoEmpty{}, true, &tg.MessageActionPinMessage{})
	has(`"picture_id":"79"`)
	says(&tg.ChatPhotoEmpty{}, false, &tg.MessageActionChatDeletePhoto{})
	has(`"picture_id":""`)
}

// The address book is searched by any words of a name, accents aside, or by the
// digits of a number, which the answer does not carry, or by a public handle; it is read
// once in a while, and again after a write. Catches a lookup that dumps the book, or leaks
// it, and somebody known by their handle whom nobody finds.
func TestTheAddressBookIsSearched(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	when(f, func(*tg.ContactsGetContactsRequest) (bin.Encoder, error) {
		return &tg.ContactsContacts{Users: []tg.UserClass{
			&tg.User{ID: 1, AccessHash: 1, FirstName: "José", LastName: "de la Peña", Contact: true, Phone: "5491100000200"},
			&tg.User{ID: 2, AccessHash: 1, FirstName: "Josefina", Contact: true, Phone: "15550001"},
			&tg.User{ID: 3, AccessHash: 1, FirstName: "Bea", Username: "bruiz99", Contact: true},
		}}, nil
	})
	for query, want := range map[string]string{
		"jose":        `{"contacts":[{"address":"2","name":"Josefina"},{"address":"1","name":"José de la Peña"}]}`,
		"pena+JOSE":   `{"contacts":[{"address":"1","name":"José de la Peña"}]}`,
		"%2B1+555-00": `{"contacts":[{"address":"2","name":"Josefina"}]}`,
		"nobody":      `{"contacts":[]}`,
		"@BRuiz":      `{"contacts":[{"address":"3","name":"Bea","username":"bruiz99"}]}`,
		"bruiz99":     `{"contacts":[{"address":"3","name":"Bea","username":"bruiz99"}]}`,
		"@jose":       `{"contacts":[]}`,
	} {
		if code, body := b.read("/contacts?q=" + query); code != 200 || body != want {
			t.Errorf("%s is %d %s", query, code, body)
		}
	}
	if n := f.count("contacts.getContacts"); n != 1 {
		t.Errorf("the book was read %d times", n)
	}
	if code, body := b.read("/contacts?q=+"); code != 422 {
		t.Errorf("no query is %d %s", code, body)
	}
	session.book.forget()
	b.read("/contacts?q=bea")
	if n := f.count("contacts.getContacts"); n != 2 {
		t.Errorf("after a write the book was read %d times", n)
	}
}

// lists makes the fake's chat list everybody's chats, news left out.
func (f *fakeTelegram) lists(b *bridge) {
	users, chats := everybody()
	when(f, func(*tg.AccountGetNotifySettingsRequest) (bin.Encoder, error) { return &tg.PeerNotifySettings{}, nil })
	when(f, func(*tg.MessagesGetDialogFiltersRequest) (bin.Encoder, error) {
		return &tg.MessagesDialogFilters{}, nil
	})
	when(f, func(req *tg.MessagesGetDialogsRequest) (bin.Encoder, error) {
		if req.FolderID == 1 || req.OffsetID != 0 {
			return &tg.MessagesDialogs{}, nil
		}
		muted := &tg.Dialog{Peer: withBea(), TopMessage: 3}
		muted.NotifySettings.SetMuteUntil(MUTED_FOREVER)
		inForumNow := &tg.Dialog{Peer: inForum(), TopMessage: 40}
		inForumNow.SetPts(11)
		return &tg.MessagesDialogs{
			Dialogs: []tg.DialogClass{&tg.Dialog{Peer: inTeam(), TopMessage: 5}, inForumNow, muted},
			Messages: []tg.MessageClass{
				b.wrote(5, inTeam(), bea.ID, "x"), b.wrote(40, inForum(), bea.ID, "x"), b.wrote(3, withBea(), 0, "x"),
			},
			Users: users, Chats: chats,
		}, nil
	})
}

// The chat list is every chat Telegram lists and every other the bridge saw, by
// address, in pages that neither skip nor repeat; a chat on ignore keeps no last
// activity. Catches a chat a consumer can never choose to watch, and the traces of
// one it asked to forget.
func TestTheChatListIsEveryChat(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	f.lists(b)
	b.rule(session, `{"revision":"r1","mode":"all","ignore":["-4001"]}`)
	b.hears(session, message(b.wrote(9, &tg.PeerUser{UserID: carl.ID}, 0, "hi")))
	at := stamp(b.now())
	code, body := b.read("/chats?limit=3")
	want := `{"chats":[{"address":"-1000000007001","kind":"group","name":"Forum","picture_id":"78","admin":false,"announce":false,"muted":false,"archived":false,"last_activity":"` + at + `"},` +
		`{"address":"-4001","kind":"group","name":"Team","picture_id":"","members":4,"admin":false,"announce":false,"muted":false,"archived":false},` +
		`{"address":"5001","kind":"direct","name":"Bea Ruiz","admin":false,"muted":true,"archived":false,"last_activity":"` + at + `"}],"next_cursor":`
	if code != 200 || !strings.HasPrefix(body, want) {
		t.Fatalf("the list is %d\n%s\nnot\n%s", code, body, want)
	}
	var page struct {
		Chats []chatListing `json:"chats"`
		Next  *string       `json:"next_cursor"`
	}
	decode(t, []byte(body), &page)
	b.hears(session, message(b.wrote(41, inForum(), bea.ID, "busy"))) // which moves nobody's place
	code, body = b.read("/chats?limit=3&cursor=" + *page.Next)
	page.Next = nil
	decode(t, []byte(body), &page)
	if code != 200 || len(page.Chats) != 1 || page.Chats[0].Address != "5002" || page.Next != nil {
		t.Errorf("the next page is %d %s", code, body)
	}
	if n := f.count("messages.getDialogs"); n != 2 {
		t.Errorf("the list was read in %d calls", n)
	}
	for chat, want := range map[string]string{
		"-4001":          `{"address":"-4001","kind":"group","name":"Team","members":4,"admin":false,"announce":false,"picture_id":""}`,
		"-1000000007001": `{"address":"-1000000007001","kind":"group","name":"Forum","members":300,"admin":false,"announce":false,"picture_id":"78"}`,
		"-1000000008001": `{"address":"-1000000008001","kind":"channel","name":"News","members":300,"admin":false,"broadcast":true}`,
		"5001":           `{"address":"5001","kind":"direct","name":"Bea Ruiz"}`,
	} {
		if code, body := b.read("/chats/" + chat); code != 200 || body != want {
			t.Errorf("%s is %d %s", chat, code, body)
		}
	}
	if code, body := b.read("/chats/-4999"); code != 404 || !strings.Contains(body, "unknown_chat") {
		t.Errorf("a chat never met is %d %s", code, body)
	}
	if code, body := b.read("/chats/Team"); code != 400 {
		t.Errorf("no address is %d %s", code, body)
	}
}

// Who is in a chat, with their role, when they came and by whom; a large group in
// pages, one that lists less than it counts said to be incomplete, one that hides
// its members said so. Catches somebody taken to have left because the list was cut, and
// one nobody said is a bot, or is not, said to be either.
func TestWhoIsInAChat(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	joined := b.date() - 3600
	users, chats := everybody()
	when(f, func(req *tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
		return &tg.MessagesChatFull{Users: users, Chats: chats, FullChat: &tg.ChatFull{ID: req.ChatID, Participants: &tg.ChatParticipants{
			ChatID: req.ChatID, Participants: []tg.ChatParticipantClass{
				&tg.ChatParticipantCreator{UserID: bea.ID}, &tg.ChatParticipantAdmin{UserID: testUser, InviterID: bea.ID, Date: joined},
				&tg.ChatParticipant{UserID: carl.ID, InviterID: testUser, Date: joined},
				&tg.ChatParticipant{UserID: bot.ID}, &tg.ChatParticipant{UserID: 5999}, // whom the answer does not name
			},
		}}}, nil
	})
	at := stamp(unix(joined))
	code, body := b.read("/chats/-4001/members")
	want := `{"members":[{"address":"5001","name":"Bea Ruiz","bot":false,"role":"creator"},{"address":"777000111","name":"Ana Test","bot":false,"role":"admin","joined_at":"` + at +
		`","invited_by":"5001"},{"address":"5002","name":"Carl","bot":false,"role":"member","joined_at":"` + at + `","invited_by":"777000111"},` +
		`{"address":"5003","name":"Helper","bot":true,"role":"member"},{"address":"5999","role":"member"}],"next_cursor":null,"complete":true,"hidden":false}`
	if code != 200 || body != want {
		t.Errorf("a group's members are %d\n%s\nnot\n%s", code, body, want)
	}

	when(f, func(req *tg.ChannelsGetParticipantsRequest) (bin.Encoder, error) {
		all := []tg.ChannelParticipantClass{
			&tg.ChannelParticipantCreator{UserID: bea.ID}, &tg.ChannelParticipantSelf{UserID: testUser, InviterID: bea.ID, Date: joined},
			&tg.ChannelParticipant{UserID: carl.ID, Date: joined},
		}
		from := min(req.Offset, len(all))
		return &tg.ChannelsChannelParticipants{Count: 3, Participants: all[from:min(from+req.Limit, 3)], Users: users, Chats: chats}, nil
	})
	var page membersPage
	var seen []string
	query := "?limit=2"
	for range 3 {
		code, body := b.read("/chats/" + forumChat + "/members" + query)
		if code != 200 {
			t.Fatalf("a large group's members are %d %s", code, body)
		}
		page = membersPage{}
		decode(t, []byte(body), &page)
		for _, one := range page.Members {
			seen = append(seen, one.Address+" "+one.Role)
		}
		if page.NextCursor == nil {
			break
		}
		query = "?limit=2&cursor=" + *page.NextCursor
	}
	if want := []string{"5001 creator", "777000111 member", "5002 member"}; !slices.Equal(seen, want) || page.Complete || page.Hidden {
		t.Errorf("3 of a group's 300 members are %v, complete %v", seen, page.Complete)
	}
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		full := &tg.ChannelFull{ID: forum.ID, ChatPhoto: &tg.PhotoEmpty{}}
		full.SetParticipantsCount(3)
		return &tg.MessagesChatFull{FullChat: full}, nil
	})
	if _, body := b.read("/chats/" + forumChat + "/members"); !strings.Contains(body, `"complete":true`) {
		t.Errorf("3 of 3 members are %s", body)
	}
	when(f, func(*tg.ChannelsGetParticipantsRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "CHAT_ADMIN_REQUIRED")
	})
	if code, body := b.read("/chats/" + newsChat + "/members"); code != 200 || body != `{"members":[],"next_cursor":null,"complete":false,"hidden":true}` {
		t.Errorf("hidden members are %d %s", code, body)
	}
	if code, body := b.read("/chats/5001/members"); code != 422 {
		t.Errorf("a person's members are %d %s", code, body)
	}
}

// write is a write under the session's path.
func (b *bridge) writes(method, path, body string) (int, string) {
	b.t.Helper()
	resp, data := b.request(method, "/sessions/"+testKey.String()+path, body)
	return resp.StatusCode, strings.TrimSpace(string(data))
}

// Whoever is not seated, or not taken out, is named as the consumer wrote them, whatever
// says so: Telegram by an id, a refusal, a flood halfway or who is in the chat. Catches a
// consumer that asks for @bea and is told of 5001.
func TestWhoeverIsNotSeatedIsNamedAsAskedFor(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.goesBy()
	without := &tg.MessagesInvitedUsers{
		Updates: &tg.Updates{Chats: []tg.ChatClass{team}}, MissingInvitees: []tg.MissingInvitee{{UserID: bea.ID}},
	}
	when(f, func(*tg.MessagesCreateChatRequest) (bin.Encoder, error) { return without, nil })
	when(f, func(*tg.ChannelsInviteToChannelRequest) (bin.Encoder, error) { return without, nil })
	when(f, func(*tg.MessagesAddChatUserRequest) (bin.Encoder, error) {
		return nil, tgerr.New(403, "USER_PRIVACY_RESTRICTED")
	})
	when(f, func(*tg.ChannelsGetParticipantRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "USER_NOT_PARTICIPANT")
	})
	named := func(how, method, path, body string) {
		t.Helper()
		if code, answer := b.writes(method, path, body); !strings.Contains(answer, `"`+how+`":[{"address":"@bea","message":`) || strings.Contains(answer, `"5001"`) {
			t.Errorf("%s %s answered %d %s", method, path, code, answer)
		}
	}
	const members = `{"name":"Plans","members":["@bea"]}`
	named("not_added", "POST", "/chats", members)
	named("not_added", "POST", "/chats/"+teamChat+"/members", members)
	named("not_added", "POST", "/chats/"+forumChat+"/members", members)
	named("not_removed", "DELETE", "/chats/"+forumChat+"/members", members)
	when(f, func(*tg.ChannelsInviteToChannelRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "USER_KICKED")
	})
	named("not_added", "POST", "/chats/"+forumChat+"/members", members)
	when(f, func(*tg.MessagesAddChatUserRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_60") })
	named("not_added", "POST", "/chats/"+teamChat+"/members", members)
}

// A group is made with whoever Telegram seats, naming whom it did not; a chat is
// joined by link or handle, whether or not the account was in it, and one that asks
// its admins first says so. Catches a group made without the person it was made for
// and nobody told.
func TestAChatIsMadeOrJoined(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.goesBy()
	made := &tg.Chat{ID: 4100, Title: "Plans", ParticipantsCount: 2, Creator: true, Photo: &tg.ChatPhotoEmpty{}}
	when(f, func(req *tg.MessagesCreateChatRequest) (bin.Encoder, error) {
		return &tg.MessagesInvitedUsers{
			Updates:         &tg.Updates{Chats: []tg.ChatClass{made}},
			MissingInvitees: []tg.MissingInvitee{{UserID: carl.ID}},
		}, nil
	})
	code, body := b.writes("POST", "/chats", `{"name":" Plans ","members":["@bea","5002"]}`)
	if code != 200 || !strings.HasPrefix(body, `{"address":"-4100","kind":"group","name":"Plans","members":2,"admin":true,"announce":false,"picture_id":"","not_added":[{"address":"5002","message":`) {
		t.Errorf("a group made is %d %s", code, body)
	}
	if req := last[*tg.MessagesCreateChatRequest](f); req.Title != "Plans" || len(req.Users) != 2 {
		t.Errorf("asked for %+v", req)
	}
	when(f, func(*tg.MessagesCreateChatRequest) (bin.Encoder, error) {
		return &tg.MessagesInvitedUsers{Updates: &tg.Updates{Chats: []tg.ChatClass{made}}}, nil
	})
	if code, body := b.writes("POST", "/chats", `{"name":"Plans","members":["5001"]}`); code != 200 || !strings.HasSuffix(body, `"not_added":[]}`) {
		t.Errorf("a group everybody is in is %d %s", code, body)
	}
	code, body = b.writes("POST", "/chats", `{"name":"Plans","members":["5001","999","@nobody"]}`)
	if code != 200 || !strings.Contains(body, `"not_added":[{"address":"999",`) || !strings.Contains(body, `{"address":"@nobody",`) ||
		len(last[*tg.MessagesCreateChatRequest](f).Users) != 1 {
		t.Errorf("a group of one the account knows and two it does not is %d %s", code, body)
	}
	f.calls = nil
	for body, want := range map[string]int{
		`{"name":"","members":["5001"]}`: 422, `{"name":"x","members":[]}`: 422, `{"name":"x","members":["999"]}`: 422,
		`{"name":"x","members":["@nobody"]}`: 422, `{"name":"x","members":["Bea"]}`: 422, `{`: 400,
	} {
		if code, answer := b.writes("POST", "/chats", body); code != want {
			t.Errorf("%s answered %d %s", body, code, answer)
		}
	}
	if n := f.count("messages.createChat"); n != 0 {
		t.Errorf("%d groups are made of nobody", n)
	}

	_, chats := everybody()
	in := func(class tg.ChatClass) bin.Encoder {
		return &tg.MessagesChatInviteJoinResultOk{Updates: &tg.Updates{Chats: []tg.ChatClass{class}}}
	}
	when(f, func(req *tg.MessagesImportChatInviteRequest) (bin.Encoder, error) {
		switch req.Hash {
		case "new":
			return in(chats[1]), nil
		case "in":
			return nil, tgerr.New(400, "USER_ALREADY_PARTICIPANT")
		case "ask":
			return nil, tgerr.New(400, "INVITE_REQUEST_SENT")
		}
		return nil, tgerr.New(400, "INVITE_HASH_EXPIRED")
	})
	when(f, func(*tg.MessagesCheckChatInviteRequest) (bin.Encoder, error) {
		return &tg.ChatInviteAlready{Chat: chats[0]}, nil
	})
	when(f, func(req *tg.ContactsResolveUsernameRequest) (bin.Encoder, error) {
		return &tg.ContactsResolvedPeer{Peer: inNews(), Chats: chats}, nil
	})
	when(f, func(*tg.ChannelsJoinChannelRequest) (bin.Encoder, error) { return in(chats[2]), nil })
	for body, want := range map[string]string{
		`{"link":"https://t.me/+new"}`:        `200 {"address":"-1000000007001","kind":"group","name":"Forum","admin":false,"announce":false,"picture_id":"78"}`,
		`{"link":"t.me/joinchat/in"}`:         `200 {"address":"-4001","kind":"group","name":"Team","members":4,"admin":false,"announce":false,"picture_id":""}`,
		`{"link":"tg://join?invite=ask"}`:     `202 {"asked":true}`,
		`{"handle":"@News"}`:                  `200 {"address":"-1000000008001","kind":"channel","name":"News","admin":true,"broadcast":true,"picture_id":""}`,
		`{"link":"https://t.me/news"}`:        `200 {"address":"-1000000008001","kind":"channel","name":"News","admin":true,"broadcast":true,"picture_id":""}`,
		`{"link":"https://t.me/+gone"}`:       `404 {"code":"unknown_chat"`,
		`{"link":"https://example.com/+new"}`: `422 {"code":"invalid"`,
		`{"handle":"@bea"}`:                   `422 {"code":"invalid"`,
	} {
		if code, answer := b.writes("POST", "/chats/join", body); !strings.HasPrefix(fmt.Sprint(code, " ", answer), want) {
			t.Errorf("%s answered %d %s", body, code, answer)
		}
	}
}

// A channel is made with nobody in it, its creator the account, and is a chat like any from
// there: that it was made reaches the stream, and so does what the account says in it, from
// here or from its phone, under a rule that takes no channel it only follows. Catches one
// made and never heard of again, and people asked into it and silently left out.
func TestAChannelIsMade(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.rule(session, `{"revision":"r1","mode":"all"}`)
	offers := &tg.Channel{ID: 8100, AccessHash: 81, Title: "Offers", Creator: true, Broadcast: true, Photo: &tg.ChatPhotoEmpty{}, Date: b.date()}
	const chat = "-1000000008100"
	in := &tg.PeerChannel{ChannelID: offers.ID}
	post := func(id int, words string) *tg.Updates {
		msg := &tg.Message{ID: id, Out: true, Post: true, PeerID: in, Date: b.date(), Message: words}
		return &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateNewChannelMessage{Message: msg, Pts: id + 1, PtsCount: 1}},
			Chats: []tg.ChatClass{offers}, Date: b.date()}
	}
	when(f, func(*tg.ChannelsCreateChannelRequest) (bin.Encoder, error) {
		return &tg.Updates{Updates: []tg.UpdateClass{
			&tg.UpdateChannel{ChannelID: offers.ID},
			&tg.UpdateReadChannelInbox{ChannelID: offers.ID, MaxID: 1, Pts: 1},
			&tg.UpdateNewChannelMessage{Pts: 2, PtsCount: 1, Message: &tg.MessageService{
				ID: 1, Out: true, Post: true, PeerID: in, Date: b.date(), Action: &tg.MessageActionChannelCreate{Title: "Offers"},
			}},
		}, Chats: []tg.ChatClass{offers}, Date: b.date()}, nil
	})
	if code, body := b.writes("POST", "/chats", `{"kind":"channel","name":" Offers "}`); code != 200 ||
		body != `{"address":"`+chat+`","kind":"channel","name":"Offers","admin":true,"broadcast":true,"picture_id":"","not_added":[]}` {
		t.Fatalf("a channel made is %d %s", code, body)
	}
	if req := last[*tg.ChannelsCreateChannelRequest](f); !req.Broadcast || req.Megagroup || req.Title != "Offers" {
		t.Errorf("asked for %+v", req)
	}
	made := func() (created int) {
		for _, batch := range b.batches(session) {
			for _, line := range batch.Rooms {
				if line.Address == chat && line.Created && line.Name == "Offers" {
					created++
				}
			}
		}
		return created
	}
	eventually(t, "that it was made is on the stream", func() bool { return made() > 0 })

	when(f, func(req *tg.MessagesSendMessageRequest) (bin.Encoder, error) { return post(2, req.Message), nil })
	if sent := b.dispatch(session, "", saying(chat, text("from here"))); sent.code != 200 || sent.ID != external(chat, 2) {
		t.Errorf("a post is answered %d %s", sent.code, sent.raw)
	}
	f.mu.Lock()
	line := f.live[session.Device]
	f.mu.Unlock()
	if err := f.server.Send(b.ctx, line, proto.MessageFromServer, post(3, "from the phone")); err != nil {
		t.Fatal(err)
	}
	var said []string
	eventually(t, "what is said in it is on the stream", func() bool {
		said = nil
		for _, batch := range b.batches(session) {
			for _, line := range batch.Messages {
				said = append(said, line.ConversationAddress+" "+line.Content.Text)
			}
		}
		return len(said) >= 2
	})
	if want := []string{chat + " from here", chat + " from the phone"}; !slices.Equal(said, want) || made() != 1 {
		t.Errorf("the stream says %q, and %d times that it was made", said, made())
	}

	before := f.count("channels.createChannel")
	for _, body := range []string{`{"kind":"channel","name":"Offers","members":["5001"]}`, `{"kind":"channel"}`, `{"kind":"forum","name":"Offers"}`} {
		if code, answer := b.writes("POST", "/chats", body); code != 422 || !strings.Contains(answer, `"invalid"`) {
			t.Errorf("%s answered %d %s", body, code, answer)
		}
	}
	if n := f.count("channels.createChannel") + f.count("messages.createChat"); n != before {
		t.Errorf("%d chats are made of what is refused", n-before)
	}
}

// A chat made or joined is followed from what the answer tells of it, and from where it
// stands when that is nothing. Catches the line that says it was made, lost whenever the
// bridge asks where the chat stands before it has heard the answer out.
func TestAChatIsFollowedFromWhatTheAnswerTells(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		return &tg.MessagesChatFull{FullChat: &tg.ChannelFull{ID: news.ID, ChatPhoto: &tg.PhotoEmpty{}, Pts: 2}}, nil
	})
	follows := func(updates ...tg.UpdateClass) (pts int) {
		b.followNow(b.ctx, session, &tg.Updates{Updates: updates}, news)
		pts, _, err := session.sync.GetChannelPts(b.ctx, 0, news.ID)
		if err != nil {
			t.Fatal(err)
		}
		return pts
	}
	made := &tg.UpdateNewChannelMessage{Message: b.wrote(1, &tg.PeerChannel{ChannelID: news.ID}, 0, "x"), Pts: 2, PtsCount: 1}
	if pts := follows(made); pts != 0 {
		t.Errorf("it is followed from %d, past what the answer tells", pts)
	}
	if pts := follows(&tg.UpdateChannel{ChannelID: news.ID}); pts != 2 {
		t.Errorf("it is followed from %d, not from where it stands", pts)
	}
}

// A chat is renamed and left, and people come into it and are taken out; a refusal
// says why, a seat Telegram would not fill is named, and nobody is taken out when
// one of them is not there. Catches a refusal taken for a fault of the bridge's.
func TestAChatIsChanged(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	users, chats := everybody()
	done := func() bin.Encoder { return &tg.Updates{Users: users, Chats: chats} }
	when(f, func(*tg.MessagesEditChatTitleRequest) (bin.Encoder, error) { return done(), nil })
	when(f, func(*tg.ChannelsEditTitleRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "CHAT_ADMIN_REQUIRED")
	})
	if code, body := b.writes("PATCH", "/chats/-4001", `{"name":"Crew"}`); code != 200 || last[*tg.MessagesEditChatTitleRequest](f).Title != "Crew" {
		t.Errorf("a rename answered %d %s", code, body)
	}
	if code, body := b.writes("PATCH", "/chats/"+forumChat, `{"name":"Crew"}`); code != 403 {
		t.Errorf("a rename by no admin answered %d %s", code, body)
	}
	if code, body := b.writes("PATCH", "/chats/5001", `{"name":"Crew"}`); code != 422 {
		t.Errorf("a person's rename answered %d %s", code, body)
	}

	when(f, func(req *tg.MessagesAddChatUserRequest) (bin.Encoder, error) {
		if req.UserID.(*tg.InputUser).UserID == carl.ID {
			return nil, tgerr.New(403, "USER_PRIVACY_RESTRICTED")
		}
		return &tg.MessagesInvitedUsers{Updates: done().(tg.UpdatesClass)}, nil
	})
	if code, body := b.writes("POST", "/chats/-4001/members", `{"members":["5001"]}`); code != 200 {
		t.Errorf("somebody added answered %d %s", code, body)
	}
	if code, body := b.writes("POST", "/chats/-4001/members", `{"members":["5001","5002"]}`); code != 422 ||
		!strings.Contains(body, `"not_added":[{"address":"5002"`) {
		t.Errorf("somebody not added answered %d %s", code, body)
	}
	if code, body := b.writes("POST", "/chats/-4001/members", `{"members":["999","5001"]}`); code != 422 ||
		!strings.Contains(body, `"not_added":[{"address":"999"`) || strings.Contains(body, `"5001"`) {
		t.Errorf("somebody the account never met answered %d %s", code, body)
	}
	when(f, func(req *tg.MessagesAddChatUserRequest) (bin.Encoder, error) {
		if req.UserID.(*tg.InputUser).UserID == carl.ID {
			return nil, tgerr.New(420, "FLOOD_WAIT_60")
		}
		return &tg.MessagesInvitedUsers{Updates: done().(tg.UpdatesClass)}, nil
	})
	if code, body := b.writes("POST", "/chats/-4001/members", `{"members":["5001","5002","5003"]}`); code != 429 ||
		!strings.Contains(body, `"not_added":[{"address":"5002"`) || !strings.Contains(body, `{"address":"5003"`) || strings.Contains(body, `"5001"`) {
		t.Errorf("a rate halfway answered %d %s", code, body)
	}
	b.limits.mu.Lock()
	b.limits.until = nil
	b.limits.mu.Unlock()
	when(f, func(*tg.ChannelsInviteToChannelRequest) (bin.Encoder, error) {
		return &tg.MessagesInvitedUsers{Updates: done().(tg.UpdatesClass), MissingInvitees: []tg.MissingInvitee{{UserID: carl.ID}}}, nil
	})
	if code, body := b.writes("POST", "/chats/"+forumChat+"/members", `{"members":["5001","5002"]}`); code != 422 || strings.Contains(body, `"5001"`) {
		t.Errorf("a large group's answered %d %s", code, body)
	}

	when(f, func(req *tg.ChannelsGetParticipantRequest) (bin.Encoder, error) {
		if req.Participant.(*tg.InputPeerUser).UserID == carl.ID {
			return nil, tgerr.New(400, "USER_NOT_PARTICIPANT")
		}
		return &tg.ChannelsChannelParticipant{Participant: &tg.ChannelParticipant{UserID: bea.ID}}, nil
	})
	var bans []bool
	when(f, func(req *tg.ChannelsEditBannedRequest) (bin.Encoder, error) {
		bans = append(bans, req.BannedRights.ViewMessages)
		return done(), nil
	})
	if code, body := b.writes("DELETE", "/chats/"+forumChat+"/members", `{"members":["5001","5002"]}`); code != 422 ||
		!strings.Contains(body, `"not_removed":[{"address":"5002"`) || len(bans) != 0 {
		t.Errorf("somebody who is not there answered %d %s, and %v were banned", code, body, bans)
	}
	if code, body := b.writes("DELETE", "/chats/"+forumChat+"/members", `{"members":["5001"]}`); code != 200 || !slices.Equal(bans, []bool{true, false}) {
		t.Errorf("somebody taken out answered %d %s, by %v", code, body, bans)
	}

	if code, body := b.writes("DELETE", "/chats/"+forumChat+"/members", `{"members":["5001","999"]}`); code != 422 ||
		!strings.Contains(body, `"not_removed":[{"address":"999"`) || len(bans) != 2 {
		t.Errorf("somebody nobody met answered %d %s, and %v were banned", code, body, bans)
	}

	// Whom Telegram banned is out, and stays out for a minute when it will not lift the ban.
	refusal := error(tgerr.New(500, "RPC_CALL_FAIL"))
	when(f, func(req *tg.ChannelsEditBannedRequest) (bin.Encoder, error) {
		if !req.BannedRights.ViewMessages {
			return nil, refusal
		}
		return done(), nil
	})
	for _, refusal = range []error{refusal, tgerr.New(400, "CHAT_ADMIN_REQUIRED"), tgerr.New(420, "FLOOD_WAIT_60")} {
		if code, body := b.writes("DELETE", "/chats/"+forumChat+"/members", `{"members":["5001"]}`); code != 200 {
			t.Errorf("somebody taken out whose ban is not lifted, for %v, answered %d %s", refusal, code, body)
		}
	}
	b.limits.mu.Lock()
	b.limits.until = nil
	b.limits.mu.Unlock()

	when(f, func(req *tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
		return &tg.MessagesChatFull{Users: users, FullChat: &tg.ChatFull{ID: req.ChatID, Participants: &tg.ChatParticipants{
			ChatID: req.ChatID, Participants: []tg.ChatParticipantClass{&tg.ChatParticipant{UserID: bea.ID}, &tg.ChatParticipantAdmin{UserID: carl.ID}},
		}}}, nil
	})
	when(f, func(req *tg.MessagesDeleteChatUserRequest) (bin.Encoder, error) {
		if to, ok := req.UserID.(*tg.InputUser); ok && to.UserID == carl.ID {
			return nil, tgerr.New(400, "CHAT_ADMIN_REQUIRED")
		}
		return done(), nil
	})
	if code, body := b.writes("DELETE", "/chats/-4001/members", `{"members":["5001","5002"]}`); code != 403 ||
		!strings.Contains(body, `"not_removed":[{"address":"5002"`) || strings.Contains(body, `"5001"`) {
		t.Errorf("a removal refused halfway answered %d %s", code, body)
	}
	when(f, func(*tg.ChannelsLeaveChannelRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "USER_NOT_PARTICIPANT")
	})
	if code, body := b.writes("DELETE", "/chats/-4001", ""); code != 200 {
		t.Errorf("a leave answered %d %s", code, body)
	}
	if code, body := b.writes("DELETE", "/chats/"+forumChat, ""); code != 404 {
		t.Errorf("a chat the account is not in answered %d %s", code, body)
	}
}

// A call that Telegram fails on, or leaves unanswered, says so while the session is
// connected, and that the session is not once the link went with the call: whatever is
// asked for, a send's own look-up included, which sent nothing. Catches a consumer that
// takes one chat that fails for a session that is down, and waits for it for ever, and
// one that gives a chat up for a line that dropped.
func TestACallTelegramFailsOnIsToldFromALinkThatIsDown(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.hears(session, message(b.withFile(5, inTeam(), 4, "new")))
	file := strings.TrimPrefix(b.fileIn(session), "/sessions/"+session.key().String())
	drops, failure := false, error(nil)
	fails := func() (bin.Encoder, error) {
		if drops {
			session.link.down()
		}
		return nil, failure
	}
	when(f, func(*tg.AccountGetNotifySettingsRequest) (bin.Encoder, error) { return fails() })
	when(f, func(*tg.MessagesGetHistoryRequest) (bin.Encoder, error) { return fails() })
	when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { return fails() })
	when(f, func(*tg.ContactsResolveUsernameRequest) (bin.Encoder, error) { return fails() })
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return fails() })
	asks := map[string]func() (int, string){
		"the chats": func() (int, string) { return b.read("/chats") },
		"a history": func() (int, string) { return b.read("/chats/" + teamChat + "/messages") },
		"a file":    func() (int, string) { return b.read(file) },
		"a person":  func() (int, string) { return b.read("/people/@somebody") },
		"a send": func() (int, string) {
			sent := b.dispatch(session, "", saying("@somebody", text("hi")))
			return sent.code, sent.raw
		},
		"a logout": func() (int, string) { return b.writes("DELETE", "", "") },
	}
	for name, ask := range asks {
		for why, err := range map[string]error{
			"too busy": tgerr.New(500, "RPC_CALL_FAIL"), "timed out": tgerr.New(-503, "Timeout"), "unanswered": context.DeadlineExceeded,
		} {
			for _, drops = range []bool{false, true} {
				failure = err
				session.link.mu.Lock()
				session.link.up = true
				session.link.mu.Unlock()
				want := `"code":"upstream"`
				if drops {
					want = `"code":"not_connected"`
				}
				code, body := ask()
				if code != 503 || !strings.Contains(body, want) || (name == "a send") != strings.Contains(body, `"sent":false`) {
					t.Errorf("%s, %s, the link gone %t, answered %d %s", name, why, drops, code, body)
				}
				if _, stands := b.read(""); strings.Contains(stands, `"connected":true`) == drops {
					t.Errorf("the link gone %t, the session is %s", drops, stands)
				}
			}
		}
	}
}

// A call that waits for Telegram is told what holds it: the first read of the chat list
// its rate, whoever is reading it. A session whose keys do not open answers nothing of
// its chats. Catches a consumer that hangs, and one that takes a passing fault for a
// refusal.
func TestAReadThatCannotBeMadeSaysWhy(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.limits.now = b.now
	when(f, func(*tg.AccountGetNotifySettingsRequest) (bin.Encoder, error) { return &tg.PeerNotifySettings{}, nil })
	when(f, func(*tg.MessagesGetDialogFiltersRequest) (bin.Encoder, error) {
		return &tg.MessagesDialogFilters{}, nil
	})
	when(f, func(*tg.MessagesGetDialogsRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_300") })
	answered := func(name, path string, status int, code string) {
		t.Helper()
		if got, body := b.read(path); got != status || !strings.Contains(body, `"code":"`+code+`"`) {
			t.Errorf("%s answered %d %s", name, got, body)
		}
	}
	answered("the first read of the list", "/chats", 429, "rate_limited")
	session.listing.Lock() // as the bridge's own read, which waits it out
	answered("one beside the bridge's own", "/chats", 429, "rate_limited")
	session.listing.Unlock()

	session.link.locked.Store(true)
	answered("a locked session's list", "/chats", 503, "keys_unavailable")
	answered("a locked session's chat", "/chats/"+teamChat, 503, "keys_unavailable")
	session.link.locked.Store(false)

	if _, err := b.store.DB.Exec(`insert into bridge_filters (session, revision, rule, updated_at) values ($1, 'a', '{"mode":"some"}', 0)`, testKey.String()); err != nil {
		t.Fatal(err)
	}
	b.restart()
	b.answering(b.Get(testKey))
	if _, err := b.judgeChat(b.ctx, b.Get(testKey), sighting{chat: teamChat}); err == nil || errors.Is(err, errNotConnected) {
		t.Fatalf("the rule reads: %v", err)
	}
	if refused := b.dispatch(b.Get(testKey), "", saying(teamChat, `{"type":"text","text":"hi"}`)); refused.code != 503 ||
		!strings.Contains(refused.raw, `"filter_unavailable"`) || !strings.Contains(refused.raw, `"sent":false`) {
		t.Errorf("a dispatch nobody can judge answered %d %s", refused.code, refused.raw)
	}
	resp, body := b.request("POST", "/sessions/"+testKey.String()+"/chats/"+teamChat+"/history", `{"since":"2026-12-16T00:00:00Z"}`)
	if resp.StatusCode != 503 || strings.Contains(string(body), "sent") {
		t.Errorf("a history request nobody can judge answered %d %s", resp.StatusCode, body)
	}
}
