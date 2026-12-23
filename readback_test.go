package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// holds makes the fake keep a chat's history: messages 1 to top, one a minute, the
// last now. It answers pages as Telegram does, newest first, and counts them.
func (f *fakeTelegram) keeps(b *bridge, chat tg.PeerClass, top int) {
	users, chats := everybody()
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		var page []tg.MessageClass
		for id := top; id > 0; id-- {
			msg := b.wrote(id, chat, bea.ID, fmt.Sprint("m", id))
			msg.Date = b.date() - 60*(top-id)
			if (req.OffsetDate != 0 && msg.Date >= req.OffsetDate) || (req.OffsetID != 0 && id >= req.OffsetID-req.AddOffset) {
				continue
			}
			if page = append(page, msg); len(page) == req.Limit {
				break
			}
		}
		return &tg.MessagesChannelMessages{Count: top, Messages: page, Users: users, Chats: chats}, nil
	})
}

func (b *bridge) owes(session *Session, owed readBack) {
	b.t.Helper()
	if err := b.store.saveReadBack(b.ctx, session.key().String(), owed); err != nil {
		b.t.Fatal(err)
	}
}

func (b *bridge) owed(session *Session) []readBack {
	b.t.Helper()
	owed, err := b.store.readBacks(b.ctx, session.key().String())
	if err != nil {
		b.t.Fatal(err)
	}
	return owed
}

func textsOf(lines []WebhookMessage) string {
	var texts []string
	for _, line := range lines {
		texts = append(texts, line.Content.Text)
	}
	return strings.Join(texts, " ")
}

// A chat Telegram would not catch up is read back from where the bridge left it,
// oldest first, as live lines, but for what came live meanwhile; stopped halfway,
// it goes on from the last page that landed. Catches messages lost in a busy group,
// or said twice.
func TestAChatIsReadBackWhereItWasLeft(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.hears(session, message(b.wrote(100, inForum(), bea.ID, "m100")), message(b.wrote(140, inForum(), bea.ID, "live")))
	b.says(session)
	f.keeps(b, inForum(), 330)
	pages := 0
	history := f.answers["messages.getHistory"]
	f.answers["messages.getHistory"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if pages++; pages == 2 {
			return nil, fmt.Errorf("the line went dead")
		}
		return history(req, key)
	}
	b.owes(session, readBack{chat: forumChat, after: 100, until: 330})
	if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err == nil {
		t.Fatal("a read cut short is taken for one that ended")
	}
	first := b.says(session).Messages
	if owed := b.owed(session); len(owed) != 1 || owed[0].after != 200 {
		t.Fatalf("still owed %+v", owed)
	}
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	f.keeps(b, inForum(), 330)
	if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err != nil {
		t.Fatal(err)
	}
	var want []string
	for id := 101; id <= 330; id++ {
		if id != 140 {
			want = append(want, fmt.Sprint("m", id))
		}
	}
	if got := textsOf(append(first, b.says(session).Messages...)); got != strings.Join(want, " ") {
		t.Errorf("read back %s", got)
	}
	if first[0].Status != nil || len(b.owed(session)) != 0 {
		t.Errorf("the lines say %v, and %+v is still owed", first[0].Status, b.owed(session))
	}
}

// A chat the bridge had seen nothing of is read back from when it was away. One
// the rule refuses is not read at all. One Telegram refuses is a gap that names it,
// and so is what is too far behind to read.
func TestWhatIsReadBackAndWhatIsNot(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.hears(session, message(b.wrote(1, inNews(), 0, "x")))
	b.says(session)
	f.keeps(b, inForum(), 50)
	b.owes(session, readBack{chat: forumChat, since: b.now().Add(-150 * time.Second)})
	if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err != nil {
		t.Fatal(err)
	}
	if got := textsOf(b.says(session).Messages); got != "m48 m49 m50" {
		t.Errorf("since then: %s", got)
	}

	f.keeps(b, inForum(), 5130)
	b.owes(session, readBack{chat: forumChat, after: 20, until: 5130, since: b.now().Add(-time.Hour)})
	if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err != nil {
		t.Fatal(err)
	}
	words := b.words(session)
	if len(words) != 1 || words[0].Extra["cause"] != "too_long" || jsonOf(t, words[0].Extra["chats"]) != `["`+forumChat+`"]` {
		t.Errorf("too far behind said %+v", words)
	}
	if n := len(b.says(session).Messages); n != READ_BACK_MAX {
		t.Errorf("read %d back", n)
	}

	when(f, func(*tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "CHANNEL_PRIVATE")
	})
	b.owes(session, readBack{chat: forumChat, after: 5130, until: 5200, since: b.now()})
	if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err != nil {
		t.Fatal(err)
	}
	if words := b.words(session); len(words) != 1 || words[0].Extra["cause"] != "too_long" || len(b.owed(session)) != 0 {
		t.Errorf("a chat Telegram refuses said %+v", words)
	}
	b.drain(session)

	b.rule(session, `{"revision":"r1","mode":"none"}`)
	asked := f.count("messages.getHistory")
	b.owes(session, readBack{chat: forumChat, after: 5130, until: 5200})
	if err := b.readChatBack(b.ctx, session, b.owed(session)[0]); err != nil {
		t.Fatal(err)
	}
	if f.count("messages.getHistory") != asked || len(b.owed(session)) != 0 || len(b.items(session)) != 0 {
		t.Errorf("a refused chat was read back")
	}
}

// The chat list says what no update does of a quiet chat: its marks, and where a
// chat to follow stands; one joined while the bridge was away is owed what was said
// since. It goes on from the last chat of each page, archive too, and says no line.
// Catches a muted chat whose first line in weeks reads as loud, and a channel
// joined meanwhile that is silent until its next post.
func TestTheChatListSaysWhatNoUpdateDoes(t *testing.T) {
	CHAT_LIST_PACE = 0
	b := newBridge(t)
	session, f := b.talking("acme")
	session.connectedFrom.Store(millis(b.now().Add(-time.Hour)))
	joined := *news
	joined.Date = b.date() - 600
	forumLong := *forum
	forumLong.Date = b.date() - 100000
	when(f, func(req *tg.AccountGetNotifySettingsRequest) (bin.Encoder, error) {
		settings := tg.PeerNotifySettings{}
		if _, groups := req.Peer.(*tg.InputNotifyChats); groups {
			settings = muteUntil(MUTED_FOREVER)
		}
		return &settings, nil
	})
	when(f, func(*tg.MessagesGetDialogFiltersRequest) (bin.Encoder, error) {
		return &tg.MessagesDialogFilters{}, nil
	})
	dialog := func(peer tg.PeerClass, top, pts int, mute *int) tg.DialogClass {
		d := &tg.Dialog{Peer: peer, TopMessage: top}
		if pts > 0 {
			d.SetPts(pts)
		}
		if mute != nil {
			d.NotifySettings.SetMuteUntil(*mute)
		}
		return d
	}
	loud := 0
	var offsets []string
	when(f, func(req *tg.MessagesGetDialogsRequest) (bin.Encoder, error) {
		users, _ := everybody()
		slice := func(top tg.MessageClass, dialogs ...tg.DialogClass) (bin.Encoder, error) {
			return &tg.MessagesDialogsSlice{Count: 9, Dialogs: dialogs, Messages: []tg.MessageClass{top}, Users: users, Chats: []tg.ChatClass{team, &forumLong, &joined}}, nil
		}
		offsets = append(offsets, fmt.Sprint(req.FolderID, " ", req.OffsetPeer.TypeName(), " ", req.OffsetID, " ", req.OffsetDate-b.date()))
		switch {
		case req.FolderID == 1:
			return slice(&tg.MessageEmpty{}, dialog(withBea(), 3, 0, nil))
		case req.OffsetID == 0: // its last message is a service message
			top := &tg.MessageService{ID: 40, PeerID: inForum(), Date: b.date() - 50, Action: &tg.MessageActionPinMessage{}}
			return slice(top, dialog(inTeam(), 5, 0, &loud), dialog(inForum(), 40, 11, nil))
		case req.OffsetID == 40:
			return slice(b.wrote(8, inNews(), 0, "x"), dialog(inNews(), 8, 22, nil))
		}
		return slice(&tg.MessageEmpty{})
	})
	if err := b.readChatList(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if want := []string{"0 inputPeerEmpty 0", "0 inputPeerChannel 40 -50", "0 inputPeerChannel 8 0", "1 inputPeerEmpty 0"}; !slices.EqualFunc(offsets, want, strings.HasPrefix) {
		t.Errorf("read from %q", offsets)
	}
	if len(b.items(session)) != 0 {
		t.Errorf("the list said %s", jsonOf(t, b.says(session)))
	}
	pts, _, _ := session.sync.GetChannelPts(b.ctx, 0, forum.ID)
	if owed := b.owed(session); pts != 11 || len(owed) != 1 || owed[0].chat != newsChat || !owed[0].since.Equal(unix(joined.Date)) {
		t.Errorf("the forum is followed from %d, and %+v is owed", pts, owed)
	}
	b.hears(session, message(b.wrote(6, inTeam(), bea.ID, "a")), message(b.wrote(41, inForum(), bea.ID, "b")), message(b.wrote(4, withBea(), 0, "c")))
	said := b.says(session).Messages
	if said[0].Muted || !said[1].Muted || said[2].Muted || !said[2].Archived {
		t.Errorf("the marks: %s", jsonOf(t, said))
	}
}

// Somebody's name and handle go out the first time the account meets them and when
// they change; their profile is read once, again when their picture changes, and
// not at all while their own chat is ignored. Catches a person named at every
// message, and a profile read for somebody turned away.
func TestWhomTheAccountMeets(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"all","ignore":["5002"]}`)
	seen := *bea
	seen.Photo = &tg.UserProfilePhoto{PhotoID: 7, DCID: 2, Personal: true}
	when(f, func(*tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		return &tg.UsersUserFull{FullUser: tg.UserFull{ID: bea.ID, About: "tea"}, Users: []tg.UserClass{&seen}}, nil
	})
	b.hears(session, message(b.wrote(1, inTeam(), bea.ID, "a")), message(b.wrote(2, inTeam(), carl.ID, "b")), message(b.wrote(3, inTeam(), bea.ID, "c")))
	if got, want := jsonOf(t, b.says(session).Contacts), `[{"address":"5001","extra":{"name":"Bea Ruiz","username":"bea"}}]`; got != want {
		t.Errorf("met\n%s\nnot\n%s", got, want)
	}
	if fmt.Sprint(session.people.waiting) != "[5001]" {
		t.Errorf("waiting to be read: %v", session.people.waiting)
	}
	who, _ := session.people.next()
	if _, err := b.postProfile(b.ctx, session, who); err != nil {
		t.Fatal(err)
	}
	items := b.items(session)
	var batch WebhookBatch
	decode(t, items[0].Body, &batch)
	profile, _ := batch.Contacts[0].Extra["profile"].(map[string]any)
	picture, _ := profile["picture"].(string)
	held, err := b.stream.Medium(b.ctx, session.key().String(), strings.TrimPrefix(picture, "media/"))
	if err != nil || held == nil || held.Source.Kind != "profile" || held.Source.Peer != "5001" || held.Source.ID != 7 {
		t.Errorf("the picture is held as %+v (%v)", held, err)
	}
	delete(profile, "picture")
	if got, want := jsonOf(t, profile), `{"about":"tea","picture_id":"7","read_at":"`+stamp(b.now())+`","visibility":{"contact":false,"min":false,"mutual":false,"personal":true}}`; got != want {
		t.Errorf("the profile is\n%s\nnot\n%s", got, want)
	}
	b.drain(session)

	b.restart()
	session = b.Get(testKey)
	b.answering(session)
	hears := func(user *tg.User) {
		if err := b.intake(b.ctx, session, &tg.Updates{Updates: []tg.UpdateClass{message(b.wrote(9, withBea(), 0, "d"))}, Users: []tg.UserClass{user}}); err != nil {
			t.Fatal(err)
		}
	}
	hears(&seen)
	if len(session.people.waiting) != 0 {
		t.Errorf("a profile read before is read again")
	}
	changed := seen
	changed.Photo = &tg.UserProfilePhoto{PhotoID: 8}
	hears(&changed)
	if fmt.Sprint(session.people.waiting) != "[5001]" {
		t.Errorf("a new picture: waiting %v", session.people.waiting)
	}
	b.says(session)
	b.hears(session, &tg.UpdateUserName{UserID: bea.ID, FirstName: "Beatriz", Usernames: []tg.Username{{Username: "beatriz", Active: true}}},
		&tg.UpdateUserName{UserID: carl.ID, FirstName: "Carlos"})
	if got, want := jsonOf(t, b.says(session).Contacts), `[{"address":"5001","extra":{"name":"Beatriz","username":"beatriz"}}]`; got != want {
		t.Errorf("renamed\n%s\nnot\n%s", got, want)
	}
}

// The account's own profile is a word of its session's, a person's in shape.
func TestTheAccountsOwnProfile(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"none"}`)
	own := *me
	own.Photo = &tg.UserProfilePhoto{PhotoID: 3}
	when(f, func(req *tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		if _, self := req.ID.(*tg.InputUserSelf); !self {
			t.Errorf("asked of %v", req.ID)
		}
		return &tg.UsersUserFull{FullUser: tg.UserFull{ID: testUser, About: "me"}, Users: []tg.UserClass{&own}}, nil
	})
	if err := b.postOwnProfile(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	words := b.words(session)
	profile, _ := words[0].Extra["profile"].(map[string]any)
	if len(words) != 1 || words[0].Event != "profile" || profile["about"] != "me" || profile["picture_id"] != "3" {
		t.Errorf("said %+v", words)
	}
	held, err := b.stream.Medium(b.ctx, session.key().String(), strings.TrimPrefix(profile["picture"].(string), "media/"))
	if err != nil || held == nil || held.Source.Peer != "777000111" {
		t.Errorf("the picture is held as %+v (%v)", held, err)
	}
	b.hears(session, &tg.UpdateUser{UserID: testUser})
	select {
	case <-session.people.own:
	default:
		t.Error("a change of the account's own is not read")
	}
}
