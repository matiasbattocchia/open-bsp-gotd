package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// keeps gives the fake a chat with the messages 1 to top, a minute apart, the last one
// now.
func (f *fakeTelegram) keeps(b *bridge, chat tg.PeerClass, top int) {
	ids := make([]int, top)
	for i := range ids {
		ids[i] = i + 1
	}
	f.keepsThese(b, chat, ids)
}

// keepsThese gives it one with the messages of these numbers, oldest first. Telegram
// counts a page's offset and size in messages, whatever their numbers.
func (f *fakeTelegram) keepsThese(b *bridge, chat tg.PeerClass, ids []int) {
	users, chats := everybody()
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		var newestFirst []tg.MessageClass
		for i, id := range slices.Backward(ids) {
			msg := b.wrote(id, chat, bea.ID, fmt.Sprint("m", id))
			msg.Date = b.date() - 60*(len(ids)-1-i)
			newestFirst = append(newestFirst, msg)
		}
		from := slices.IndexFunc(newestFirst, func(class tg.MessageClass) bool {
			msg := class.(*tg.Message)
			return (req.OffsetDate == 0 || msg.Date < req.OffsetDate) && (req.OffsetID == 0 || msg.ID < req.OffsetID)
		})
		if from < 0 {
			from = len(newestFirst)
		}
		from += req.AddOffset
		page := newestFirst[min(max(from, 0), len(newestFirst)):min(max(from+req.Limit, 0), len(newestFirst))]
		return &tg.MessagesChannelMessages{Count: len(ids), Messages: page, Users: users, Chats: chats}, nil
	})
}

func (b *bridge) owes(session *Session, owed readBack) {
	b.t.Helper()
	if err := saveReadBack(b.ctx, b.store.DB, session.key().String(), owed); err != nil {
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
// message, a profile read for somebody turned away, and a birthday said with a year
// that its owner keeps to themselves.
func TestWhomTheAccountMeets(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"all","ignore":["5002"]}`)
	seen := *bea
	seen.Photo = &tg.UserProfilePhoto{PhotoID: 7, DCID: 2, Personal: true}
	when(f, func(*tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		full := tg.UserFull{ID: bea.ID, About: "tea", Birthday: tg.Birthday{Day: 29, Month: 2}}
		return &tg.UsersUserFull{FullUser: full, Users: []tg.UserClass{&seen}}, nil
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
	if got, want := jsonOf(t, profile), `{"about":"tea","birthday":"--02-29","picture_id":"7","read_at":"`+stamp(b.now())+`","visibility":{"contact":false,"min":false,"mutual":false,"personal":true}}`; got != want {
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

// A contacts line says when the name is the account's own for the person, and a person the
// account saved keeps that name whatever they call themselves. Catches a consumer that
// files "Carl, plumber" as what Carl goes by, or loses it the day he changes his handle.
func TestAContactsLineSaysWhoseNameItIs(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	line := func(what, want string, updates []tg.UpdateClass, users ...tg.UserClass) {
		t.Helper()
		if err := b.intake(b.ctx, session, &tg.Updates{Updates: updates, Users: users}); err != nil {
			t.Fatal(err)
		}
		if got := jsonOf(t, b.says(session).Contacts); got != want {
			t.Errorf("%s:\n%s\nnot\n%s", what, got, want)
		}
	}
	id := 40
	writes := func() []tg.UpdateClass {
		id++
		return []tg.UpdateClass{message(b.wrote(id, &tg.PeerUser{UserID: carl.ID}, 0, "hi"))}
	}
	saved := *carl
	saved.FirstName, saved.LastName = "Carl", "plumber"
	line("saved", `[{"address":"5002","extra":{"name":"Carl plumber","saved":true,"username":""}}]`, writes(), &saved)
	line("he goes by another name", `[{"address":"5002","extra":{"name":"Carl plumber","saved":true,"username":"karl"}}]`,
		[]tg.UpdateClass{&tg.UpdateUserName{UserID: carl.ID, FirstName: "Karl", Usernames: []tg.Username{{Username: "karl", Active: true}}}})
	own := saved
	own.Contact, own.FirstName, own.LastName, own.Username = false, "Karl", "", "karl"
	line("saved no more", `[{"address":"5002","extra":{"name":"Karl","username":"karl"}}]`, writes(), &own)
	again := own
	again.Contact = true
	line("saved under the name he goes by", `[{"address":"5002","extra":{"name":"Karl","saved":true,"username":"karl"}}]`, writes(), &again)
	line("nothing new", `null`, writes(), &again)
}

// The account's own profile is a word of its session's: the name, the handle and the
// profile that a read of `self` answers, a person's in shape, its name and its handle
// always there, null for none. A change of any of them, which Telegram says as a new name
// or with no word of what it is, has the word said again. Catches a consumer that shows
// the account's picture and not its name, and one left with the handle of before.
func TestTheAccountsOwnProfile(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"none"}`)
	var (
		mu   sync.Mutex
		user = *me
		full = tg.UserFull{ID: testUser, About: "me"}
	)
	user.Photo = &tg.UserProfilePhoto{PhotoID: 3}
	when(f, func(req *tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		if _, self := req.ID.(*tg.InputUserSelf); !self {
			t.Errorf("asked of %v", req.ID)
		}
		mu.Lock()
		defer mu.Unlock()
		own := user
		return &tg.UsersUserFull{FullUser: full, Users: []tg.UserClass{&own}}, nil
	})
	ctx, stop := context.WithCancel(b.ctx)
	watched := make(chan struct{})
	go func() { defer close(watched); b.watchOwnProfile(ctx, session) }()
	defer func() { stop(); <-watched }()

	said := 0
	says := func(what, name, username, profile string) {
		t.Helper()
		said++
		eventually(t, what, func() bool { return len(b.words(session)) >= said })
		word := b.words(session)[said-1]
		if word.Event != "profile" {
			t.Fatalf("%s: said as %s", what, word.Event)
		}
		var read map[string]any
		_, body := b.read("/people/self")
		decode(t, []byte(body), &read)
		delete(read, "address")
		delete(read, "on_platform")
		want := `{"name":` + name + `,"profile":{` + profile + `,"picture_id":"3","read_at":"` + stamp(b.now()) +
			`","visibility":{"contact":false,"min":false,"mutual":false,"personal":false}},"username":` + username + `}`
		for by, answer := range map[string]map[string]any{"the word": word.Extra, "a read": read} {
			own, _ := answer["profile"].(map[string]any)
			picture, _ := own["picture"].(string)
			held, err := b.stream.Medium(b.ctx, session.key().String(), strings.TrimPrefix(picture, "media/"))
			if err != nil || held == nil || held.Source.Peer != testAddress {
				t.Errorf("%s, by %s: the picture is held as %+v (%v)", what, by, held, err)
			}
			delete(own, "picture") // each names it anew
			if got := jsonOf(t, answer); got != want {
				t.Errorf("%s, by %s:\n%s\nnot\n%s", what, by, got, want)
			}
		}
	}
	changes := func(change func(), update tg.UpdateClass) {
		mu.Lock()
		change()
		mu.Unlock()
		b.hears(session, update)
	}
	says("once connected", `"Ana Test"`, `null`, `"about":"me"`)
	changes(func() { user.FirstName, user.LastName = "Anna", "" }, &tg.UpdateUserName{UserID: testUser, FirstName: "Anna"})
	says("another name", `"Anna"`, `null`, `"about":"me"`)
	changes(func() { user.Username = "anna" }, &tg.UpdateUserName{UserID: testUser, FirstName: "Anna", Usernames: []tg.Username{{Username: "anna", Active: true}}})
	says("a handle", `"Anna"`, `"anna"`, `"about":"me"`)
	changes(func() { full.Birthday = tg.Birthday{Day: 3, Month: 11, Year: 1990} }, &tg.UpdateUser{UserID: testUser})
	says("a birthday", `"Anna"`, `"anna"`, `"about":"me","birthday":"1990-11-03"`)
	changes(func() { user.FirstName, user.Username, full.Birthday = "", "", tg.Birthday{} }, &tg.UpdateUserName{UserID: testUser})
	says("none of them any more", `null`, `null`, `"about":"me"`)
}

// leavesOut makes Telegram answer a read of the account's own profile without the account.
func leavesOut(f *fakeTelegram) {
	when(f, func(*tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		return &tg.UsersUserFull{FullUser: tg.UserFull{ID: testUser, About: "me"}}, nil
	})
}

// A read whose name the store does not answer is an error. Catches a 200 with `null`, which
// says that the account has no name.
func TestANameTheStoreRefusesIsAnError(t *testing.T) {
	b := newBridge(t)
	_, f := b.talking("acme")
	leavesOut(f)
	if _, err := b.store.DB.Exec(`alter table bridge_peers rename to away`); err != nil {
		t.Fatal(err)
	}
	if status, body := b.read("/people/self"); status != http.StatusServiceUnavailable {
		t.Errorf("answered %d %s", status, body)
	}
}

// An answer of Telegram's that leaves the account out says nothing of its name. With none
// known there is no word, and a read is an error; else both say the one the account's
// connection gave, though its hash alone was kept. Catches `null` for a name that is only
// not known.
func TestANameNotKnownIsNotNone(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	leavesOut(f)
	session.self.Store(nil)
	if err := b.postOwnProfile(b.ctx, session); err == nil {
		t.Error("the name is not known, and the profile was read")
	}
	if words := b.words(session); len(words) != 0 {
		t.Errorf("not known, it said %+v", words)
	}
	if status, body := b.read("/people/self"); status != http.StatusServiceUnavailable {
		t.Errorf("not known, it answered %d %s", status, body)
	}

	session.learnSelf(me)
	for _, kept := range []string{"nothing", "its hash"} {
		if kept != "nothing" {
			if err := session.peers.SetUserAccessHash(b.ctx, testUser, testUser, 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.postOwnProfile(b.ctx, session); err != nil {
			t.Fatal(err)
		}
		words := b.words(session)
		if said := words[len(words)-1].Extra; said["name"] != "Ana Test" {
			t.Errorf("with %s kept of the account it said %+v", kept, said)
		}
		if status, body := b.read("/people/self"); status != http.StatusOK || !strings.Contains(body, `"name":"Ana Test"`) {
			t.Errorf("with %s kept of the account it answered %d %s", kept, status, body)
		}
	}
}

// A followed chat nothing was heard of is cut short after an hour's absence, all of it
// through gotd's own update manager: the account's own sequence is caught up to now
// first, and what was said in the chat meanwhile is read back all the same, whether the
// bridge or only its link was away. Catches a read-back that starts from the moment the
// account was caught up, which finds nothing and says nothing.
func TestAChatNothingWasHeardOfIsReadBackSinceItWasFollowed(t *testing.T) {
	for _, away := range []string{"the bridge", "the link"} {
		t.Run(away, func(t *testing.T) {
			b, f := newWiredBridge(t)
			session := b.signIn(f, "acme")
			b.met(session)
			if err := session.sync.SetChannelPts(b.ctx, 0, forum.ID, 10); err != nil {
				t.Fatal(err)
			}
			b.drain(session)
			var back, cut atomic.Bool
			when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
				if back.Load() && !cut.Load() {
					users, chats := everybody()
					return &tg.UpdatesDifference{
						NewMessages: []tg.MessageClass{b.wrote(7, withBea(), 0, "meanwhile")}, Users: users, Chats: chats,
						OtherUpdates: []tg.UpdateClass{&tg.UpdateChannelTooLong{ChannelID: forum.ID}},
						State:        tg.UpdatesState{Pts: 11, Date: b.date(), Seq: 1},
					}, nil
				}
				return &tg.UpdatesDifferenceEmpty{Date: b.date(), Seq: 1}, nil
			})
			when(f, func(req *tg.UpdatesGetChannelDifferenceRequest) (bin.Encoder, error) {
				if !back.Load() || req.Pts >= 1000 {
					return &tg.UpdatesChannelDifferenceEmpty{Final: true, Pts: req.Pts}, nil
				}
				users, chats := everybody()
				dialog := &tg.Dialog{Peer: inForum(), TopMessage: 990}
				dialog.SetPts(1000)
				cut.Store(true)
				return &tg.UpdatesChannelDifferenceTooLong{Final: true, Dialog: dialog, Users: users, Chats: chats}, nil
			})
			var ids []int
			for id := 3; id <= 990; id += 3 { // and the rest deleted
				ids = append(ids, id)
			}
			b.pass(time.Hour - time.Second)
			f.keepsThese(b, inForum(), ids)
			back.Store(true)
			if away == "the bridge" {
				b.restart()
				session = b.Get(testKey)
			} else {
				f.drop(session.Device)
			}
			var said []string
			eventually(t, "the chat is read back", func() bool {
				for _, line := range b.says(session).Messages {
					if line.ConversationAddress == forumChat {
						said = append(said, line.Content.Text)
					}
				}
				return len(said) >= 60 && len(b.owed(session)) == 0
			})
			var want []string
			for _, id := range ids[len(ids)-60:] {
				want = append(want, fmt.Sprint("m", id))
			}
			if got := strings.Join(said, " "); got != strings.Join(want, " ") {
				t.Errorf("read back %q", got)
			}
		})
	}
}

// Telegram cuts a chat's catch-up again while it is read back: what came after the end
// the read started with is read too. Catches a second absence forgotten with the first.
func TestACutDuringAReadBackIsReadToo(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.hears(session, message(b.wrote(100, inForum(), bea.ID, "m100")))
	b.says(session)
	f.keeps(b, inForum(), 400)
	again := false
	history := f.answers["messages.getHistory"]
	f.answers["messages.getHistory"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if !again {
			again = true
			b.owes(session, readBack{chat: forumChat, after: 100, until: 400})
		}
		return history(req, key)
	}
	b.owes(session, readBack{chat: forumChat, after: 100, until: 130})
	for range 2 {
		if err := b.readBackAll(b.ctx, session); err != nil {
			t.Fatal(err)
		}
	}
	said := b.says(session).Messages
	if len(said) != 300 || said[299].Content.Text != "m400" || len(b.owed(session)) != 0 {
		t.Errorf("read %d back, and %+v is owed", len(said), b.owed(session))
	}
}

// A message missed and edited since comes with its chat's read-back, though its edit
// came first; one heard live and edited is not said again. Catches a message nobody
// ever sees because the bridge remembers it from its edit.
func TestAMissedMessageThatWasEditedIsReadBack(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.hears(session, message(b.wrote(1, inForum(), bea.ID, "m1")), message(b.wrote(3, inForum(), bea.ID, "m3")))
	for _, id := range []int{2, 3} {
		edited := b.wrote(id, inForum(), bea.ID, "edited")
		edited.SetEditDate(b.date())
		b.hears(session, &tg.UpdateEditChannelMessage{Message: edited})
	}
	b.says(session)
	f.keeps(b, inForum(), 3)
	b.owes(session, readBack{chat: forumChat, after: 1, until: 3})
	if err := b.readBackAll(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if got := textsOf(b.says(session).Messages); got != "m2" {
		t.Errorf("read back %q", got)
	}
}

// A chat that cannot be read holds up no other, and is let go with a gap that names it
// once it failed READ_BACK_TRIES times; not for a link that is down. Catches one chat
// that stops every read-back after it, for good and in silence.
func TestAChatThatIsNotReadHoldsUpNoOther(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.hears(session, message(b.wrote(1, inForum(), bea.ID, "m1")))
	b.says(session)
	f.keeps(b, inForum(), 3)
	stranger := channelAddress(9)
	b.owes(session, readBack{chat: stranger, after: 1, until: 3, since: b.now()})
	b.owes(session, readBack{chat: forumChat, after: 1, until: 3})
	if err := b.readBackAll(b.ctx, session); err == nil {
		t.Error("a chat that is not read is taken for one that was")
	}
	if got := textsOf(b.says(session).Messages); got != "m2 m3" {
		t.Errorf("the other reads %q", got)
	}
	api := session.link.api
	session.link.ready = false
	for range READ_BACK_TRIES {
		_ = b.failedReadBack(b.ctx, session, b.owed(session)[0], errNotConnected)
	}
	session.link.api, session.link.ready = api, true
	if owed := b.owed(session); len(owed) != 1 || owed[0].tries != 1 {
		t.Errorf("a link that is down counts: %+v", owed)
	}
	for range READ_BACK_TRIES {
		_ = b.readBackAll(b.ctx, session)
	}
	words := b.words(session)
	if len(b.owed(session)) != 0 || len(words) != 1 || words[0].Extra["cause"] != "too_long" || jsonOf(t, words[0].Extra["chats"]) != `["`+stranger+`"]` {
		t.Errorf("it ends with %+v", words)
	}
}

// A channel joined from another device while the link was down is followed from its next
// message on: what was posted before that is read back. Catches the first posts of a
// channel lost to a short absence.
func TestAChannelJoinedMeanwhileIsReadBackSinceThen(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	session.connectedFrom.Store(millis(b.now().Add(-time.Hour)))
	joined := *news
	joined.Date = b.date() - 600
	for range 2 {
		if err := b.intake(b.ctx, session, &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateChannel{ChannelID: news.ID}}, Chats: []tg.ChatClass{&joined}}); err != nil {
			t.Fatal(err)
		}
		if owed := b.owed(session); len(owed) != 1 || owed[0].chat != newsChat || !owed[0].since.Equal(unix(joined.Date)) {
			t.Errorf("owed %+v", owed)
		}
		if err := session.sync.SetChannelPts(b.ctx, 0, news.ID, 5); err != nil {
			t.Fatal(err)
		}
	}
	if owed := b.owed(session); owed[0].cuts != 1 {
		t.Error("one the session follows is read back since it was joined")
	}
}

// joinedMeanwhile is a channel the account joined while the session was away, one for each
// number.
func (b *bridge) joinedMeanwhile(session *Session, number int64) *tg.Channel {
	session.connectedFrom.Store(millis(b.now().Add(-time.Hour)))
	joined := *news
	joined.ID += number
	joined.Date = b.date() - 600
	return &joined
}

// A chat joined meanwhile is followed only with what is to be read back of it: a store that
// takes the one and not the other keeps neither, and both are written the next time. Catches
// a chat known for followed at the next start, whose messages nobody reads.
func TestAChatIsFollowedWithWhatIsOwedOfItOrNotAtAll(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	joined := b.joinedMeanwhile(session, 1)
	if _, err := b.store.DB.Exec(`alter table bridge_readbacks rename to bridge_readbacks_away`); err != nil {
		t.Fatal(err)
	}
	stopping, stop := context.WithTimeout(b.ctx, 100*time.Millisecond)
	defer stop()
	if err := b.follows(stopping, session, joined, 5); err == nil {
		t.Error("a chat is followed that nothing is owed of")
	}
	if _, err := b.store.DB.Exec(`alter table bridge_readbacks_away rename to bridge_readbacks`); err != nil {
		t.Fatal(err)
	}
	if err := b.follows(b.ctx, session, joined, 5); err != nil {
		t.Fatal(err)
	}
	if owed := b.owed(session); len(owed) != 1 || owed[0].chat != channelAddress(joined.ID) {
		t.Errorf("owed %+v", owed)
	}
}

// Whichever answer of the store's is lost while a chat joined meanwhile is followed, the
// write is tried again, and the chat is read back: the write may have landed, and is found
// there. Catches messages passed over in silence by the try that finds the chat followed.
// Runs with TEST_POSTGRES_URL.
func TestAChatIsReadBackWhateverAnswerIsLost(t *testing.T) {
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	b := newBridge(t)
	session, _ := b.talking("acme")
	whole := b.store.DB
	defer func() { b.store.DB = whole }()
	for lost := int64(1); ; lost++ {
		joined := b.joinedMeanwhile(session, lost)
		select {
		case <-session.owed:
		default:
		}
		through, asked := losing(t, b.dsn, lost)
		b.store.DB = limited(t, through, 200*time.Millisecond)
		err := inTime(t, 2*time.Second, "a chat followed", func() error { return b.follows(b.ctx, session, joined, 5) })
		b.store.DB = whole
		if err != nil {
			t.Fatal(err)
		}
		if _, followed, err := session.sync.GetChannelPts(b.ctx, 0, joined.ID); err != nil || !followed {
			t.Errorf("answer %d lost: the chat is not followed (%v)", lost, err)
		}
		if !slices.ContainsFunc(b.owed(session), func(owed readBack) bool {
			return owed.chat == channelAddress(joined.ID) && owed.since.Equal(unix(joined.Date))
		}) {
			t.Errorf("answer %d lost: what was said in the chat is not read back", lost)
		}
		select {
		case <-session.owed:
		default:
			t.Errorf("answer %d lost: nobody is told that there is a chat to read back", lost)
		}
		if asked.Load() < lost {
			t.Logf("%d answers lost in turn", asked.Load())
			return
		}
	}
}
