package main

import (
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// says of a room, its times as T.
func (b *bridge) roomsSaid(session *Session) string {
	b.t.Helper()
	var said []string
	for _, line := range b.says(session).Rooms {
		said = append(said, strings.ReplaceAll(jsonOf(b.t, line), stamp(b.now()), "T"))
	}
	return strings.Join(said, "\n")
}

// Each service message is its room's line, in WhatsApp's fields; one the bridge
// does not read is named. Catches a change to a chat passing unnamed.
func TestEachServiceMessageIsItsLine(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.hears(session, message(b.wrote(1, inTeam(), bea.ID, "hey"))) // the title is known from here
	b.says(session)
	const by, room = `"by":{"address":"5001","name":"Bea Ruiz"}`, `{"address":"-4001","name":"Team",`
	const facts = `"timestamp":"T","members":4}`
	call := &tg.MessageActionPhoneCall{Video: true}
	call.SetReason(&tg.PhoneCallDiscardReasonMissed{})
	over := &tg.MessageActionGroupCall{Call: &tg.InputGroupCall{}}
	over.SetDuration(61)
	paid := &tg.MessageActionPaymentSent{Currency: "EUR", TotalAmount: 450}
	paid.SetInvoiceSlug("SECRET")
	gift := &tg.MessageActionGiftCode{Days: 30, Slug: "SECRET"}
	gift.SetBoostPeer(inForum())
	gift.SetMessage(tg.TextWithEntities{Text: "Enjoy"})
	holds := func(name, what string) string {
		return room + by + `,"unknown":["` + name + `"],"message":"tgd.5491155550100.-4001.1",` +
			facts[:len(facts)-1] + `,"service":{` + what + `,"type":"` + name + `"}}`
	}
	for _, tc := range []struct {
		action tg.MessageActionClass
		want   string
	}{
		{&tg.MessageActionChatCreate{Title: "Team", Users: []int64{testUser, carl.ID}}, room + `"created":true,"joined":[{"address":"5491155550100","name":"Ana Test"},{"address":"5002","name":"Carl"}],` + by + `,` + facts},
		{&tg.MessageActionChatAddUser{Users: []int64{carl.ID}}, room + `"joined":[{"address":"5002","name":"Carl"}],` + by + `,` + facts},
		{&tg.MessageActionChatAddUser{Users: []int64{bea.ID}}, room + `"joined":[{"address":"5001","name":"Bea Ruiz"}],` + facts},
		{&tg.MessageActionChatJoinedByLink{InviterID: carl.ID}, room + `"joined":[{"address":"5001","name":"Bea Ruiz"}],"reason":"invite",` + facts},
		{&tg.MessageActionChatJoinedByRequest{}, room + `"joined":[{"address":"5001","name":"Bea Ruiz"}],"reason":"approved",` + facts},
		{&tg.MessageActionChatDeleteUser{UserID: carl.ID}, room + `"left":[{"address":"5002","name":"Carl"}],` + by + `,` + facts},
		{&tg.MessageActionChatDeleteUser{UserID: bea.ID}, room + `"left":[{"address":"5001","name":"Bea Ruiz"}],` + facts},
		{&tg.MessageActionChatEditTitle{Title: "Crew"}, `{"address":"-4001","name":"Crew","renamed":true,"was":"Team",` + by + `,` + facts},
		{&tg.MessageActionChatEditPhoto{Photo: &tg.PhotoEmpty{}}, room + by + `,"picture":"set",` + facts},
		{&tg.MessageActionChatDeletePhoto{}, room + by + `,"picture":"removed",` + facts},
		{&tg.MessageActionPinMessage{}, room + by + `,"pinned":true,"message":"tgd.5491155550100.-4001.1",` + facts},
		{&tg.MessageActionSetMessagesTTL{Period: 86400}, room + by + `,"disappearing":86400,` + facts},
		{&tg.MessageActionSetMessagesTTL{}, room + by + `,"disappearing":0,` + facts},
		{call, room + by + `,"call":{"state":"missed","kind":"video"},` + facts},
		{&tg.MessageActionGroupCall{Call: &tg.InputGroupCall{}}, room + by + `,"call":{"state":"started"},` + facts},
		{over, room + by + `,"call":{"state":"ended","seconds":61},` + facts},
		{&tg.MessageActionHistoryClear{}, room + `"view":{"cleared":true},` + facts},
		{&tg.MessageActionScreenshotTaken{}, room + by + `,"unknown":["screenshotTaken"],"message":"tgd.5491155550100.-4001.1",` + facts},
		{&tg.MessageActionTopicCreate{Title: "x"}, holds("topicCreate", `"title":"x"`)},
		{&tg.MessageActionCustomAction{Message: "Paid"}, holds("customAction", `"message":"Paid"`)},
		{&tg.MessageActionGameScore{GameID: 99}, holds("gameScore", `"score":0`)},
		{paid, holds("paymentSent", `"currency":"EUR","total_amount":450`)},
		{gift, holds("giftCode", `"boost_peer":"-1000000007001","days":30,"message":"Enjoy"`)},
		{&tg.MessageActionTodoCompletions{Completed: []int{2}}, holds("todoCompletions", `"completed":[2]`)},
		{&tg.MessageActionChangeCreator{NewCreatorID: carl.ID}, holds("changeCreator", `"new_creator":"5002"`)},
		{&tg.MessageActionSuggestedPostSuccess{Price: &tg.StarsAmount{Amount: 5}}, holds("suggestedPostSuccess", `"price":{"amount":5,"currency":"XTR"}`)},
		{&tg.MessageActionContactSignUp{}, ``},
	} {
		msg := &tg.MessageService{ID: 8, PeerID: inTeam(), Date: b.date(), Action: tc.action}
		msg.SetFromID(withBea())
		reply := &tg.MessageReplyHeader{}
		reply.SetReplyToMsgID(1)
		msg.SetReplyTo(reply)
		b.hears(session, message(msg))
		if got := b.roomsSaid(session); got != tc.want {
			t.Errorf("%s said\n%s\nnot\n%s", tc.action.TypeName(), got, tc.want)
		}
	}
}

// A group Telegram moves to a new id says so on both, whatever the rule, and the
// new id is judged as the old one was. Catches a watched group lost by its upgrade.
func TestAGroupThatMovesKeepsItsVerdict(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"none","watch":["-4001"]}`)
	to := &tg.MessageService{ID: 8, PeerID: inTeam(), Date: b.date(), Action: &tg.MessageActionChatMigrateTo{ChannelID: forum.ID}}
	from := &tg.MessageService{ID: 1, PeerID: inForum(), Date: b.date(), Action: &tg.MessageActionChannelMigrateFrom{Title: "Team", ChatID: team.ID}}
	b.hears(session, message(to), message(from), message(b.wrote(2, inForum(), bea.ID, "still here")))
	said := b.says(session)
	if len(said.Rooms) != 3 || said.Rooms[0].Address != teamChat || said.Rooms[0].Moved.To != forumChat ||
		said.Rooms[1].Address != forumChat || said.Rooms[1].Moved.From != teamChat || said.Rooms[2].Name != "Forum" || len(said.Messages) != 1 {
		t.Errorf("said %s", jsonOf(t, said))
	}
	// the old id's end is no departure of the account's
	b.hears(session, &tg.UpdateChat{ChatID: team.ID})
	if got := b.roomsSaid(session); got != "" {
		t.Errorf("the old id then said %s", got)
	}
}

// The account's own view of a chat is a view line, and the marks it moves go on
// every line after it, but not on the line that moves them. Catches a muted chat
// that reads as any other.
func TestTheAccountsViewOfAChat(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	mute := func(until int) tg.UpdateClass {
		return &tg.UpdateNotifySettings{Peer: &tg.NotifyPeer{Peer: withBea()}, NotifySettings: muteUntil(until)}
	}
	room := `{"address":"5001","name":"Bea Ruiz",`
	until := b.now().Add(time.Hour)
	for _, tc := range []struct {
		name   string
		update tg.UpdateClass
		want   string
	}{
		{"muted for an hour", mute(int(until.Unix())), room + `"view":{"muted":true,"until":"` + stamp(until) + `"},"timestamp":"T"}`},
		{"muted the same again", mute(int(until.Unix())), ``},
		{"archived", &tg.UpdateFolderPeers{FolderPeers: []tg.FolderPeer{{Peer: withBea(), FolderID: 1}}}, room + `"view":{"archived":true},"timestamp":"T"}`},
		{"pinned", &tg.UpdateDialogPinned{Pinned: true, Peer: &tg.DialogPeer{Peer: withBea()}}, room + `"view":{"pinned":true},"timestamp":"T","muted":true,"archived":true}`},
		{"marked unread", &tg.UpdateDialogUnreadMark{Unread: true, Peer: &tg.DialogPeer{Peer: withBea()}}, room + `"view":{"read":false},"timestamp":"T","muted":true,"archived":true}`},
		{"unmuted", mute(0), room + `"view":{"muted":false},"timestamp":"T"}`},
		{"blocked", &tg.UpdatePeerBlocked{Blocked: true, PeerID: withBea()}, room + `"view":{"blocked":true},"timestamp":"T","archived":true}`},
		{"every direct chat muted", &tg.UpdateNotifySettings{Peer: &tg.NotifyUsers{}, NotifySettings: muteUntil(MUTED_FOREVER)}, ``},
	} {
		b.hears(session, tc.update)
		if got := b.roomsSaid(session); got != tc.want {
			t.Errorf("%s said\n%s\nnot\n%s", tc.name, got, tc.want)
		}
	}
	b.restart() // the marks are kept
	session = b.Get(testKey)
	b.answering(session)
	b.hears(session, message(b.wrote(1, withBea(), 0, "hey")), message(b.wrote(2, &tg.PeerUser{UserID: carl.ID}, 0, "hey")))
	said := b.says(session).Messages
	if said[0].Muted || !said[0].Archived || !said[1].Muted || said[1].Archived {
		t.Errorf("the marks on what is said after: %s", jsonOf(t, said))
	}
}

// A chat put in a folder of the account's or taken out of it, by name, is told by
// the folder's title; the first read of the folders is where that is told from.
// Catches a consumer told of every folder there is at each connect.
func TestAFoldersChats(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	work := func(title string, chats ...tg.InputPeerClass) tg.DialogFilterClass {
		return &tg.DialogFilter{ID: 2, Title: tg.TextWithEntities{Text: title}, IncludePeers: chats}
	}
	when(f, func(*tg.MessagesGetDialogFiltersRequest) (bin.Encoder, error) {
		return &tg.MessagesDialogFilters{Filters: []tg.DialogFilterClass{&tg.DialogFilterDefault{}, work("Work", &tg.InputPeerChat{ChatID: team.ID})}}, nil
	})
	b.hears(session, &tg.UpdateDialogFilters{})
	if got := b.roomsSaid(session); got != "" {
		t.Errorf("the first read said %s", got)
	}
	changed := &tg.UpdateDialogFilter{ID: 2}
	changed.SetFilter(work("Work", &tg.InputPeerChannel{ChannelID: news.ID}))
	b.hears(session, changed)
	want := `{"address":"-1000000008001","name":"News","view":{"labels":{"added":["Work"]}},"timestamp":"T","admin":true,"broadcast":true}` + "\n" +
		`{"address":"-4001","name":"Team","view":{"labels":{"removed":["Work"]}},"timestamp":"T","members":4}`
	if got := b.roomsSaid(session); got != want {
		t.Errorf("said\n%s\nnot\n%s", got, want)
	}
}

// A group's lines name the community it belongs to, whose name is read once when no
// update said it, and is still known after a restart; one the account is not in goes
// unnamed, and is not asked for with every line. A group that comes into one, or leaves
// it, says so. Catches a community that only WhatsApp has.
func TestAGroupNamesItsCommunity(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	when(f, func(*tg.CommunitiesGetJoinedCommunitiesRequest) (bin.Encoder, error) {
		return &tg.MessagesChats{Chats: []tg.ChatClass{&tg.Community{ID: 9001, Title: "Block 5", Photo: &tg.ChatPhotoEmpty{}}}}, nil
	})
	in := func(community int64) []tg.ChatClass {
		group := *forum
		if community != 0 {
			group.SetLinkedCommunityID(community)
		}
		return []tg.ChatClass{&group}
	}
	b.names(session, []tg.UserClass{bea}, in(9001), message(b.wrote(1, inForum(), bea.ID, "hey")))
	edited := b.wrote(1, inForum(), bea.ID, "hey you")
	edited.SetEditDate(b.date())
	b.names(session, []tg.UserClass{bea}, in(9001), &tg.UpdateEditChannelMessage{Message: edited})
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	pinned := &tg.MessageService{ID: 2, PeerID: inForum(), Date: b.date(), Action: &tg.MessageActionPinMessage{}}
	b.names(session, []tg.UserClass{bea}, in(9001), message(pinned))
	said := b.says(session)
	if len(said.Messages) != 1 || said.Messages[0].ConversationCommunity != "Block 5" {
		t.Errorf("its message says %s", jsonOf(t, said.Messages))
	}
	if len(said.Edits) != 1 || said.Edits[0].ConversationCommunity != "Block 5" {
		t.Errorf("its edit says %s", jsonOf(t, said.Edits))
	}
	if len(said.Rooms) != 2 || said.Rooms[0].Community != "Block 5" || said.Rooms[1].Community != "Block 5" { // its name's, and the pin's
		t.Errorf("its room lines say %s", jsonOf(t, said.Rooms))
	}
	if _, body := b.read("/chats/" + forumChat); !strings.Contains(body, `"community":"Block 5"`) {
		t.Errorf("the chat is %s", body)
	}

	moved := func(id int, to int64) string {
		action := &tg.MessageActionChangeCommunity{}
		if to != 0 {
			action.SetCommunityID(to)
		}
		msg := &tg.MessageService{ID: id, PeerID: inForum(), Date: b.date(), Action: action}
		msg.SetFromID(withBea())
		b.names(session, []tg.UserClass{bea}, in(to), message(msg))
		return b.roomsSaid(session)
	}
	const room, facts = `{"address":"-1000000007001","name":"Forum","by":{"address":"5001","name":"Bea Ruiz"},`, `"timestamp":"T","members":300`
	if got, want := moved(3, 0), room+`"unlinked":[{"address":"-1000000009001","name":"Block 5","type":"parent_group"}],`+facts+`}`; got != want {
		t.Errorf("out of it said\n%s\nnot\n%s", got, want)
	}
	if got, want := moved(4, 9001), room+`"linked":[{"address":"-1000000009001","name":"Block 5","type":"parent_group"}],`+facts+`,"community":"Block 5"}`; got != want {
		t.Errorf("into it said\n%s\nnot\n%s", got, want)
	}
	if n := f.count("communities.getJoinedCommunities"); n != 0 {
		t.Errorf("a name it has was asked for %d times", n)
	}

	when(f, func(*tg.CommunitiesGetJoinedCommunitiesRequest) (bin.Encoder, error) { return &tg.MessagesChats{}, nil })
	for id := range 3 {
		b.names(session, []tg.UserClass{bea}, in(9002), message(b.wrote(10+id, inForum(), bea.ID, "hey")))
	}
	if said := b.says(session); len(said.Messages) != 3 || said.Messages[2].ConversationCommunity != "" {
		t.Errorf("in one it does not know, it says %s", jsonOf(t, said.Messages))
	}
	if n := f.count("communities.getJoinedCommunities"); n != 1 {
		t.Errorf("a name nobody says was asked for %d times", n)
	}
}

// updateChannel says only that something moved: what did is told from a whole read
// of the chat, against the one before. Catches a description changed in silence,
// and every fact of a chat said as news the first time it is read.
func TestWhatMovedInAChatIsReadWhole(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	about, refused := "Tea", false
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		if refused {
			return nil, tgerr.New(420, "FLOOD_WAIT_60")
		}
		full := &tg.ChannelFull{ID: forum.ID, About: about, ChatPhoto: &tg.PhotoEmpty{}, ExportedInvite: &tg.ChatInviteExported{Link: "https://t.me/+a"}}
		full.SetFlags()
		return &tg.MessagesChatFull{FullChat: full, Chats: []tg.ChatClass{forum}}, nil
	})
	b.hears(session, message(b.wrote(1, inForum(), bea.ID, "hey")))
	b.says(session)
	b.hears(session, &tg.UpdateChannel{ChannelID: forum.ID})
	if got := b.roomsSaid(session); got != "" {
		t.Errorf("nothing moved, and it said %s", got)
	}
	about = "Coffee"
	b.hears(session, &tg.UpdateChannel{ChannelID: forum.ID})
	if got, want := b.roomsSaid(session), `{"address":"-1000000007001","name":"Forum","description":"Coffee","timestamp":"T"}`; got != want {
		t.Errorf("said\n%s\nnot\n%s", got, want)
	}

	// a read refused is made with the chat's next line, once it may be
	about, refused = "Water", true
	b.hears(session, &tg.UpdateChannel{ChannelID: forum.ID})
	refused = false
	b.limits.mu.Lock()
	b.limits.until = nil
	b.limits.mu.Unlock()
	b.pass(CHAT_READ_RETRY)
	b.hears(session, message(b.wrote(2, inForum(), bea.ID, "hey")))
	if got := b.roomsSaid(session); !strings.Contains(got, `"description":"Water"`) {
		t.Errorf("a change whose read was refused said %q", got)
	}
}

// The account taken out of a chat with no service message is told as having left,
// once, and a channel it joins as joined. Catches a chat that goes quiet with no
// word of why.
func TestTheAccountComesAndGoes(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.hears(session, message(b.wrote(1, inForum(), bea.ID, "hey")))
	b.says(session)
	hears := func(chat tg.ChatClass) string {
		if err := b.intake(b.ctx, session, &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateChannel{ChannelID: chat.GetID()}}, Chats: []tg.ChatClass{chat}}); err != nil {
			t.Fatal(err)
		}
		return b.roomsSaid(session)
	}
	out := &tg.ChannelForbidden{ID: forum.ID, AccessHash: 71, Title: "Forum", Megagroup: true}
	if got, want := hears(out), `{"address":"-1000000007001","name":"Forum","left":[{"address":"5491155550100","name":"Ana Test"}],"timestamp":"T","members":300}`; got != want {
		t.Errorf("taken out said\n%s\nnot\n%s", got, want)
	}
	if got := hears(out); got != "" {
		t.Errorf("said again %s", got)
	}
	joined := *news
	joined.Date, joined.Creator = b.date(), false
	b.rule(session, `{"revision":"r1","mode":"none","watch":["-1000000008001"]}`)
	if got := hears(&joined); !strings.Contains(got, `"joined":[{"address":"5491155550100","name":"Ana Test"}]`) {
		t.Errorf("a channel joined said %q", got)
	}
	admin := joined
	admin.SetAdminRights(tg.ChatAdminRights{PostMessages: true})
	if got := hears(&admin); !strings.Contains(got, `"promoted":[{"address":"5491155550100","name":"Ana Test"}]`) || !strings.Contains(got, `"admin":true`) {
		t.Errorf("made an admin said %q", got)
	}
}
