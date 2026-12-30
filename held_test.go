package main

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// unsizes has Telegram fail to say how many are in any basic group, and forum's size cost
// a flood.
func (f *fakeTelegram) unsizes() {
	when(f, func(*tg.MessagesGetFullChatRequest) (bin.Encoder, error) { return nil, tgerr.New(500, "INTERNAL") })
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		return nil, tgerr.New(420, "FLOOD_WAIT_300")
	})
}

// sizes has Telegram say that a basic group is of three.
func (f *fakeTelegram) sizes() {
	when(f, func(req *tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
		three := []tg.ChatParticipantClass{
			&tg.ChatParticipantCreator{UserID: bea.ID}, &tg.ChatParticipant{UserID: testUser}, &tg.ChatParticipant{UserID: carl.ID},
		}
		return &tg.MessagesChatFull{FullChat: &tg.ChatFull{ID: req.ChatID, Participants: &tg.ChatParticipants{ChatID: req.ChatID, Participants: three}}}, nil
	})
}

// hearsUnsized is hears of updates that do not say how many are in the team's group. They
// are taken in or held at once, or the test ends.
func (b *bridge) hearsUnsized(session *Session, updates ...tg.UpdateClass) {
	b.t.Helper()
	unsized := *team
	unsized.ParticipantsCount = 0
	ctx, cancel := context.WithTimeout(b.ctx, 20*time.Second)
	defer cancel()
	if err := b.intake(ctx, session, &tg.Updates{Updates: updates, Users: []tg.UserClass{bea, me}, Chats: []tg.ChatClass{&unsized}}); err != nil {
		b.t.Fatalf("the session's intake waits: %v", err)
	}
}

// told is what the session said of messages, line by line in the order a consumer reads
// it, which it is then rid of.
func (b *bridge) told(session *Session) []string {
	b.t.Helper()
	items := b.items(session)
	var told []string
	for _, batch := range b.batchesIn(items) {
		for _, line := range batch.Messages {
			told = append(told, "said "+line.ExternalID)
		}
		for _, line := range batch.Edits {
			told = append(told, "edited "+line.OriginalMessageID)
		}
		for _, line := range batch.Revokes {
			chat := "no chat"
			if line.ConversationAddress != nil {
				chat = *line.ConversationAddress
			}
			told = append(told, "deleted "+line.OriginalMessageID+" of "+chat)
		}
		for _, line := range batch.Statuses {
			told = append(told, "heard "+line.ExternalID)
		}
	}
	b.acknowledges(session, items)
	return told
}

// What is done to a message that waits comes after it, across a restart too, though Telegram
// names no chat of what it takes away from a basic group; and what is done to one said
// before waits its turn, alone. Catches a message deleted while it waited that comes out
// afterwards as if it stood, and a session that stands still for a delete.
func TestWhatIsDoneToAMessageThatWaitsComesAfterIt(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.limits.now = b.now
	f.unsizes()
	says := func(id int, words string) tg.UpdateClass { return message(b.wrote(id, inTeam(), bea.ID, words)) }
	amends := func(id int, words string) tg.UpdateClass {
		edited := b.wrote(id, inTeam(), bea.ID, words)
		edited.SetEditDate(b.date())
		return &tg.UpdateEditMessage{Message: edited}
	}
	deletes := func(ids ...int) tg.UpdateClass { return &tg.UpdateDeleteMessages{Messages: ids} }
	of := func(what string, chat string, id int) string {
		if what == "deleted" {
			return fmt.Sprintf("deleted %s of %s", external(chat, id), chat)
		}
		return what + " " + external(chat, id)
	}

	b.hearsUnsized(session, says(1, "before any rule"))
	if got, want := b.told(session), []string{of("said", teamChat, 1)}; !slices.Equal(got, want) {
		t.Fatalf("with no rule it says %v", got)
	}
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":500}}`)
	b.hearsUnsized(session, says(2, "one"), message(b.wrote(3, withBea(), bea.ID, "hello")), amends(2, "one, amended"), deletes(1, 2, 3, 99))
	want := []string{of("said", beaChat, 3), of("deleted", beaChat, 3), "deleted " + external("", 99) + " of no chat"}
	if got := b.told(session); !slices.Equal(got, want) {
		t.Errorf("while the group waits it says %v, want %v", got, want)
	}
	b.hearsUnsized(session, says(4, "two"))
	b.hearsUnsized(session, deletes(4))

	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	f.unsizes()
	b.limits.now = b.now
	b.hearsUnsized(session, says(5, "three"), amends(4, "two, amended"))
	b.hearsUnsized(session, deletes(2))
	b.hearsUnsized(session, deletes(5))
	if got := b.told(session); len(got) != 0 {
		t.Errorf("after a restart, while the group waits, it says %v", got)
	}

	f.sizes()
	if err := b.takeAllHeld(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	want = []string{
		of("said", teamChat, 2), of("edited", teamChat, 2), of("deleted", teamChat, 1), of("deleted", teamChat, 2),
		of("said", teamChat, 4), of("deleted", teamChat, 4),
		of("said", teamChat, 5), of("edited", teamChat, 4), of("deleted", teamChat, 2), of("deleted", teamChat, 5),
	}
	if got := b.told(session); !slices.Equal(got, want) {
		t.Errorf("once the group is judged it says %v, want %v", got, want)
	}
}

// A group that waits holds up nothing else, whichever way an update names it: in the chat
// list, in a poll's count, in a message for one person alone. Catches a session that takes
// nothing in for as long as Telegram asks to wait about one group's mute.
func TestAGroupThatWaitsHoldsUpNothingHoweverItIsNamed(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.limits.now = b.now
	f.unsizes()
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":500}}`)
	dialog := &tg.DialogPeer{Peer: inTeam()}
	poll := &tg.UpdateMessagePoll{PollID: 77}
	poll.SetPeer(inTeam())
	poll.SetMsgID(1)
	b.hearsUnsized(session,
		&tg.UpdateNotifySettings{Peer: &tg.NotifyPeer{Peer: inTeam()}, NotifySettings: muteUntil(MUTED_FOREVER)},
		&tg.UpdateFolderPeers{FolderPeers: []tg.FolderPeer{{Peer: inTeam(), FolderID: 1}, {Peer: withBea(), FolderID: 1}}},
		&tg.UpdateDialogPinned{Pinned: true, Peer: dialog}, &tg.UpdateDialogUnreadMark{Unread: true, Peer: dialog},
		&tg.UpdatePeerBlocked{PeerID: inTeam()}, poll,
		&tg.UpdateNewEphemeralMessage{Message: tg.EphemeralMessage{ID: 1, PeerID: inTeam(), FromID: withBea(), Date: b.date(), Message: "psst"}},
	)
	if rooms := b.says(session).Rooms; len(rooms) != 1 || rooms[0].Address != beaChat {
		t.Errorf("while the group waits, the session says %s", jsonOf(t, rooms))
	}
	f.sizes()
	if err := b.takeAllHeld(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	said := b.says(session)
	if len(said.Rooms) != 5 || len(said.Messages) != 1 {
		t.Errorf("once it is judged, it says %s", jsonOf(t, said))
	}
}

// What a session held past its window is gone though the answer to that write was lost, and
// what comes next of the chat is judged as it comes. Catches a chat the bridge takes to have
// something held still: what is said there is held behind nothing, and nobody is woken.
func TestAChatHasNothingHeldOnceItsWriteLanded(t *testing.T) {
	b := newBridge(t)
	pooler := b.pooled()
	session, f := b.talking("acme")
	b.limits.now = b.now
	f.unsizes()
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":500}}`)
	says := func(id int, words string) tg.UpdateClass { return message(b.wrote(id, inTeam(), bea.ID, words)) }
	b.hearsUnsized(session, says(1, "one"))
	b.pass(13 * time.Hour)
	pooler.loses("delete from bridge_held", 0)
	if err := b.expireHeld(b.ctx, session); err == nil {
		t.Fatal("a write whose answer is lost is said to be done")
	}
	<-pooler.lost
	f.sizes()
	b.hearsUnsized(session, says(2, "two"))
	if got, want := b.told(session), []string{"said " + external(teamChat, 2)}; !slices.Equal(got, want) {
		t.Errorf("it says %v, want %v", got, want)
	}
}

// What waits for its chat to be judged waits for the session's window and no longer, with a
// line or without: past it, it is dropped and a gap says how much, since when and of whom;
// and what comes after waits, and is said, as ever. Catches words of a group nobody judges
// kept in the store for good, and lost in silence.
func TestWhatWaitsPastTheWindowIsAGap(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.limits.now = b.now
	f.unsizes()
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":500}}`)
	says := func(id int, words string) tg.UpdateClass { return message(b.wrote(id, inTeam(), bea.ID, words)) }
	expects := func(when string, left int) []SessionEvent {
		t.Helper()
		if err := b.expireHeld(b.ctx, session); err != nil {
			t.Fatal(err)
		}
		var rows int
		if err := b.store.DB.QueryRowContext(b.ctx, `select count(*) from bridge_held`).Scan(&rows); err != nil || rows != left {
			t.Errorf("%s, %d rows are held, not %d (%v)", when, rows, left, err)
		}
		return b.words(session)
	}

	from := stamp(b.now())
	b.hearsUnsized(session, says(1, "one"), says(2, "two"))
	b.pass(time.Hour)
	to := stamp(b.now())
	b.hearsUnsized(session, &tg.UpdateDeleteMessages{Messages: []int{2}})
	b.pass(time.Hour)
	b.hearsUnsized(session, says(3, "three"))
	b.restart() // and it has no line
	session = b.Get(testKey)
	b.drain(session) // of what the stop said of its line
	if words := expects("inside the window", 3); len(words) != 0 {
		t.Errorf("inside the window it says %+v", words)
	}
	b.pass(11*time.Hour + time.Minute)
	words := expects("past the window of the first", 1)
	want := map[string]any{"cause": "window", "from": from, "to": to, "count": float64(3), "chats": []any{teamChat}}
	if len(words) != 1 || words[0].Event != "gap" || !reflect.DeepEqual(words[0].Extra, want) {
		t.Errorf("past the window it says %+v, want a gap of %v", words, want)
	}
	b.pass(time.Hour)
	if _, err := b.store.DB.Exec(`update bridge_sessions set stopped = true`); err != nil { // so that it dials nobody
		t.Fatal(err)
	}
	if err := b.Start(b.ctx); err != nil {
		t.Fatal(err)
	}
	session = b.Get(testKey)
	eventually(t, "the bridge looks for it by itself", func() bool { return len(b.words(session)) == 2 })
	if words := expects("past the window of the last", 0); len(words) != 2 || words[1].Extra["count"] != float64(1) {
		t.Errorf("past the window of the last it says %+v", words)
	}
	b.drain(session)

	session.stopped.Store(false) // and its line comes up
	f = b.answering(session)
	f.unsizes()
	b.limits.now = b.now
	b.hearsUnsized(session, says(4, "four"))
	if len(session.unjudged) != 1 {
		t.Error("nobody is told that something waits again")
	}
	f.sizes()
	if err := b.takeAllHeld(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if got := textsOf(b.says(session).Messages); got != "four" {
		t.Errorf("once the group is judged it says %q", got)
	}

	// judged at last, by a session whose line was down for longer than its window
	b.rule(session, `{"revision":"r2","mode":"all","watch_only":{"min_members":500}}`)
	other := *team
	other.ID, other.ParticipantsCount = 4002, 0
	f.unsizes()
	another := func(id int, words string) {
		b.names(session, []tg.UserClass{bea}, []tg.ChatClass{&other}, message(b.wrote(id, &tg.PeerChat{ChatID: other.ID}, bea.ID, words)))
	}
	another(5, "five")
	b.pass(12*time.Hour + time.Minute)
	f.sizes()
	if err := b.takeAllHeld(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if words, said := b.words(session), b.says(session).Messages; len(words) != 1 || len(said) != 0 {
		t.Errorf("judged past the window, it says %q and %+v", textsOf(said), words)
	}
	if another(6, "six"); textsOf(b.says(session).Messages) != "six" {
		t.Error("what comes after waits behind what was dropped")
	}
}

// What is read back of a chat that cannot be judged as it lands is held, by a session that
// took nothing else in yet; and what is read back of one that has something held waits
// behind it. Catches a bridge that dies on the first page it reads back, and a page said
// ahead of what came before it.
func TestWhatIsReadBackWaitsWithItsChat(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	f.unsizes()
	b.hears(session, message(b.wrote(1, inForum(), bea.ID, "m1")))
	b.says(session)
	begin := func(top int) {
		b.restart()
		session = b.Get(testKey)
		b.limits.now = b.now
		f = b.answering(session)
		f.keeps(b, inForum(), top)
	}

	begin(2)
	history := f.answers["messages.getHistory"]
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) { // the rule is written once the chat was judged by none
		f.unsizes()
		b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":500}}`)
		return history(req, "")
	})
	b.owes(session, readBack{chat: forumChat, after: 1, until: 2})
	if err := b.readBackAll(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if said := b.says(session).Messages; len(said) != 0 {
		t.Errorf("of a chat nobody judged it says %q", textsOf(said))
	}

	begin(3)
	b.rule(session, `{"revision":"r2","mode":"all"}`)
	b.owes(session, readBack{chat: forumChat, after: 2, until: 3})
	if err := b.readBackAll(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if said := b.says(session).Messages; len(said) != 0 {
		t.Errorf("ahead of what waits it says %q", textsOf(said))
	}
	if err := b.takeAllHeld(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if got := textsOf(b.says(session).Messages); got != "m2 m3" {
		t.Errorf("it says %q", got)
	}
}
