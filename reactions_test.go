package main

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// had is one emoji of a set that names nobody: how many have it, and whether the account
// is one of them.
func had(emoji string, count int, own bool) tg.ReactionCount {
	one := tg.ReactionCount{Reaction: &tg.ReactionEmoji{Emoticon: emoji}, Count: count}
	if own {
		one.SetChosenOrder(0) // the first it chose: a flag says it is there, never its value
	}
	return one
}

func setOf(results ...tg.ReactionCount) tg.MessageReactions {
	return tg.MessageReactions{Results: results}
}

// between is the set of a chat of two, with who left what in it, or without.
func (b *bridge) between(named bool, own, theirs []string) tg.MessageReactions {
	var set tg.MessageReactions
	var recent []tg.MessagePeerReaction
	for _, emoji := range theirs {
		count := 1
		if slices.Contains(own, emoji) {
			count = 2
		}
		set.Results = append(set.Results, had(emoji, count, count == 2))
		recent = append(recent, thumb(bea.ID, emoji, b.date()))
	}
	for _, emoji := range own {
		if !slices.Contains(theirs, emoji) {
			set.Results = append(set.Results, had(emoji, 1, true))
		}
		recent = append(recent, thumb(testUser, emoji, b.date()))
	}
	if named && len(recent) > 0 {
		set.CanSeeList = true
		set.SetRecentReactions(recent)
	}
	return set
}

// reactedTo is the edit nobody made with which Telegram says a message's reactions outside
// the `-100` chats: the message as it stands, with none of them when nobody has any.
func (b *bridge) reactedTo(msg *tg.Message, set tg.MessageReactions) tg.UpdateClass {
	now := *msg
	now.SetEditDate(b.date())
	now.EditHide = true
	if len(set.Results) > 0 {
		now.SetReactions(set)
	}
	return &tg.UpdateEditMessage{Message: &now}
}

// reactions are the reactions the stream says of one message, and that it says no more.
func (b *bridge) reactions(session *Session, id string) string {
	b.t.Helper()
	all := b.says(session)
	if len(all.Edits) > 0 {
		b.t.Errorf("a reaction said an edit: %s", jsonOf(b.t, all.Edits))
	}
	var said []string
	for _, line := range all.Messages {
		var data struct{ Action, Name string }
		decode(b.t, line.Content.Data, &data)
		if line.Content.Kind != "reaction" || line.Content.ReMessageID != id {
			b.t.Errorf("beside a reaction to %s it says %s", id, jsonOf(b.t, line))
		}
		said = append(said, line.SenderAddress+" "+data.Action+" "+data.Name)
	}
	return strings.Join(said, "; ")
}

// The account reacts to its own message from its phone, and takes it back there. Telegram
// tells its other devices with an edit nobody made, whose set names nobody. Catches the
// account's own reaction never told.
func TestAReactionFromTheAccountsPhone(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	mine := b.wrote(5, withBea(), testUser, "see you there")
	b.hears(session, message(mine))
	b.says(session)

	b.pass(time.Minute)
	heart := b.reactedTo(mine, setOf(had("❤", 1, true)))
	b.hears(session, heart)
	said := b.says(session)
	if len(said.Messages) != 1 || len(said.Edits) != 0 {
		t.Fatalf("the account's reaction said %s", jsonOf(t, said))
	}
	want := fmt.Sprintf(`{"external_id":"tgd.777000111.5001.5/reaction/777000111/❤/%d","conversation_address":"5001","sender_address":"777000111","sender_name":"Ana Test","conversation_name":"Bea Ruiz",`+
		`"content":{"version":"1","type":"data","kind":"reaction","data":{"action":"added","name":"❤","unicode":"❤"},"re_message_id":"tgd.777000111.5001.5"},`+
		`"status":{"sent":"%[2]s"},"timestamp":"%[2]s"}`, b.date(), stamp(b.now()))
	if got := jsonOf(t, said.Messages[0]); got != want {
		t.Errorf("the account's reaction is\n%s\nnot\n%s", got, want)
	}

	b.pass(time.Minute)
	b.restart()
	session = b.Get(testKey)
	b.answering(session)
	b.hears(session, heart, &tg.UpdateMessageReactions{Peer: withBea(), MsgID: 5, Reactions: setOf(had("❤", 1, true))})
	if got := b.reactions(session, external(beaChat, 5)); got != "" {
		t.Errorf("heard again it said %q", got)
	}
	b.hears(session, b.reactedTo(mine, setOf()))
	if got := b.reactions(session, external(beaChat, 5)); got != "777000111 removed ❤" {
		t.Errorf("taken back on the phone it said %q", got)
	}
}

// In a chat of two, what the account did not choose is the other side's, on whoever's
// message, whichever update brings the set and whether or not it names them. Catches a
// reaction let go for want of a name, and one given to the wrong one of the two.
func TestWhoReactedInADirectChat(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	type reactedMessage struct {
		what  string
		msg   *tg.Message
		named bool
		edit  bool
	}
	var all []reactedMessage
	for id, author := range map[int]int64{10: testUser, 20: bea.ID} {
		for i, named := range []bool{false, true} {
			for j, edit := range []bool{false, true} {
				all = append(all, reactedMessage{
					fmt.Sprintf("on %d's message, named %v, as an edit %v", author, named, edit),
					b.wrote(id+2*i+j, withBea(), author, "hi"), named, edit,
				})
			}
		}
	}
	for _, one := range all {
		b.hears(session, message(one.msg))
	}
	b.says(session)
	for _, step := range []struct {
		what        string
		own, theirs []string
		says        string
	}{
		{"the other side reacts", nil, []string{"👍"}, "5001 added 👍"},
		{"the account, with the same", []string{"👍"}, []string{"👍"}, "777000111 added 👍"},
		{"it changes it for another", []string{"❤"}, []string{"👍"}, "777000111 removed 👍; 777000111 added ❤"},
		{"the other side takes its own back", []string{"❤"}, nil, "5001 removed 👍"},
		{"several each", []string{"❤", "🔥"}, []string{"❤", "🎉"}, "5001 added ❤; 5001 added 🎉; 777000111 added 🔥"},
		{"heard again", []string{"❤", "🔥"}, []string{"❤", "🎉"}, ""},
		{"both change", []string{"🎉"}, []string{"🔥"}, "5001 removed ❤; 5001 removed 🎉; 777000111 removed ❤; 777000111 removed 🔥; 5001 added 🔥; 777000111 added 🎉"},
		{"nobody any more", nil, nil, "5001 removed 🔥; 777000111 removed 🎉"},
	} {
		b.pass(time.Minute)
		if step.says == "" {
			b.restart()
			session = b.Get(testKey)
			b.answering(session)
		}
		for _, one := range all {
			set := b.between(one.named, step.own, step.theirs)
			if one.edit {
				b.hears(session, b.reactedTo(one.msg, set))
			} else {
				b.hears(session, &tg.UpdateMessageReactions{Peer: withBea(), MsgID: one.msg.ID, Reactions: set})
			}
			if got := b.reactions(session, external(beaChat, one.msg.ID)); got != step.says {
				t.Errorf("%s, %s: it said %q, not %q", step.what, one.what, got, step.says)
			}
		}
	}
}

// A set that leaves out which are the account's own (`min`) takes nothing back, and gives
// neither side what the other may have. What it lets go, the log says, naming nobody.
// Catches the account's own reaction said as the other side's.
func TestASetThatDoesNotSayWhichAreTheAccounts(t *testing.T) {
	b := newBridge(t)
	var kept bytes.Buffer
	b.Manager.log = newLogger(&kept, "INFO")
	session, _ := b.talking("acme")
	least := func(results ...tg.ReactionCount) tg.UpdateClass {
		set := setOf(results...)
		set.Min = true
		return &tg.UpdateMessageReactions{Peer: withBea(), MsgID: 5, Reactions: set}
	}
	b.hears(session, message(b.wrote(5, withBea(), testUser, "hi")),
		&tg.UpdateMessageReactions{Peer: withBea(), MsgID: 5, Reactions: setOf(had("❤", 1, true))})
	b.says(session)
	b.hears(session, least(had("❤", 1, false)))
	if got := b.reactions(session, external(beaChat, 5)); got != "" {
		t.Errorf("a set that leaves out whose they are said %q", got)
	}
	b.hears(session, least(had("❤", 2, false)))
	if got := b.reactions(session, external(beaChat, 5)); got != "5001 added ❤" {
		t.Errorf("one both have said %q", got)
	}
	if kept.Len() != 0 {
		t.Errorf("with nothing let go the log says %s", kept.String())
	}
	b.hears(session, least(had("❤", 2, false), had("🔥", 1, false)))
	if got := b.reactions(session, external(beaChat, 5)); got != "" {
		t.Errorf("one that may be either's said %q", got)
	}
	b.hears(session, least(had("❤", 2, false), had("🔥", 1, false), had("👍", 1, false)))
	line := kept.String()
	if n := strings.Count(line, "\n"); n != 1 {
		t.Errorf("of one chat the log says it %d times", n)
	}
	for _, words := range []string{"kind=direct", "counted=3", "told=2", "min=true"} {
		if !strings.Contains(line, words) {
			t.Errorf("the log does not say %s: %s", words, line)
		}
	}
	for _, who := range []string{testAddress, beaChat, "Bea", "🔥"} {
		if strings.Contains(line, who) {
			t.Errorf("the log says %q: %s", who, line)
		}
	}
}

// Telegram says the reactions of a basic group with an edit too, a service message's
// included, and those of a `-100` chat never: there the edit that comes with a first
// reaction carries none. Catches a group's reactions never told, and everybody's taken
// back by an edit that only left them out.
func TestReactionsComeWithEditsOutsideChannels(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	inGroup, inSuper := b.wrote(5, inTeam(), testUser, "hi"), b.wrote(6, inForum(), testUser, "hi")
	b.hears(session, message(inGroup), &tg.UpdateNewChannelMessage{Message: inSuper})
	b.says(session)

	b.hears(session, b.reactedTo(inGroup, b.reactedBy(inTeam(), 5, map[int64][]string{carl.ID: {"👍"}}).Reactions))
	if got := b.reactions(session, external(teamChat, 5)); got != "5002 added 👍" {
		t.Errorf("a group's reaction said %q", got)
	}
	b.hears(session, b.reactedTo(inGroup, setOf()))
	if got := b.reactions(session, external(teamChat, 5)); got != "5002 removed 👍" {
		t.Errorf("a group's reaction taken back said %q", got)
	}

	timer := &tg.MessageService{ID: 7, PeerID: withBea(), Date: b.date(), Action: &tg.MessageActionSetMessagesTTL{Period: 60}}
	timer.SetReactions(setOf(had("🎉", 1, true)))
	b.hears(session, &tg.UpdateEditMessage{Message: timer})
	if got := b.reactions(session, external(beaChat, 7)); got != "777000111 added 🎉" {
		t.Errorf("a reaction to a service message said %q", got)
	}
	b.hearsItself(session)
	when(f, func(req *tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		b.pass(time.Second) // the line has a second of its own, which the dispatch is to know
		timer := *timer
		timer.SetReactions(setOf(had("🔥", 1, true)))
		users, chats := everybody()
		return &tg.Updates{Updates: []tg.UpdateClass{&tg.UpdateEditMessage{Message: &timer}}, Users: users, Chats: chats}, nil
	})
	answer := b.dispatch(session, "", saying(beaChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.5001.7","data":{"action":"added","unicode":"🔥"}}`))
	if lines := b.says(session).Messages; len(lines) != 2 || lines[1].ExternalID != answer.ID {
		t.Errorf("one sent to it answered %s, and the stream says %s", answer.raw, jsonOf(t, lines))
	}

	b.hears(session, b.reactedBy(inForum(), 6, map[int64][]string{carl.ID: {"👍"}}))
	b.says(session)
	bare := *inSuper
	bare.SetEditDate(b.date())
	bare.EditHide = true
	b.hears(session, &tg.UpdateEditChannelMessage{Message: &bare})
	if got := b.reactions(session, external(forumChat, 6)); got != "" {
		t.Errorf("a supergroup's edit with no reactions said %q", got)
	}
}

// A message its author edited, and somebody then reacted to, comes with the date of that
// edit, and nothing of it is news but the reaction. Catches an edit said again for every
// reaction.
func TestAReactionToAnEditedMessageIsNoEdit(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	msg := b.wrote(5, withBea(), testUser, "first")
	b.hears(session, message(msg))
	edited := *msg
	edited.Message = "second"
	edited.SetEditDate(b.date() + 3)
	b.hears(session, &tg.UpdateEditMessage{Message: &edited})
	if said := b.says(session); len(said.Edits) != 1 {
		t.Fatalf("an edit said %s", jsonOf(t, said))
	}
	reacted := edited
	reacted.SetReactions(setOf(had("👍", 1, false)))
	b.hears(session, &tg.UpdateEditMessage{Message: &reacted})
	if got := b.reactions(session, external(beaChat, 5)); got != "5001 added 👍" {
		t.Errorf("a reaction to an edited message said %q", got)
	}
	b.hears(session, &tg.UpdateEditMessage{Message: &reacted})
	if got := b.reactions(session, external(beaChat, 5)); got != "" {
		t.Errorf("heard again it said %q", got)
	}
}

// A message the bridge missed is caught up as it stands, the reactions on it included.
// Catches those left while the bridge was down.
func TestAMissedMessageComesWithItsReactions(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	direct, group := b.wrote(5, withBea(), testUser, "hi"), b.wrote(6, inForum(), testUser, "hi")
	direct.SetReactions(setOf(had("❤", 1, true), had("👍", 1, false)))
	group.SetReactions(b.reactedBy(inForum(), 6, map[int64][]string{carl.ID: {"👍"}}).Reactions)
	b.hears(session, message(direct), &tg.UpdateNewChannelMessage{Message: group})
	var said []string
	for _, line := range b.says(session).Messages {
		id, _, _ := strings.Cut(line.ExternalID, "/reaction/")
		said = append(said, strings.TrimPrefix(id, "tgd.777000111.")+" "+line.Content.Kind+" "+line.SenderAddress)
	}
	want := []string{
		"5001.5 text 777000111", "5001.5 reaction 5001", "5001.5 reaction 777000111",
		"-1000000007001.6 text 777000111", "-1000000007001.6 reaction 5002",
	}
	if !slices.Equal(said, want) {
		t.Errorf("caught up it said %q, not %q", said, want)
	}
}

// Saved Messages is the chat of two with the account on both sides: whatever is there is
// its own, as a tag or not. Catches a tag said twice, or as nobody's.
func TestATagIsTheAccountsOwn(t *testing.T) {
	for _, tags := range []bool{true, false} {
		b := newBridge(t)
		session, _ := b.talking("acme")
		saved := b.wrote(5, withMe(), testUser, "to myself")
		b.hears(session, message(saved))
		b.says(session)
		set := setOf(had("👍", 1, true), had("❤", 1, false))
		set.ReactionsAsTags = tags
		b.hears(session, b.reactedTo(saved, set), &tg.UpdateMessageReactions{Peer: withMe(), MsgID: 5, Reactions: set})
		if got := b.reactions(session, external(testAddress, 5)); got != "777000111 added 👍; 777000111 added ❤" {
			t.Errorf("tags %v: they said %q", tags, got)
		}
		b.hears(session, b.reactedTo(saved, setOf()))
		if got := b.reactions(session, external(testAddress, 5)); got != "777000111 removed 👍; 777000111 removed ❤" {
			t.Errorf("tags %v: taken off they said %q", tags, got)
		}
	}
}

// The past says a direct chat's reactions as the live did, under the same ids: one with no
// date of Telegram's keeps the one it was said with. One the bridge never said is as old as
// its message. Catches a reaction read twice as two.
func TestThePastHasADirectChatsReactions(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.readsTo(9)
	users, chats := everybody()
	live, before := b.wrote(5, withBea(), testUser, "hi"), b.wrote(4, withBea(), bea.ID, "hi")
	b.hears(session, message(live))
	b.says(session)
	b.pass(time.Minute)
	b.hears(session, b.reactedTo(live, setOf(had("❤", 1, true))))
	said := b.says(session).Messages
	if len(said) != 1 {
		t.Fatalf("a reaction said %s", jsonOf(t, said))
	}
	live.SetReactions(setOf(had("❤", 1, true)))
	before.SetReactions(setOf(had("👍", 2, true)))
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		if req.OffsetID != 0 {
			return &tg.MessagesMessages{}, nil
		}
		return &tg.MessagesMessages{Users: users, Chats: chats, Messages: []tg.MessageClass{live, before}}, nil
	})
	b.pass(time.Hour)
	page, code, raw := b.page(beaChat, "")
	if code != 200 {
		t.Fatalf("the page is %d %s", code, raw)
	}
	var past []string
	for _, line := range page.Batch.Messages {
		if line.Content.Kind == "reaction" {
			past = append(past, line.ExternalID)
		}
	}
	want := []string{
		fmt.Sprintf("tgd.777000111.5001.4/reaction/777000111/👍/%d", before.Date),
		fmt.Sprintf("tgd.777000111.5001.4/reaction/5001/👍/%d", before.Date),
		said[0].ExternalID,
	}
	if !slices.Equal(past, want) {
		t.Errorf("the past says %q, not %q", past, want)
	}

	// and what history told first is no news live
	if code, _, _ := b.asksHistory(beaChat, `{"count":10}`); code != 202 {
		t.Fatalf("a request answers %d", code)
	}
	b.ends(session)
	b.says(session)
	b.hears(session, b.reactedTo(before, setOf(had("👍", 2, true))))
	if got := b.reactions(session, external(beaChat, 4)); got != "" {
		t.Errorf("what the past had said, live says %q", got)
	}
}

// A reaction in a direct chat has its place in the account's sequence. One sent moves the
// session past it, so the next is no gap; and one made while the bridge was down comes with
// what it missed. All as gotd reads it off the wire. Catches a catch-up for every reaction
// sent, and a reaction from the phone lost to a restart.
func TestReactionsAreInTheAccountsSequence(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.met(session)
	caughtUp := func() int { return f.count("updates.getDifference") }
	eventually(t, "the start's catch-up", func() bool { return caughtUp() >= 1 })
	mine := b.wrote(5, withBea(), testUser, "hi")
	f.push(session.Device, &tg.UpdateNewMessage{Message: mine, Pts: 11, PtsCount: 1})
	eventually(t, "the message", func() bool { return len(b.batches(session)) > 0 })
	b.says(session)
	at := func(pts int, results ...tg.ReactionCount) *tg.UpdateEditMessage {
		update := b.reactedTo(mine, setOf(results...)).(*tg.UpdateEditMessage)
		update.Pts, update.PtsCount = pts, 1
		return update
	}
	says := func(what, want string) {
		t.Helper()
		eventually(t, what, func() bool { return len(b.batches(session)) > 0 })
		if got := b.reactions(session, external(beaChat, 5)); got != want {
			t.Errorf("%s said %q, not %q", what, got, want)
		}
	}
	users, chats := everybody()
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		return &tg.Updates{Updates: []tg.UpdateClass{at(12, had("❤", 1, true))}, Users: users, Chats: chats, Date: b.date()}, nil
	})
	before := caughtUp()
	if answer := b.dispatch(session, "", saying(beaChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.5001.5","data":{"action":"added","unicode":"❤️"}}`)); answer.code != 200 {
		t.Fatalf("the reaction answered %d %s", answer.code, answer.raw)
	}
	says("a reaction sent", "777000111 added ❤")
	eventually(t, "the place moves", func() bool {
		state, _, _ := session.sync.GetState(b.ctx, 0)
		return state.Pts == 12
	})
	f.push(session.Device, at(13))
	says("taken back on the phone", "777000111 removed ❤")
	if n := caughtUp() - before; n != 0 {
		t.Errorf("Telegram was asked %d times for what was missed", n)
	}

	when(f, func(req *tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		if req.Pts >= 14 {
			return &tg.UpdatesDifferenceEmpty{Date: b.date(), Seq: 1}, nil
		}
		return &tg.UpdatesDifference{
			OtherUpdates: []tg.UpdateClass{at(14, had("👍", 2, true))}, Users: users, Chats: chats,
			State: tg.UpdatesState{Pts: 14, Date: b.date(), Seq: 1},
		}, nil
	})
	b.restart()
	session = b.Get(testKey)
	says("both, while the bridge was down", "5001 added 👍; 777000111 added 👍")
}

// told is where a session hears of its updates, saying when it was handed one.
type told struct {
	updateSink
	handed chan struct{}
}

func (to told) Handle(ctx context.Context, u tg.UpdatesClass) error {
	err := to.updateSink.Handle(ctx, u)
	to.handed <- struct{}{}
	return err
}

// The account reacts in a group, and somebody else just before and just after it, while the
// session takes something else in. Nobody takes anything back, and nobody is said to: not when
// the answer is handed over between the two, nor when Telegram sends it behind the newer.
// Catches a set taken in twice, or behind a newer one.
func TestAReactionSentUndoesNobodys(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.met(session)
	eventually(t, "the start's catch-up", func() bool { return f.count("updates.getDifference") >= 1 })
	handed := make(chan struct{}, 10)
	session.link.mu.Lock()
	updates := session.link.updates
	session.link.updates = told{updates, handed}
	session.link.mu.Unlock()
	hand := func(update tg.UpdateClass) {
		t.Helper()
		users, chats := everybody()
		if err := updates.Handle(b.ctx, &tg.Updates{Updates: []tg.UpdateClass{update}, Users: users, Chats: chats, Date: b.date()}); err != nil {
			t.Fatal(err)
		}
	}
	when(f, func(req *tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		users, chats := everybody()
		set := b.reactedBy(inTeam(), req.MsgID, map[int64][]string{bea.ID: {"❤"}, testUser: {"👍"}})
		return &tg.Updates{Updates: []tg.UpdateClass{set}, Users: users, Chats: chats, Date: b.date()}, nil
	})
	for n, behind := range []bool{false, true} {
		id := 5 + n
		newer := b.reactedBy(inTeam(), id, map[int64][]string{bea.ID: {"❤"}, testUser: {"👍"}, carl.ID: {"👍"}})
		session.taking.Lock()
		hand(b.reactedBy(inTeam(), id, map[int64][]string{bea.ID: {"❤"}}))
		if behind {
			hand(newer)
		}
		answers := make(chan dispatched, 1)
		go func() {
			answers <- b.dispatch(session, "", saying(teamChat, `{"type":"data","kind":"reaction","re_message_id":"`+external(teamChat, id)+`","data":{"action":"added","unicode":"👍"}}`))
		}()
		select {
		case <-handed:
		case <-time.After(5 * time.Second):
			t.Errorf("behind %v: the answer is not handed to the session's updates", behind)
		}
		if !behind {
			hand(newer)
		}
		session.taking.Unlock()
		answer := <-answers
		hand(&tg.UpdateNewMessage{Message: b.wrote(90+n, inTeam(), testUser, "after it"), Pts: 11 + n, PtsCount: 1})
		var said []string
		eventually(t, "what came after", func() (after bool) {
			for _, line := range b.says(session).Messages {
				if line.Content.Kind != "reaction" {
					after = true
					continue
				}
				var data struct{ Action, Name string }
				decode(t, line.Content.Data, &data)
				said = append(said, line.SenderAddress+" "+data.Action+" "+data.Name)
				if line.SenderAddress == testAddress && line.ExternalID != answer.ID {
					t.Errorf("behind %v: answered %s, and the stream says %s", behind, answer.raw, line.ExternalID)
				}
			}
			return after
		})
		slices.Sort(said)
		if want := []string{"5001 added ❤", "5002 added 👍", "777000111 added 👍"}; !slices.Equal(said, want) {
			t.Errorf("behind %v: it said %q, not %q", behind, said, want)
		}
	}
}

// Reactions sent in a row into a direct chat, one of them put again, all in one second, past
// an update that never comes: each is said once, in their order, under the id its dispatch
// answered. Catches one said again when what was missed is asked for, and an id used twice.
func TestReactionsSentPastAMissingUpdate(t *testing.T) {
	b, f := newWiredBridge(t)
	session := b.signIn(f, "acme")
	b.met(session)
	eventually(t, "the start's catch-up", func() bool { return f.count("updates.getDifference") >= 1 })
	mine := b.wrote(5, withBea(), testUser, "hi")
	f.push(session.Device, &tg.UpdateNewMessage{Message: mine, Pts: 11, PtsCount: 1})
	eventually(t, "the message", func() bool { return len(b.batches(session)) > 0 })
	b.says(session)

	var mu sync.Mutex
	var sent []tg.MessageReactions // the first at 13: nobody brings 12
	at := func(n int) tg.UpdateClass {
		update := b.reactedTo(mine, sent[n]).(*tg.UpdateEditMessage)
		update.Pts, update.PtsCount = 13+n, 1
		return update
	}
	when(f, func(req *tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		mu.Lock()
		defer mu.Unlock()
		sent = append(sent, setOf(had(req.Reaction[0].(*tg.ReactionEmoji).Emoticon, 1, true)))
		users, chats := everybody()
		return &tg.Updates{Updates: []tg.UpdateClass{at(len(sent) - 1)}, Users: users, Chats: chats, Date: b.date()}, nil
	})
	when(f, func(req *tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		mu.Lock()
		defer mu.Unlock()
		missed := &tg.UpdatesDifference{State: tg.UpdatesState{Pts: 12 + len(sent), Date: b.date(), Seq: 1}}
		missed.Users, missed.Chats = everybody()
		for n := range sent {
			if 13+n > req.Pts {
				missed.OtherUpdates = append(missed.OtherUpdates, at(n))
			}
		}
		return missed, nil
	})
	var want, ids []string
	for n, emoji := range []string{"❤", "👍", "❤"} {
		if n > 0 {
			want = append(want, "777000111 removed "+[]string{"❤", "👍"}[n-1])
		}
		want = append(want, "777000111 added "+emoji)
		answer := b.dispatch(session, "", saying(beaChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.5001.5","data":{"action":"added","unicode":"`+emoji+`"}}`))
		if answer.code != 200 {
			t.Fatal(answer.raw)
		}
		ids = append(ids, answer.ID)
		eventually(t, "the place moves", func() bool {
			state, _, _ := session.sync.GetState(b.ctx, 0)
			return state.Pts == 13+n
		})
	}
	var said, under []string
	for _, line := range b.says(session).Messages {
		var data struct{ Action, Name string }
		decode(t, line.Content.Data, &data)
		said = append(said, line.SenderAddress+" "+data.Action+" "+data.Name)
		if data.Action == "added" {
			under = append(under, line.ExternalID)
		}
	}
	if !slices.Equal(said, want) {
		t.Errorf("it said %q, not %q", said, want)
	}
	if !slices.Equal(under, ids) || ids[0] == ids[2] {
		t.Errorf("answered %q, and the stream says %q", ids, under)
	}
}

// One emoji put, taken back and put again, all in one second and past a restart, is a line
// each, and no two have one id. Catches a consumer that reads each id once left without it.
func TestAReactionPutAgainInOneSecond(t *testing.T) {
	for _, named := range []bool{true, false} {
		b := newBridge(t)
		session, _ := b.talking("acme")
		mine := b.wrote(5, withBea(), testUser, "hi")
		b.hears(session, message(mine))
		b.says(session)
		var ids []string
		for n := range 6 {
			theirs, want := []string{"❤"}, "5001 added ❤"
			if n%2 == 1 {
				theirs, want = nil, "5001 removed ❤"
			}
			b.hears(session, b.reactedTo(mine, b.between(named, nil, theirs)))
			for _, line := range b.batches(session) {
				for _, one := range line.Messages {
					ids = append(ids, one.ExternalID)
				}
			}
			if got := b.reactions(session, external(beaChat, 5)); got != want {
				t.Errorf("named %v: the time %d it said %q, not %q", named, n+1, got, want)
			}
			if n == 2 {
				b.restart()
				session = b.Get(testKey)
				b.answering(session)
			}
		}
		slices.Sort(ids)
		if len(slices.Compact(ids)) != 6 {
			t.Errorf("named %v: six lines have the ids %q", named, ids)
		}
	}
}

// What a set does not date has the second its message was last touched, whether the edit
// comes at once or after the bridge was away, or the message itself does. Catches reactions
// all dated when the bridge came back.
func TestAReactionIsAsOldAsTheEditThatBringsIt(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	mine := b.wrote(5, withBea(), testUser, "hi")
	b.hears(session, message(mine))
	b.says(session)
	missed := b.wrote(6, withBea(), testUser, "still there?")
	missed.SetReactions(setOf(had("👍", 1, false)))
	missed.SetEditDate(b.date())
	missed.EditHide = true
	brings := []tg.UpdateClass{b.reactedTo(mine, setOf(had("❤", 1, false))), b.reactedTo(mine, setOf()), message(missed)}
	made := stamp(b.now())
	b.pass(time.Hour)
	for n, what := range []string{"put", "taken back", "on a missed message"} {
		b.hears(session, brings[n])
		lines := b.says(session).Messages
		if len(lines) == 0 {
			t.Fatalf("%s: it said nothing", what)
		}
		if line := lines[len(lines)-1]; line.Content.Kind != "reaction" || line.Timestamp != made {
			t.Errorf("%s at %s, it said %s", what, made, jsonOf(t, line))
		}
	}
}

// A message its author edited is reacted to days later, one the bridge heard and one it
// missed: Telegram shows the edit that brings the reaction, with the date of the author's.
// The reaction is as old as when it was heard. Catches one dated by an edit before it.
func TestAReactionIsNotAsOldAsItsMessagesEdit(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	heard, missed := b.wrote(5, withBea(), testUser, "hi"), b.wrote(6, withBea(), testUser, "hello")
	b.hears(session, message(heard))
	heard.Message = "hello"
	heard.SetEditDate(b.date())
	missed.SetEditDate(b.date())
	b.hears(session, &tg.UpdateEditMessage{Message: heard})
	b.says(session)

	b.pass(72 * time.Hour)
	now := *heard
	now.SetReactions(setOf(had("❤", 1, false)))
	missed.SetReactions(setOf(had("❤", 1, false)))
	for what, update := range map[string]tg.UpdateClass{"one it heard": &tg.UpdateEditMessage{Message: &now}, "one it missed": message(missed)} {
		b.hears(session, update)
		lines := b.says(session).Messages
		if len(lines) == 0 {
			t.Fatalf("%s: it said nothing", what)
		}
		if line := lines[len(lines)-1]; line.Content.Kind != "reaction" || line.Timestamp != stamp(b.now()) {
			t.Errorf("%s: at %s it said %s", what, stamp(b.now()), jsonOf(t, line))
		}
	}
}

// queued is where a busy session with no client hears the answers to its calls: each waits
// until the test has it taken in.
type queued struct {
	inItsTurn
	waiting chan tg.UpdatesClass
}

func (to queued) Handle(_ context.Context, answer tg.UpdatesClass) error {
	to.waiting <- answer
	return nil
}

// reactsBusy has the account send a reaction while its session is busy, which update answers,
// until the dispatch waits no more. It answers what the dispatch did, and what takes the
// answer in.
func (b *bridge) reactsBusy(session *Session, f *fakeTelegram, chat, action string, update tg.UpdateClass) (dispatched, func()) {
	b.t.Helper()
	to := queued{inItsTurn{b, session}, make(chan tg.UpdatesClass, 1)}
	session.link.mu.Lock()
	session.link.updates = to
	session.link.mu.Unlock()
	when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
		users, chats := everybody()
		return &tg.Updates{Updates: []tg.UpdateClass{update}, Users: users, Chats: chats, Date: b.date()}, nil
	})
	answer := b.dispatch(session, "", saying(chat, `{"type":"data","kind":"reaction","re_message_id":"`+external(chat, 6)+`","data":{"action":"`+action+`","unicode":"👍"}}`))
	if answer.code != 200 {
		b.t.Fatal(answer.raw)
	}
	return answer, func() {
		b.t.Helper()
		if err := to.inItsTurn.Handle(b.ctx, <-to.waiting); err != nil {
			b.t.Fatal(err)
		}
	}
}

// The account reacts in a group while its session is busy, for longer than the dispatch
// waits, and somebody else's newer set is taken in before the answer. Nobody took anything
// back. Catches an answer that is one no more once nobody waits for it.
func TestAnAnswerTakenInLateIsStillOne(t *testing.T) {
	t.Parallel()
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	b.hears(session, message(b.wrote(6, inTeam(), bea.ID, "hi")))
	b.says(session)
	answer, takes := b.reactsBusy(session, f, teamChat, "added", b.reactedBy(inTeam(), 6, map[int64][]string{testUser: {"👍"}}))
	b.hears(session, b.reactedBy(inTeam(), 6, map[int64][]string{testUser: {"👍"}, carl.ID: {"👍"}}))
	takes()
	said := b.says(session).Messages
	if len(said) != 2 {
		t.Errorf("it said %s", jsonOf(t, said))
	}
	for _, line := range said {
		if strings.HasSuffix(line.ExternalID, "/removed") || line.SenderAddress == testAddress && line.ExternalID != answer.ID {
			t.Errorf("answered %s, it said %s", answer.ID, jsonOf(t, line))
		}
	}
}

// A reaction Telegram may not date is taken in after its dispatch stopped waiting: the line
// has the id the dispatch answered. Catches an echo its consumer cannot tell for its own.
func TestAReactionTakenInLateHasTheIDAnswered(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		what, chat string
		peer       tg.PeerClass
		action     string
		edit       bool
	}{
		{"taken back in a group", teamChat, inTeam(), "removed", false},
		{"put in a direct chat, by a set of its own", beaChat, withBea(), "added", false},
		{"put in a direct chat, by an edit", beaChat, withBea(), "added", true},
		{"taken back in a direct chat, by an edit", beaChat, withBea(), "removed", true},
	} {
		b := newBridge(t)
		session, f := b.talking("acme")
		b.met(session)
		msg := b.wrote(6, c.peer, testUser, "hi")
		b.hears(session, message(msg))
		set := setOf(had("👍", 1, true))
		if c.action == "removed" {
			b.hears(session, b.reactedBy(c.peer, 6, map[int64][]string{testUser: {"👍"}}))
			set = setOf()
		}
		b.says(session)
		b.pass(time.Minute)
		var update tg.UpdateClass = &tg.UpdateMessageReactions{Peer: c.peer, MsgID: 6, Reactions: set}
		if c.edit {
			update = b.reactedTo(msg, set)
		}
		answer, takes := b.reactsBusy(session, f, c.chat, c.action, update)
		b.pass(3 * time.Second)
		takes()
		if lines := b.says(session).Messages; len(lines) != 1 || lines[0].ExternalID != answer.ID {
			t.Errorf("%s: answered %s, it said %s", c.what, answer.ID, jsonOf(t, lines))
		}
	}
}

// A store of the release before has who reacted and not when each was said to: it is taken
// up as it is. Catches an upgrade that says old reactions again, or does not start.
func TestReactionsOfTheReleaseBefore(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	msg := b.wrote(5, withBea(), testUser, "hi")
	b.hears(session, message(msg), &tg.UpdateMessageReactions{Peer: withBea(), MsgID: 5, Reactions: b.between(true, nil, []string{"👍"})})
	b.says(session)
	b.restart(func() {
		if _, err := b.store.DB.Exec(`alter table bridge_reactions drop column dates`); err != nil {
			t.Fatal(err)
		}
		if err := b.store.createTables(b.ctx); err != nil {
			t.Fatal(err)
		}
	})
	session = b.Get(testKey)
	b.answering(session)
	b.pass(time.Minute)
	b.hears(session, b.reactedTo(msg, setOf(had("👍", 1, false))))
	if got := b.reactions(session, external(beaChat, 5)); got != "" {
		t.Errorf("what the release before had said comes again as %q", got)
	}
	b.hears(session, b.reactedTo(msg, setOf(had("👍", 2, true))))
	if got := b.reactions(session, external(beaChat, 5)); got != "777000111 added 👍" {
		t.Errorf("one more said %q", got)
	}
}

// A reaction sent into a direct chat is the account's, though the answer names nobody and
// comes as an edit: its line has the id the dispatch answered, it is said once, and taken
// back on the phone it is said to be. Catches a reaction sent and not remembered.
func TestAReactionSentIntoADirectChat(t *testing.T) {
	for _, edit := range []bool{true, false} {
		b := newBridge(t)
		session, f := b.talking("acme")
		b.met(session)
		b.hearsItself(session)
		theirs := b.wrote(5, withBea(), bea.ID, "hi")
		b.hears(session, message(theirs))
		b.says(session)
		users, chats := everybody()
		say := func(set tg.MessageReactions) tg.UpdateClass {
			if edit {
				return b.reactedTo(theirs, set)
			}
			return &tg.UpdateMessageReactions{Peer: withBea(), MsgID: 5, Reactions: set}
		}
		when(f, func(req *tg.MessagesSendReactionRequest) (bin.Encoder, error) {
			var set tg.MessageReactions
			for _, one := range req.Reaction {
				set.Results = append(set.Results, had(one.(*tg.ReactionEmoji).Emoticon, 1, true))
			}
			return &tg.Updates{Updates: []tg.UpdateClass{say(set)}, Users: users, Chats: chats}, nil
		})
		react := func(data string) dispatched {
			t.Helper()
			answer := b.dispatch(session, "", saying(beaChat, `{"type":"data","kind":"reaction","re_message_id":"tgd.777000111.5001.5","data":`+data+`}`))
			if answer.code != 200 {
				t.Fatalf("%s answered %d %s", data, answer.code, answer.raw)
			}
			return answer
		}
		heart := `{"action":"added","unicode":"❤️"}`
		sent := react(heart)
		if dated := sent.At == stamp(b.now()); dated != edit {
			t.Errorf("as an edit %v: answered %s", edit, sent.raw)
		}
		lines := b.says(session).Messages
		if len(lines) != 1 || lines[0].ExternalID != sent.ID || lines[0].SenderAddress != testAddress {
			t.Errorf("as an edit %v: answered %s, and the stream says %s", edit, sent.raw, jsonOf(t, lines))
		}
		b.pass(time.Minute)
		b.hears(session, say(setOf(had("❤", 1, true))), b.reactedTo(theirs, setOf(had("❤", 1, true))))
		if got := b.reactions(session, external(beaChat, 5)); got != "" {
			t.Errorf("as an edit %v: its echo said %q", edit, got)
		}
		when(f, func(*tg.MessagesSendReactionRequest) (bin.Encoder, error) {
			return nil, tgerr.New(400, "MESSAGE_NOT_MODIFIED")
		})
		if again := react(heart); again.ID != sent.ID {
			t.Errorf("as an edit %v: sent again, which changes nothing, it is %s and not %s", edit, again.ID, sent.ID)
		}
		b.hears(session, say(setOf()))
		if got := b.reactions(session, external(beaChat, 5)); got != "777000111 removed ❤" {
			t.Errorf("as an edit %v: taken back on the phone it said %q", edit, got)
		}
	}
}
