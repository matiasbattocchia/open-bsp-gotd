package main

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// aPoll is a message of the team's with a poll on it, public or not.
func (b *bridge) aPoll(id int, public bool) (tg.Poll, *tg.Message) {
	poll := tg.Poll{ID: 77, PublicVoters: public, Question: tg.TextWithEntities{Text: "When?"}, Answers: []tg.PollAnswerClass{
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Mon"}, Option: []byte{0xff}},
		&tg.PollAnswer{Text: tg.TextWithEntities{Text: "Tue"}, Option: []byte{0xfe}},
	}}
	msg := b.wrote(id, inTeam(), bea.ID, "")
	msg.SetMedia(&tg.MessageMediaPoll{Poll: poll})
	return poll, msg
}

// A poll that names its voters says each vote as it moves: whose it is, what they
// picked, and nothing picked for one withdrawn. One that names nobody is counted under a
// kind of its own, and whom Telegram leaves out of an answer took nothing back. Catches a
// count read as a vote withdrawn, and a vote said twice.
func TestAVoteIsSomebodysAndACountIsNobodys(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	counted := func(poll tg.Poll, mon, tue int, own string) tg.UpdateClass {
		update := &tg.UpdateMessagePoll{PollID: 77, Results: tg.PollResults{}}
		update.SetPoll(poll)
		update.Results.SetResults([]tg.PollAnswerVoters{
			{Option: []byte{0xff}, Voters: mon, Chosen: own == "Mon"}, {Option: []byte{0xfe}, Voters: tue, Chosen: own == "Tue"},
		})
		return update
	}
	says := func() string {
		t.Helper()
		var said []string
		for _, line := range b.says(session).Messages {
			var vote PollVoteData
			decode(t, line.Content.Data, &vote)
			one := line.Content.Kind + " " + line.SenderAddress + " " + strings.Join(vote.Selected, "+") + " of"
			for _, result := range vote.Results {
				one += " " + result.Option + ":" + strings.Join(result.Voters, "+") + "/" + strings.Repeat("|", result.Votes)
			}
			if line.Content.ReMessageID != external(teamChat, 7) {
				t.Errorf("a vote is on %q", line.Content.ReMessageID)
			}
			said = append(said, one)
		}
		return strings.Join(said, "; ")
	}

	poll, msg := b.aPoll(7, false)
	b.hears(session, message(msg))
	b.says(session)
	b.hears(session, counted(poll, 2, 0, ""))
	if got, want := says(), "poll_tally   of Mon:/|| Tue:/"; got != want {
		t.Errorf("a count of nobody's said %q, not %q", got, want)
	}
	b.hears(session, counted(poll, 2, 1, "Tue"))
	if got, want := says(), "poll_vote 5491155550100 Tue of Mon:/|| Tue:5491155550100/|"; got != want {
		t.Errorf("the account's own vote said %q, not %q", got, want)
	}
	b.hears(session, counted(poll, 2, 0, ""))
	if got, want := says(), "poll_vote 5491155550100  of Mon:/|| Tue:/"; got != want {
		t.Errorf("its vote withdrawn said %q, not %q", got, want)
	}

	poll, _ = b.aPoll(7, true)
	votes := []tg.MessagePeerVoteClass{
		&tg.MessagePeerVote{Peer: withBea(), Option: []byte{0xff}, Date: b.date() + 2},
		&tg.MessagePeerVoteMultiple{Peer: &tg.PeerUser{UserID: carl.ID}, Options: [][]byte{{0xfe}, {0xff}}, Date: b.date() + 1},
	}
	when(f, func(req *tg.MessagesGetPollVotesRequest) (bin.Encoder, error) {
		if votes == nil {
			return nil, tgerr.New(400, "POLL_VOTE_REQUIRED")
		}
		users, _ := everybody()
		page := &tg.MessagesVotesList{Count: len(votes), Users: users, Votes: votes[:1]}
		if req.Offset == "" && len(votes) > 1 {
			page.SetNextOffset("more")
		} else if req.Offset == "more" {
			page.Votes = votes[1:]
		}
		return page, nil
	})
	b.hears(session, counted(poll, 2, 1, ""))
	if got, want := says(), "poll_vote 5001 Mon of Mon:5002+5001/|| Tue:5002/|; poll_vote 5002 Mon+Tue of Mon:5002+5001/|| Tue:5002/|"; got != want {
		t.Errorf("a poll whose voters are named said\n%q, not\n%q", got, want)
	}
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	when(f, func(*tg.MessagesGetPollVotesRequest) (bin.Encoder, error) {
		if votes == nil {
			return nil, tgerr.New(400, "POLL_VOTE_REQUIRED")
		}
		users, _ := everybody()
		return &tg.MessagesVotesList{Count: len(votes), Users: users, Votes: votes}, nil
	})
	votes = votes[1:]
	b.hears(session, counted(poll, 1, 1, ""))
	if got, want := says(), "poll_vote 5001  of Mon:5002/| Tue:5002/|"; got != want {
		t.Errorf("a vote withdrawn said %q, not %q", got, want)
	}
	votes = nil
	b.hears(session, counted(poll, 2, 1, ""))
	if got, want := says(), "poll_tally   of Mon:5002/|| Tue:5002/|"; got != want {
		t.Errorf("a poll whose voters are not told this time said %q, not %q", got, want)
	}
}

// Whom a message mentions are those its text names, an @handle by its address too once
// its owner is met. An answer to the account is an answer, though Telegram marks it a
// mention. Catches a group that calls the account at every reply.
func TestAnAnswerIsNoMention(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	self := *me
	self.Usernames = []tg.Username{{Username: "ana", Active: true}, {Username: "old"}}
	session.learnSelf(&self)
	answer := b.wrote(5, inTeam(), bea.ID, "sure")
	reply := &tg.MessageReplyHeader{}
	reply.SetReplyToMsgID(2)
	answer.SetReplyTo(reply)
	answer.Mentioned = true
	named := b.wrote(6, inTeam(), bea.ID, "@Ana @BEA @who @old")
	named.Mentioned = true
	named.SetEntities([]tg.MessageEntityClass{
		&tg.MessageEntityMention{Offset: 0, Length: 4}, &tg.MessageEntityMention{Offset: 5, Length: 4},
		&tg.MessageEntityMention{Offset: 10, Length: 4}, &tg.MessageEntityMention{Offset: 15, Length: 4},
	})
	b.hears(session, message(answer))
	// said by somebody who came with nobody's name
	b.names(session, nil, nil, message(named))
	said := b.says(session).Messages
	if said[0].Content.Mentions != nil || said[0].Content.ReMessageID != external(teamChat, 2) {
		t.Errorf("an answer mentions %+v", said[0].Content.Mentions)
	}
	want := []Mention{
		{Address: testAddress, Name: "@Ana", Username: "Ana"}, {Address: beaChat, Name: "@BEA", Username: "BEA"},
		{Name: "@who", Username: "who"}, {Name: "@old", Username: "old"},
	}
	if got := said[1].Content.Mentions; !slices.Equal(got, want) {
		t.Errorf("the text names %+v", got)
	}
}

// A line says what tells a person and a chat apart from others: a bot is one, a phone
// is said when Telegram shows it, and a public group goes by its handle, on what it said
// and on what changes it. Catches a public group taken for a private one, and a member
// nobody can recognize.
func TestALineSaysWhoIsABotAndWhatIsPublic(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.hears(session)
	open := *forum
	open.Usernames = []tg.Username{{Username: "forum_old"}, {Username: "forum", Active: true}}
	known := *bea
	known.Phone = "5491166660200"
	edit := b.wrote(5, inForum(), bea.ID, "hey you")
	edit.SetEditDate(b.date())
	b.names(session, []tg.UserClass{&known, bot}, []tg.ChatClass{&open},
		message(b.wrote(5, inForum(), bea.ID, "hey")), &tg.UpdateEditChannelMessage{Message: edit},
		message(&tg.MessageService{ID: 7, PeerID: inForum(), Date: b.date(), Action: &tg.MessageActionPinMessage{}}))
	b.names(session, nil, nil, message(b.wrote(8, inForum(), bea.ID, "still me")), message(b.wrote(9, inForum(), bot.ID, "beep")))
	said := b.says(session)
	for i, want := range []struct {
		phone string
		bot   bool
	}{{phone: known.Phone}, {phone: known.Phone}, {bot: true}} {
		if line := said.Messages[i]; line.SenderPhone != want.phone || line.SenderBot != want.bot || line.ConversationUsername != "forum" {
			t.Errorf("message %d is %s", i, jsonOf(t, line))
		}
	}
	if said.Edits[0].ConversationUsername != "forum" {
		t.Errorf("the edit is %s", jsonOf(t, said.Edits[0]))
	}
	for _, line := range said.Rooms {
		if line.Username != "forum" {
			t.Errorf("a room line is %s", jsonOf(t, line))
		}
	}
}

// A group's name is said before the first message heard of it, once while the bridge
// runs, and not in its past. Catches a consumer that names its groups from the rooms
// feed and has nameless ones.
func TestAGroupIsNamedBeforeItsFirstMessage(t *testing.T) {
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.hears(session, message(b.wrote(1, inTeam(), bea.ID, "a")), message(b.wrote(2, inTeam(), bea.ID, "b")),
		message(b.wrote(3, withBea(), 0, "c")), message(b.wrote(4, inNews(), 0, "d")))
	first := b.items(session)[0]
	if got, want := strings.ReplaceAll(string(first.Body), stamp(b.now()), "T"), `"rooms":[{"address":"-4001","name":"Team","timestamp":"T","members":4}]`; !strings.Contains(got, want) {
		t.Errorf("the first item is %s, not %s", got, want)
	}
	if rooms := b.says(session).Rooms; len(rooms) != 1 {
		t.Errorf("it said %s", jsonOf(t, rooms))
	}
	b.hears(session, message(b.wrote(5, inTeam(), bea.ID, "e")))
	if rooms := b.says(session).Rooms; len(rooms) != 0 {
		t.Errorf("then it said %s", jsonOf(t, rooms))
	}
}

// A line of the past carries the past's marks, and says when it was edited: whether its
// chat is silenced today is nothing of its. Catches an old room line hidden by a mute of
// today's, and an edited text read as the first.
func TestThePastCarriesNoMarksOfToday(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.readsTo(0)
	b.hears(session, &tg.UpdateNotifySettings{Peer: &tg.NotifyPeer{Peer: inTeam()}, NotifySettings: muteUntil(MUTED_FOREVER)})
	b.drain(session)
	edited := b.wrote(3, inTeam(), bea.ID, "since changed")
	edited.SetEditDate(b.date() + 60)
	counted := b.wrote(4, inTeam(), bea.ID, "as it was") // by a reaction or a view
	counted.SetEditDate(b.date() + 60)
	counted.EditHide = true
	when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
		if req.OffsetID != 0 {
			return &tg.MessagesMessages{}, nil
		}
		users, chats := everybody()
		return &tg.MessagesMessages{Users: users, Chats: chats, Messages: []tg.MessageClass{
			counted, edited, &tg.MessageService{ID: 2, PeerID: inTeam(), Date: b.date(), Action: &tg.MessageActionPinMessage{}},
		}}, nil
	})
	page, code, raw := b.page(teamChat, "")
	if code != 200 || len(page.Batch.Messages) != 2 || len(page.Batch.Rooms) != 1 {
		t.Fatalf("the page is %d %s", code, raw)
	}
	if room := page.Batch.Rooms[0]; room.Muted || room.Archived {
		t.Errorf("a room line of the past is %s", jsonOf(t, room))
	}
	if at := page.Batch.Messages[0].EditedAt; at != stamp(b.now().Add(time.Minute)) || page.Batch.Messages[1].EditedAt != "" {
		t.Errorf("the past is %s", raw)
	}
}
