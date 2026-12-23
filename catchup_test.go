package main

import (
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// catching is a session's catch-up against a fake that answers its calls, the
// session having reached a place an hour ago.
func (b *bridge) catching(session *Session) (*catchUp, *fakeTelegram) {
	b.t.Helper()
	f := newFakeTelegram(b.t)
	if err := session.sync.SetState(b.ctx, 0, updates.State{Pts: 5, Date: int(b.now().Add(-time.Hour).Unix()), Seq: 1}); err != nil {
		b.t.Fatal(err)
	}
	return &catchUp{m: b.Manager, session: session, api: tg.NewClient(f)}, f
}

// When Telegram will not say everything since the session's place, a gap says so
// before gotd goes on: any chat, from then to now. The first place a session ever
// has is no gap. Catches messages lost in silence after a long time away.
func TestACatchUpCutShortIsAGap(t *testing.T) {
	b := newBridge(t)
	fresh := &catchUp{m: b.Manager, session: b.pair("other"), api: tg.NewClient(newFakeTelegram(t))}
	if _, err := fresh.UpdatesGetState(b.ctx); err != nil || len(b.words(fresh.session)) != 0 {
		t.Errorf("a first place said %+v (%v)", b.words(fresh.session), err)
	}

	session := b.pair("acme")
	c, f := b.catching(session)
	when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		return &tg.UpdatesDifferenceTooLong{Pts: 9000}, nil
	})
	if _, err := c.UpdatesGetDifference(b.ctx, &tg.UpdatesGetDifferenceRequest{Pts: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.UpdatesGetState(b.ctx); err != nil { // and a place Telegram refused
		t.Fatal(err)
	}
	words := b.words(session)
	if len(words) != 2 {
		t.Fatalf("the stream says %+v", words)
	}
	for _, word := range words {
		if word.Event != "gap" || word.Extra["cause"] != "too_long" || word.Extra["from"] != stamp(b.now().Add(-time.Hour)) ||
			word.Extra["to"] != stamp(b.now()) || word.Extra["chats"] != nil {
			t.Errorf("the gap is %+v", word)
		}
	}
}

// A chat too far behind is owed a read-back, written before gotd takes the chat's
// new place, and kept across restarts, starting where the chat was first left.
// Catches a bridge that stops between the two, and never reads what it passed over.
func TestAChatTooFarBehindIsOwedAReadBack(t *testing.T) {
	b := newBridge(t)
	session := b.pair("acme")
	c, f := b.catching(session)
	top := 900
	when(f, func(*tg.UpdatesGetChannelDifferenceRequest) (bin.Encoder, error) {
		return &tg.UpdatesChannelDifferenceTooLong{
			Dialog: &tg.Dialog{Peer: &tg.PeerChannel{ChannelID: 77}, TopMessage: top, NotifySettings: tg.PeerNotifySettings{}},
			Chats:  []tg.ChatClass{&tg.Channel{ID: 77, AccessHash: 7, Title: "Team", Megagroup: true, Photo: &tg.ChatPhotoEmpty{}}},
		}, nil
	})
	for _, top = range []int{900, 950} {
		if _, err := c.UpdatesGetChannelDifference(b.ctx, &tg.UpdatesGetChannelDifferenceRequest{
			Channel: &tg.InputChannel{ChannelID: 77, AccessHash: 7}, Filter: &tg.ChannelMessagesFilterEmpty{},
		}); err != nil {
			t.Fatal(err)
		}
	}
	b.restart()
	owed, err := b.store.readBacks(b.ctx, testKey.String())
	if err != nil || len(owed) != 1 || owed[0].chat != channelAddress(77) || owed[0].until != 950 ||
		!owed[0].since.Equal(b.now().Add(-time.Hour)) {
		t.Errorf("owed %+v (%v)", owed, err)
	}
	p, found, err := b.Get(testKey).peers.get(b.ctx, channelAddress(77))
	if err != nil || !found || p.name != "Team" || p.hash != 7 {
		t.Errorf("the chat is held as %+v, %v (%v)", p, found, err)
	}
}

// A flood never fails a catch-up. Catches a chat passed over because Telegram
// asked for a minute.
func TestACatchUpWaitsAFloodOut(t *testing.T) {
	b := newBridge(t)
	slept := b.stillClock()
	c, f := b.catching(b.pair("acme"))
	asked := 0
	when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		if asked++; asked < 3 {
			return nil, tgerr.New(420, "FLOOD_WAIT_60")
		}
		return &tg.UpdatesDifferenceEmpty{}, nil
	})
	if _, err := c.UpdatesGetDifference(b.ctx, &tg.UpdatesGetDifferenceRequest{}); err != nil || *slept != 2*time.Minute {
		t.Errorf("%v after %v", err, *slept)
	}
}
