package main

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// theGroups are the two kinds Telegram has: a basic group and a supergroup.
var theGroups = map[string]tg.PeerClass{teamChat: inTeam(), forumChat: inForum()}

// letting is everybody's chats, the groups' members under those default rights.
func letting(banned tg.ChatBannedRights) []tg.ChatClass {
	_, chats := everybody()
	chats[0].(*tg.Chat).SetDefaultBannedRights(banned)
	chats[1].(*tg.Channel).SetDefaultBannedRights(banned)
	return chats
}

func onlyAdmins(only bool) tg.ChatBannedRights { return tg.ChatBannedRights{SendMessages: only} }

// announces is what a line or an answer says of who may send: true, false, or nothing.
func announces(raw string) string {
	for _, said := range []string{"true", "false"} {
		if strings.Contains(raw, `announce":`+said) {
			return said
		}
	}
	if strings.Contains(raw, "announce") {
		return raw
	}
	return "nothing"
}

// announcedBy is what a message of hers in a chat, and then an edit of it, say of who may
// send, in updates that name those chats alone.
func (b *bridge) announcedBy(session *Session, chat tg.PeerClass, id int, chats []tg.ChatClass) (message, edit string) {
	b.t.Helper()
	users := []tg.UserClass{bea}
	b.names(session, users, chats, &tg.UpdateNewMessage{Message: b.wrote(id, chat, bea.ID, "hey")})
	edited := b.wrote(id, chat, bea.ID, "hey you")
	edited.SetEditDate(b.date())
	b.names(session, users, chats, &tg.UpdateEditMessage{Message: edited})
	said := b.says(session)
	if len(said.Messages) != 1 || len(said.Edits) != 1 {
		b.t.Fatalf("a message and its edit said %s", jsonOf(b.t, said))
	}
	return announces(jsonOf(b.t, said.Messages[0])), announces(jsonOf(b.t, said.Edits[0]))
}

// listsLetting is lists, the groups' members under the default rights of that moment.
func (f *fakeTelegram) listsLetting(b *bridge, banned func() tg.ChatBannedRights) {
	f.lists(b)
	list := f.answers["messages.getDialogs"]
	f.answers["messages.getDialogs"] = func(req bin.Object, key string) (bin.Encoder, error) {
		answer, err := list(req, key)
		if listed := answer.(*tg.MessagesDialogs); len(listed.Dialogs) > 0 {
			listed.Chats = letting(banned())
		}
		return answer, err
	}
}

// Whether only a group's admins may send is said wherever its other facts are: on a
// message, an edit and what comes of its history, in one chat and in the list of chats;
// true, or false, as Telegram last said, also to a line whose update does not name the
// group, and to one after a restart. The group's own line says it only as it moves.
// Catches a consumer that learns it only when it changes, and one told the old setting
// by the first message after a change.
func TestAGroupSaysWhetherOnlyItsAdminsMaySend(t *testing.T) {
	for chat, peer := range theGroups {
		for _, first := range []bool{true, false} {
			t.Run(fmt.Sprint(chat, " first ", first), func(t *testing.T) {
				b := newBridge(t)
				session, f := b.talking("acme")
				b.met(session)
				only, id := first, 0
				lists := func() {
					f.listsLetting(b, func() tg.ChatBannedRights { return onlyAdmins(only) })
					f.readsTo(0)
					when(f, func(req *tg.MessagesGetHistoryRequest) (bin.Encoder, error) {
						users, _ := everybody()
						if req.OffsetID != 0 {
							return &tg.MessagesMessages{}, nil
						}
						return &tg.MessagesMessages{Users: users, Chats: letting(onlyAdmins(only)), Messages: []tg.MessageClass{b.wrote(1, peer, bea.ID, "m1")}}, nil
					})
				}
				lines := func(when string, chats []tg.ChatClass) {
					t.Helper()
					id++
					want := fmt.Sprint(only)
					if message, edit := b.announcedBy(session, peer, 100+id, chats); message != want || edit != want {
						t.Errorf("%s, a message says %s and its edit %s, want %s", when, message, edit, want)
					}
				}
				answers := func(when string) {
					t.Helper()
					want := fmt.Sprint(only)
					if code, body := b.read("/chats/" + chat); code != 200 || announces(body) != want {
						t.Errorf("%s, the chat is %d %s, want %s", when, code, body, want)
					}
					var list struct {
						Chats []chatListing `json:"chats"`
					}
					code, body := b.read("/chats")
					decode(t, []byte(body), &list)
					found := false
					for _, one := range list.Chats {
						if one.Address == chat {
							found = true
							if got := announces(jsonOf(t, one)); got != want {
								t.Errorf("%s, the list says %s, want %s", when, got, want)
							}
						}
					}
					if !found {
						t.Errorf("%s, the list is %d %s", when, code, body)
					}
					page, code, raw := b.page(chat, "")
					if code != 200 || len(page.Batch.Messages) != 1 || announces(jsonOf(t, page.Batch.Messages[0])) != want {
						t.Errorf("%s, its history is %d %s, want %s", when, code, raw, want)
					}
				}

				lists()
				lines("named", letting(onlyAdmins(only)))
				lines("not named", nil)
				answers("heard of")

				only = !only
				b.names(session, nil, nil, &tg.UpdateChatDefaultBannedRights{Peer: peer, DefaultBannedRights: onlyAdmins(only)})
				if said := b.says(session); len(said.Rooms) != 1 || announces(jsonOf(t, said.Rooms[0])) != fmt.Sprint(only) {
					t.Errorf("the change says %s", jsonOf(t, said.Rooms))
				}
				lines("changed, and not named since", nil)
				answers("changed")
				b.names(session, []tg.UserClass{bea}, nil, &tg.UpdateNewMessage{Message: &tg.MessageService{
					ID: 50, PeerID: peer, FromID: &tg.PeerUser{UserID: bea.ID}, Date: b.date(), Action: &tg.MessageActionChatEditTitle{Title: "Us"}}})
				if said := b.says(session); len(said.Rooms) != 1 || announces(jsonOf(t, said.Rooms[0])) != "nothing" {
					t.Errorf("a change of its name says %s", jsonOf(t, said.Rooms))
				}

				b.restart()
				session = b.Get(testKey)
				f = b.answering(session)
				lists()
				lines("restarted, and not named since", nil)
				answers("restarted")
			})
		}
	}
}

// A group is its admins' alone to write in when its default rights keep the members from
// sending messages, or text, whichever way the app that set them says it: on the line of
// the change as on every other. A medium's right that moves, whose update says all of
// them, leaves it as it was. Catches a group closed from Telegram's own apps, which ban
// text and each kind of medium, said to be open.
func TestAGroupsRightsKeepItsMembersFromWriting(t *testing.T) {
	for name, of := range map[string]struct {
		banned tg.ChatBannedRights
		want   string
	}{
		"nothing banned":     {tg.ChatBannedRights{}, "false"},
		"messages":           {tg.ChatBannedRights{SendMessages: true}, "true"},
		"text":               {tg.ChatBannedRights{SendPlain: true}, "true"},
		"messages and text":  {tg.ChatBannedRights{SendMessages: true, SendPlain: true}, "true"},
		"photos":             {tg.ChatBannedRights{SendPhotos: true}, "false"},
		"text, and photos":   {tg.ChatBannedRights{SendPlain: true, SendPhotos: true}, "true"},
		"its info, no words": {tg.ChatBannedRights{ChangeInfo: true}, "false"},
	} {
		for chat, peer := range theGroups {
			t.Run(name+" in "+chat, func(t *testing.T) {
				b := newBridge(t)
				session, _ := b.talking("acme")
				b.met(session)
				if message, edit := b.announcedBy(session, peer, 1, letting(of.banned)); message != of.want || edit != of.want {
					t.Errorf("a message says %s and its edit %s, want %s", message, edit, of.want)
				}
				medium := of.banned
				medium.SendDocs = true
				other := onlyAdmins(of.want == "false")
				for i, now := range []tg.ChatBannedRights{other, of.banned, medium} {
					want := of.want
					if i == 0 {
						want = fmt.Sprint(other.SendMessages)
					}
					b.names(session, nil, nil, &tg.UpdateChatDefaultBannedRights{Peer: peer, DefaultBannedRights: now})
					if said := b.says(session); len(said.Rooms) != 1 || announces(jsonOf(t, said.Rooms[0])) != want {
						t.Errorf("change %d says %s, want %s", i, jsonOf(t, said.Rooms), want)
					}
					if message, edit := b.announcedBy(session, peer, 2+i, nil); message != want || edit != want {
						t.Errorf("after change %d a message says %s and its edit %s, want %s", i, message, edit, want)
					}
				}
			})
		}
	}
}

// What the bridge has not heard it does not say, as of a group it knew before it kept who
// may send: nothing, whoever glimpses the group, until an update names it whole, or the
// day's read of it or of the chat list does. Catches a group that is its admins' alone
// said to be open by a bridge that never heard.
func TestWhoMaySendIsSaidOnceHeard(t *testing.T) {
	users, _ := everybody()
	for name, hears := range map[string]func(b *bridge, session *Session, f *fakeTelegram, chat string, peer tg.PeerClass){
		"as a message names it": func(b *bridge, session *Session, _ *fakeTelegram, _ string, peer tg.PeerClass) {
			b.names(session, users, letting(onlyAdmins(true)), message(b.wrote(9, peer, bea.ID, "hey")))
		},
		"as Telegram says it changed": func(b *bridge, session *Session, f *fakeTelegram, chat string, peer tg.PeerClass) {
			if chat == teamChat {
				b.names(session, nil, letting(onlyAdmins(true)), &tg.UpdateChat{ChatID: team.ID})
				return
			}
			b.names(session, nil, letting(onlyAdmins(true)), &tg.UpdateChannel{ChannelID: forum.ID})
		},
		"as the chats are listed": func(b *bridge, session *Session, f *fakeTelegram, _ string, _ tg.PeerClass) {
			f.listsLetting(b, func() tg.ChatBannedRights { return onlyAdmins(true) })
			if err := b.readChatList(b.ctx, session); err != nil {
				b.t.Fatal(err)
			}
		},
		"as it is read whole, a day later": func(b *bridge, session *Session, f *fakeTelegram, _ string, peer tg.PeerClass) {
			when(f, func(req *tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
				return &tg.MessagesChatFull{FullChat: &tg.ChatFull{ID: req.ChatID, Participants: &tg.ChatParticipantsForbidden{}}, Chats: letting(onlyAdmins(true))}, nil
			})
			when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
				return &tg.MessagesChatFull{FullChat: &tg.ChannelFull{ID: forum.ID, ChatPhoto: &tg.PhotoEmpty{}}, Chats: letting(onlyAdmins(true))}, nil
			})
			b.pass(CHAT_READ_EVERY)
			b.names(session, users, nil, message(b.wrote(9, peer, bea.ID, "hey")))
		},
	} {
		for chat, peer := range theGroups {
			t.Run(chat+" "+name, func(t *testing.T) {
				b := newBridge(t)
				session, f := b.talking("acme")
				b.met(session)
				b.hears(session, message(b.wrote(1, peer, bea.ID, "hey")))
				b.says(session)
				b.restart(func() { // the state as a bridge before this one left it
					var raw string
					if err := b.store.DB.QueryRow(`select state from bridge_chat_state where session = $1 and chat = $2`, testKey.String(), chat).Scan(&raw); err != nil {
						t.Fatal(err)
					}
					old := strings.Replace(raw, `"announce":false,`, "", 1)
					if old == raw {
						t.Fatalf("what is kept of the group does not say it: %s", raw)
					}
					if _, err := b.store.DB.Exec(`update bridge_chat_state set state = $3 where session = $1 and chat = $2`, testKey.String(), chat, old); err != nil {
						t.Fatal(err)
					}
				})
				session = b.Get(testKey)
				f = b.answering(session)
				if message, edit := b.announcedBy(session, peer, 2, nil); message != "nothing" || edit != "nothing" {
					t.Errorf("not heard, a message says %s and its edit %s", message, edit)
				}
				if peer, ok := peer.(*tg.PeerChannel); ok { // a glimpse of the group says no rights
					glimpse := &tg.Channel{ID: peer.ChannelID, Min: true, Megagroup: true, Title: "Forum", Photo: &tg.ChatPhotoEmpty{}}
					if message, edit := b.announcedBy(session, peer, 3, []tg.ChatClass{glimpse}); message != "nothing" || edit != "nothing" {
						t.Errorf("glimpsed, a message says %s and its edit %s", message, edit)
					}
				}
				if code, body := b.read("/chats/" + chat); code != 200 || announces(body) != "nothing" {
					t.Errorf("not heard, the chat is %d %s", code, body)
				}
				hears(b, session, f, chat, peer)
				b.says(session)
				if message, edit := b.announcedBy(session, peer, 10, nil); message != "true" || edit != "true" {
					t.Errorf("heard, a message says %s and its edit %s", message, edit)
				}
				if code, body := b.read("/chats/" + chat); code != 200 || announces(body) != "true" {
					t.Errorf("heard, the chat is %d %s", code, body)
				}
			})
		}
	}
}

// Who may send is a group's setting: a direct chat's lines say nothing of it, nor a
// channel's, whose default rights are nobody's, and neither do the list and the chat.
// Catches a channel said to be one that everyone may write in.
func TestOnlyAGroupSaysWhoMaySend(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	f.lists(b)
	users, chats := everybody()
	chats[2].(*tg.Channel).SetDefaultBannedRights(onlyAdmins(true))
	b.met(session)
	b.names(session, users, chats, message(b.wrote(1, withBea(), 0, "from her")), message(b.wrote(2, inNews(), 0, "a post")))
	said := b.says(session)
	if len(said.Messages) != 2 {
		t.Fatalf("it says %s", jsonOf(t, said))
	}
	lines := []string{jsonOf(t, said.Messages[0]), jsonOf(t, said.Messages[1])}
	for _, chat := range []string{beaChat, newsChat} {
		code, body := b.read("/chats/" + chat)
		if code != 200 {
			t.Fatalf("%s is %d %s", chat, code, body)
		}
		lines = append(lines, body)
	}
	var list struct {
		Chats []chatListing `json:"chats"`
	}
	_, body := b.read("/chats")
	decode(t, []byte(body), &list)
	for _, one := range list.Chats {
		if one.Address == beaChat || one.Address == newsChat {
			lines = append(lines, jsonOf(t, one))
		}
	}
	if len(lines) != 6 {
		t.Errorf("the list is %s", body)
	}
	for _, line := range lines {
		if announces(line) != "nothing" {
			t.Errorf("said of who may send: %s", line)
		}
	}
}
