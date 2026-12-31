package main

import (
	"context"
	"math"
	"strings"
	"time"

	"github.com/gotd/td/tg"
)

// Room lines: what changes a chat rather than says something in it (CONTRACT.md,
// Room lines). Most are service messages, which stand in the chat among the
// others; the rest are updates of their own. Who came and went is judged by the
// rule's mode and lists alone, as a membership line.

// self is the account, as a room line names it.
func (r *run) self() groupMember {
	return groupMember{Address: r.session.Address, Name: r.session.ownName()}
}

// by is who made a change.
func (r *run) by(ctx context.Context, address string) *groupMember {
	return &groupMember{Address: address, Name: r.nameOf(ctx, address)}
}

func (r *run) people(ctx context.Context, ids []int64) []groupMember {
	named := make([]groupMember, len(ids))
	for i, id := range ids {
		named[i] = r.member(ctx, id)
	}
	return named
}

// service takes in a service message.
func (r *run) service(ctx context.Context, msg *tg.MessageService) error {
	chat, at := peerAddress(msg.PeerID), unix(msg.Date)
	judged, moment, id := lineTraffic, at, msg.ID
	switch action := msg.Action.(type) {
	case nil, *tg.MessageActionEmpty, *tg.MessageActionContactSignUp:
		return nil // no content
	case *tg.MessageActionChatCreate, *tg.MessageActionChatAddUser, *tg.MessageActionChatJoinedByLink,
		*tg.MessageActionChatJoinedByRequest, *tg.MessageActionChatJoinedViaCommunity, *tg.MessageActionChatDeleteUser:
		judged = lineMembership
	case *tg.MessageActionHistoryClear: // the account's own doing, no traffic
		moment, id = time.Time{}, 0
	case *tg.MessageActionChatMigrateTo:
		judged, moment, id = lineAlways, time.Time{}, 0
		if err := r.moved(ctx, chat, channelAddress(action.ChannelID)); err != nil {
			return err
		}
	case *tg.MessageActionChannelMigrateFrom:
		judged, moment, id = lineAlways, time.Time{}, 0
		if err := r.moved(ctx, groupAddress(action.ChatID), chat); err != nil {
			return err
		}
	}
	if ok, err := r.admits(ctx, judged, chat, moment, id); !ok || err != nil {
		return err
	}
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return err
	}
	sender := r.senderOf(msg.Out, msg.FromID, msg.PeerID)
	if err := r.introduce(ctx, chat, msg.ID, sender); err != nil {
		return err
	}
	line := WebhookRoom{Address: chat, By: r.by(ctx, sender), Timestamp: stamp(at)}
	next := state
	alone := func(ids []int64) bool { return len(ids) == 1 && userAddress(ids[0]) == sender }
	switch action := msg.Action.(type) {
	case *tg.MessageActionChatCreate:
		line.Created, line.Name, line.Joined = true, action.Title, r.people(ctx, action.Users)
		next.Title, next.Left = action.Title, false
	case *tg.MessageActionChannelCreate:
		line.Created, line.Name = true, action.Title
		next.Title, next.Left = action.Title, false
	case *tg.MessageActionChatAddUser:
		line.Joined = r.people(ctx, action.Users)
		if alone(action.Users) {
			line.By = nil
		}
	case *tg.MessageActionChatJoinedByLink:
		line.Joined, line.Reason, line.By = []groupMember{*line.By}, "invite", nil
	case *tg.MessageActionChatJoinedByRequest:
		line.Joined, line.Reason, line.By = []groupMember{*line.By}, "approved", nil
	case *tg.MessageActionChatJoinedViaCommunity:
		line.Joined, line.By = []groupMember{*line.By}, nil
	case *tg.MessageActionChatDeleteUser:
		line.Left = r.people(ctx, []int64{action.UserID})
		if alone([]int64{action.UserID}) {
			line.By = nil
		}
	case *tg.MessageActionChatEditTitle:
		line.Renamed, line.Name = true, action.Title
		if state.Title != action.Title {
			line.Was = state.Title
		}
		next.Title = action.Title
	case *tg.MessageActionChatEditPhoto:
		line.Picture = "set"
	case *tg.MessageActionChatDeletePhoto:
		line.Picture = "removed"
	case *tg.MessageActionPinMessage:
		pinned := true
		line.Pinned = &pinned
		if reply, ok := msg.ReplyTo.(*tg.MessageReplyHeader); ok && reply.ReplyToMsgID != 0 {
			line.Message = r.session.messageID(chat, reply.ReplyToMsgID)
		}
	case *tg.MessageActionSetMessagesTTL:
		seconds := uint32(max(action.Period, 0))
		line.Disappearing = &seconds
	case *tg.MessageActionPhoneCall:
		line.Call = &roomCall{State: callEnd(action.Reason), Kind: callKind(action.Video), Seconds: action.Duration}
	case *tg.MessageActionConferenceCall:
		line.Call = &roomCall{State: "ended", Kind: callKind(action.Video), Seconds: action.Duration}
		switch {
		case action.Missed:
			line.Call.State = "missed"
		case action.Active:
			line.Call.State = "started"
		}
	case *tg.MessageActionGroupCall:
		line.Call = &roomCall{State: "started"}
		if seconds, over := action.GetDuration(); over {
			line.Call = &roomCall{State: "ended", Seconds: seconds}
		}
	case *tg.MessageActionGroupCallScheduled:
		line.Call = &roomCall{State: "scheduled"}
	case *tg.MessageActionChatMigrateTo:
		line.Moved = &roomMove{To: channelAddress(action.ChannelID)}
		next.Left = true // the old id is over: nobody is in it, and no line says so but this
	case *tg.MessageActionChannelMigrateFrom:
		line.Moved = &roomMove{From: groupAddress(action.ChatID)}
	case *tg.MessageActionHistoryClear:
		line.View, line.By = &roomView{Cleared: true}, nil
	case *tg.MessageActionChangeCommunity:
		next.Community = action.CommunityID
		if line.Linked, err = r.inCommunity(ctx, action.CommunityID); err != nil {
			return err
		}
		if state.Community != action.CommunityID {
			if line.Unlinked, err = r.inCommunity(ctx, state.Community); err != nil {
				return err
			}
		}
		if line.Linked == nil && line.Unlinked == nil { // out of one nothing said it was in
			line.Unknown = []string{actionName(action)}
		}
	default:
		line.Unknown, line.Service = []string{actionName(action)}, r.serviceData(action)
		if reply, ok := msg.ReplyTo.(*tg.MessageReplyHeader); ok && reply.ReplyToMsgID != 0 { // the game, the invoice, the checklist
			line.Message = r.session.messageID(chat, reply.ReplyToMsgID)
		}
	}
	for _, one := range line.Joined {
		next.Left = next.Left && one.Address != r.session.Address
	}
	for _, one := range line.Left {
		next.Left = next.Left || one.Address == r.session.Address
	}
	if !r.history {
		if next.Title != state.Title || next.Left != state.Left || next.Community != state.Community {
			r.change(chat, next)
		}
		r.newest(chat, msg.ID)
	}
	return r.chatLine(ctx, line, at)
}

// inCommunity is a community as the line of a group that comes into it or leaves it names
// it, by the word WhatsApp has for one: nothing for none.
func (r *run) inCommunity(ctx context.Context, id int64) ([]roomLink, error) {
	if id == 0 {
		return nil, nil
	}
	name, err := r.community(ctx, id)
	return []roomLink{{Address: channelAddress(id), Name: name, Type: "parent_group"}}, err
}

// moved keeps a group's upgrade, once it is said live.
func (r *run) moved(ctx context.Context, from, to string) error {
	if r.history {
		return nil
	}
	return r.m.movedChat(ctx, r.session, from, to)
}

// actionName is a service message's action, by Telegram's own word.
func actionName(action tg.MessageActionClass) string {
	name := strings.TrimPrefix(action.TypeName(), "messageAction")
	return strings.ToLower(name[:1]) + name[1:]
}

func callKind(video bool) string {
	if video {
		return "video"
	}
	return "audio"
}

func callEnd(reason tg.PhoneCallDiscardReasonClass) string {
	switch reason.(type) {
	case *tg.PhoneCallDiscardReasonMissed:
		return "missed"
	case *tg.PhoneCallDiscardReasonBusy:
		return "rejected"
	}
	return "ended"
}

// chatChanged is Telegram saying a chat changed without saying what (updateChat,
// updateChannel): whether the account is in it, and what a whole read says moved.
func (r *run) chatChanged(ctx context.Context, update tg.UpdateClass, chat string) error {
	at := r.m.now()
	was, err := r.chatState(ctx, chat)
	if err != nil {
		return err
	}
	gone, admin, joined := false, was.Admin, time.Time{}
	switch said := r.chats[chat].(type) {
	case nil:
		return r.drop(update, "it says nothing of the chat")
	case *tg.ChatForbidden, *tg.ChannelForbidden:
		gone = true
	case *tg.Chat:
		if _, moved := said.GetMigratedTo(); moved {
			return r.drop(update, "a service message says the group moved")
		}
		_, admin = said.GetAdminRights()
		gone, admin = said.Left || said.Deactivated, admin || said.Creator
	case *tg.Channel:
		if said.Min {
			return r.drop(update, "it says nothing of the chat")
		}
		_, admin = said.GetAdminRights()
		gone, admin = said.Left, admin || said.Creator
		// no service message says a channel's reader came; a group's does
		if said.Broadcast && !gone && (was.Left || (was.Title == "" && at.Sub(unix(said.Date)) < time.Hour)) {
			joined = unix(said.Date)
		}
	}
	if gone != was.Left || !joined.IsZero() {
		ok, err := r.admits(ctx, lineMembership, chat, at, 0)
		if err != nil {
			return err
		}
		if ok {
			next := was
			next.Left = gone
			if !gone { // whatever was known is of another stay
				next.ReadAt = 0
			}
			r.change(chat, next)
			line := WebhookRoom{Address: chat}
			switch {
			case gone:
				line.Left = []groupMember{r.self()}
			case !joined.IsZero():
				line.Joined, at = []groupMember{r.self()}, joined
			}
			if gone || !joined.IsZero() {
				if err := r.chatLine(ctx, line, at); err != nil {
					return err
				}
			}
		}
	}
	if gone {
		return nil
	}
	if ok, err := r.admits(ctx, lineTraffic, chat, time.Time{}, 0); !ok || err != nil {
		return err
	}
	if channel, ok := r.chats[chat].(*tg.Channel); ok {
		// one the session does not follow yet: it will from its next message, and what
		// was said before that, if the account joined it meanwhile, nobody tells of
		if _, followed, err := r.session.sync.GetChannelPts(ctx, 0, channel.ID); err != nil {
			return err
		} else if !followed {
			if err := r.m.oweSinceJoined(ctx, r.session, channel); err != nil {
				return err
			}
		}
	}
	if admin != was.Admin && was.Title != "" {
		line := WebhookRoom{Address: chat, Promoted: []groupMember{r.self()}}
		if !admin {
			line.Promoted, line.Demoted = nil, line.Promoted
		}
		if err := r.chatLine(ctx, line, r.m.now()); err != nil {
			return err
		}
	}
	if err := r.readChat(ctx, chat, r.m.now(), true); err != nil {
		return err
	}
	_, err = r.hear(ctx, chat) // what no line said is kept too: the next may not name the chat
	return err
}

// adminMoved is somebody made an admin of a chat, or unmade.
func (r *run) adminMoved(ctx context.Context, chat string, who, actor int64, admin bool, at time.Time) error {
	if ok, err := r.admits(ctx, lineTraffic, chat, at, 0); !ok || err != nil {
		return err
	}
	line := WebhookRoom{Address: chat, Promoted: r.people(ctx, []int64{who})}
	if !admin {
		line.Promoted, line.Demoted = nil, line.Promoted
	}
	if actor != 0 {
		by := r.member(ctx, actor)
		line.By = &by
	}
	return r.chatLine(ctx, line, at)
}

// unpinned is a pin lifted: a line for each message.
func (r *run) unpinned(ctx context.Context, chat string, ids []int) error {
	at := r.m.now()
	if ok, err := r.admits(ctx, lineTraffic, chat, at, 0); !ok || err != nil {
		return err
	}
	for _, id := range ids {
		pinned := false
		if err := r.chatLine(ctx, WebhookRoom{Address: chat, Pinned: &pinned, Message: r.session.messageID(chat, id)}, at); err != nil {
			return err
		}
	}
	return nil
}

// rights is what a group's members may do by default. The update says how things are, and
// not which of them moved: its line says who may send whichever did.
func (r *run) rights(ctx context.Context, chat string, banned tg.ChatBannedRights) error {
	at := r.m.now()
	if ok, err := r.admits(ctx, lineTraffic, chat, at, 0); !ok || err != nil {
		return err
	}
	announce, locked := noText(banned), banned.ChangeInfo
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return err
	}
	state.Announce = &announce
	r.change(chat, state)
	return r.chatLine(ctx, WebhookRoom{Address: chat, Announce: &announce, Locked: &locked}, at)
}

// view is the account's own view of a chat, moved on another of its devices or in
// its app: no traffic of the chat's.
func (r *run) view(ctx context.Context, chat string, view roomView, change func(*chatState)) error {
	if ok, err := r.admits(ctx, lineTraffic, chat, time.Time{}, 0); !ok || err != nil {
		return err
	}
	if change != nil {
		state, err := r.chatState(ctx, chat)
		if err != nil {
			return err
		}
		change(&state)
		r.change(chat, state)
	}
	return r.chatLine(ctx, WebhookRoom{Address: chat, View: &view}, r.m.now())
}

// MUTED_FOREVER is the date Telegram gives a mute with no end.
const MUTED_FOREVER = math.MaxInt32

// notify is a mute set or lifted: a chat's own, or a kind of chats', which moves
// the marks of their lines and says nothing of any one of them.
func (r *run) notify(ctx context.Context, update *tg.UpdateNotifySettings) error {
	until := muteOf(update.NotifySettings)
	var all string
	switch peer := update.Peer.(type) {
	case *tg.NotifyPeer:
		chat := peerAddress(peer.Peer)
		state, err := r.chatState(ctx, chat)
		if err != nil {
			return err
		}
		kind, _, _, err := r.chatFacts(ctx, chat)
		if err != nil {
			return err
		}
		before, err := r.muted(ctx, kind, state)
		if err != nil {
			return err
		}
		was := state.MutedUntil
		state.MutedUntil = until
		now, err := r.muted(ctx, kind, state)
		if err != nil {
			return err
		}
		if before == now && (!now || same(was, until)) {
			return r.drop(update, "the chat's mute did not move")
		}
		view := roomView{Muted: &now}
		if now && until != nil && *until != MUTED_FOREVER {
			view.Until = stamp(unix(*until))
		}
		return r.view(ctx, chat, view, func(state *chatState) { state.MutedUntil = until })
	case *tg.NotifyUsers:
		all = muteDirect
	case *tg.NotifyChats:
		all = muteGroups
	case *tg.NotifyBroadcasts:
		all = muteBroadcast
	default:
		return r.drop(update, "the contract has no topics")
	}
	state, err := r.chatState(ctx, all)
	if err != nil {
		return err
	}
	state.MutedUntil = until
	r.change(all, state)
	return nil
}

func same(a, b *int) bool {
	return (a == nil) == (b == nil) && (a == nil || *a == *b)
}

// dialogPeer is the chat a view of the chat list names, "" for the archive.
func dialogPeer(class tg.DialogPeerClass) string {
	if peer, ok := class.(*tg.DialogPeer); ok {
		return peerAddress(peer.Peer)
	}
	return ""
}
