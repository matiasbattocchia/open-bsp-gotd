package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/gotd/td/tg"
)

// take converts one update into the lines it says, in CONTRACT.md's order: what
// is said, what is done to it, what changes a chat, and how the account's own app
// shows it. What becomes no line is dropped with a reason.
func (r *run) take(ctx context.Context, class tg.UpdateClass) error {
	switch update := class.(type) {
	// Said.
	case *tg.UpdateNewMessage:
		return r.newMessage(ctx, update.Message)
	case *tg.UpdateNewChannelMessage:
		return r.newMessage(ctx, update.Message)
	case *tg.UpdateNewEphemeralMessage:
		return r.ephemeral(ctx, update.Message)

	// Done to what was said.
	case *tg.UpdateEditMessage:
		return r.edited(ctx, update, update.Message)
	case *tg.UpdateEditChannelMessage:
		return r.edited(ctx, update, update.Message)
	case *tg.UpdateDeleteMessages:
		return r.deleted(ctx, "", update.Messages)
	case *tg.UpdateDeleteChannelMessages:
		return r.deleted(ctx, channelAddress(update.ChannelID), update.Messages)
	case *tg.UpdateMessageReactions:
		return r.reactionsChanged(ctx, peerAddress(update.Peer), update.MsgID, update.Reactions)
	case *tg.UpdateMessagePoll:
		return r.tally(ctx, update)
	case *tg.UpdateReadHistoryOutbox:
		return r.readUpTo(ctx, peerAddress(update.Peer), update.MaxID)
	case *tg.UpdateReadHistoryInbox:
		return r.readUpTo(ctx, peerAddress(update.Peer), update.MaxID)
	case *tg.UpdateReadChannelOutbox:
		return r.readUpTo(ctx, channelAddress(update.ChannelID), update.MaxID)
	case *tg.UpdateReadChannelInbox:
		return r.readUpTo(ctx, channelAddress(update.ChannelID), update.MaxID)
	case *tg.UpdateReadMessagesContents:
		return r.played(ctx, "", update.Messages, unix(update.Date))
	case *tg.UpdateChannelReadMessagesContents:
		return r.played(ctx, channelAddress(update.ChannelID), update.Messages, time.Time{})

	// Somebody writing.
	case *tg.UpdateUserTyping:
		who := userAddress(update.UserID)
		return r.writing(ctx, update, who, who, update.Action)
	case *tg.UpdateChatUserTyping:
		return r.writing(ctx, update, groupAddress(update.ChatID), r.who(update.FromID), update.Action)
	case *tg.UpdateChannelUserTyping:
		return r.writing(ctx, update, channelAddress(update.ChannelID), r.who(update.FromID), update.Action)

	// The chat.
	case *tg.UpdateChat:
		return r.chatChanged(ctx, update, groupAddress(update.ChatID))
	case *tg.UpdateChannel:
		return r.chatChanged(ctx, update, channelAddress(update.ChannelID))
	case *tg.UpdateChatParticipantAdmin:
		return r.adminMoved(ctx, groupAddress(update.ChatID), update.UserID, 0, update.IsAdmin, r.m.now())
	case *tg.UpdateChannelParticipant:
		was, is := isAdmin(update.PrevParticipant), isAdmin(update.NewParticipant)
		if was == is {
			return r.drop(update, "a service message says who came and went")
		}
		return r.adminMoved(ctx, channelAddress(update.ChannelID), update.UserID, update.ActorID, is, unix(update.Date))
	case *tg.UpdateChatDefaultBannedRights:
		return r.rights(ctx, peerAddress(update.Peer), update.DefaultBannedRights)
	case *tg.UpdatePinnedMessages:
		if update.Pinned {
			return r.drop(update, "its service message says it")
		}
		return r.unpinned(ctx, peerAddress(update.Peer), update.Messages)
	case *tg.UpdatePinnedChannelMessages:
		if update.Pinned {
			return r.drop(update, "its service message says it")
		}
		return r.unpinned(ctx, channelAddress(update.ChannelID), update.Messages)

	// The account's own view of it.
	case *tg.UpdateNotifySettings:
		return r.notify(ctx, update)
	case *tg.UpdateFolderPeers:
		for _, moved := range update.FolderPeers {
			archived := moved.FolderID == folderArchive
			if err := r.view(ctx, peerAddress(moved.Peer), roomView{Archived: &archived},
				func(state *chatState) { state.Archived = archived }); err != nil {
				return err
			}
		}
		return nil
	case *tg.UpdateDialogPinned:
		chat := dialogPeer(update.Peer)
		if chat == "" {
			return r.drop(update, "the archive is no chat")
		}
		return r.view(ctx, chat, roomView{Pinned: &update.Pinned}, nil)
	case *tg.UpdateDialogUnreadMark:
		chat, read := dialogPeer(update.Peer), !update.Unread
		if chat == "" {
			return r.drop(update, "the archive is no chat")
		}
		return r.view(ctx, chat, roomView{Read: &read}, nil)
	case *tg.UpdatePeerBlocked:
		return r.view(ctx, peerAddress(update.PeerID), roomView{Blocked: &update.Blocked}, nil)
	case *tg.UpdateChannelAvailableMessages:
		return r.view(ctx, channelAddress(update.ChannelID), roomView{Cleared: true}, nil)
	case *tg.UpdateDialogFilter, *tg.UpdateDialogFilters:
		return r.foldersChanged(ctx, update)

	// Whom the account knows.
	case *tg.UpdateUserName:
		return r.renamed(ctx, update)
	case *tg.UpdateUser:
		return r.personChanged(ctx, update.UserID)

	// Said by another update, or by the answer to a call.
	case *tg.UpdateMessageID:
		return r.drop(update, "it answers the bridge's own send")
	case *tg.UpdateChatParticipantAdd, *tg.UpdateChatParticipantDelete, *tg.UpdateChatParticipants, *tg.UpdateChatParticipant,
		*tg.UpdatePeerHistoryTTL, *tg.UpdateGroupCall, *tg.UpdateGroupCallParticipants, *tg.UpdatePeerWallpaper:
		return r.drop(update, "a service message says it")
	case *tg.UpdatePhoneCall:
		return r.drop(update, "a service message says it once it is over")

	// No conversation.
	case *tg.UpdateNewEncryptedMessage, *tg.UpdateEncryption, *tg.UpdateEncryptedChatTyping, *tg.UpdateEncryptedMessagesRead:
		return r.drop(update, "a secret chat, which lives on the device that opened it")
	case *tg.UpdateStory, *tg.UpdateReadStories, *tg.UpdateStoryID, *tg.UpdateNewStoryReaction, *tg.UpdateSentStoryReaction:
		return r.drop(update, "a story is no conversation")
	case *tg.UpdateUserStatus:
		return r.drop(update, "presence, which the contract has not")
	}
	return r.drop(class, "no content")
}

// updateChat is the chat an update that cannot be read was in, and when, for the
// gap that says it was let go.
func updateChat(class tg.UpdateClass) (chat string, at time.Time) {
	message := func(class tg.MessageClass) (string, time.Time) {
		switch msg := class.(type) {
		case *tg.Message:
			return peerAddress(msg.PeerID), unix(msg.Date)
		case *tg.MessageService:
			return peerAddress(msg.PeerID), unix(msg.Date)
		}
		return "", time.Time{}
	}
	switch update := class.(type) {
	case *tg.UpdateNewMessage:
		return message(update.Message)
	case *tg.UpdateNewChannelMessage:
		return message(update.Message)
	case *tg.UpdateEditMessage:
		return message(update.Message)
	case *tg.UpdateEditChannelMessage:
		return message(update.Message)
	case interface{ GetPeer() tg.PeerClass }:
		return peerAddress(update.GetPeer()), at
	case interface{ GetChannelID() int64 }:
		return channelAddress(update.GetChannelID()), at
	case interface{ GetChatID() int64 }:
		return groupAddress(update.GetChatID()), at
	}
	return "", at
}

func isAdmin(class tg.ChannelParticipantClass) bool {
	switch class.(type) {
	case *tg.ChannelParticipantAdmin, *tg.ChannelParticipantCreator:
		return true
	}
	return false
}

// edited is a message as it now stands. Telegram sends an edit for more than its
// author's: a count, a tally, a live location's next point come as edits it marks
// hidden, or with no date. Those say nothing, but for a bot's buttons when they
// moved, or its words, which a bot may change under the same mark.
func (r *run) edited(ctx context.Context, update tg.UpdateClass, class tg.MessageClass) error {
	msg, ok := class.(*tg.Message)
	if !ok {
		return r.drop(update, "a service message's own bookkeeping")
	}
	chat, key := peerAddress(msg.PeerID), messageKey{peerAddress(msg.PeerID), msg.ID}
	date, dated := msg.GetEditDate()
	at := unix(date)
	if !dated {
		at = r.m.now()
	}
	if ok, err := r.admits(ctx, lineTraffic, chat, at, 0); !ok || err != nil {
		return err
	}
	was, err := r.indexed(ctx, key)
	if err != nil {
		return err
	}
	now := r.standing(ctx, chat, msg)
	// what the bridge does not remember may have moved: said, it is remembered from here
	buttons := (was == nil && now.choices != nil) || (was != nil && !sameChoices(was.choices, now.choices))
	medium := was == nil || was.medium != now.medium
	reworded := was != nil && was.words != wordsOf(now.content)
	if (!dated || msg.EditHide || now.medium == "live") && !buttons && !reworded {
		return r.drop(update, "an edit nobody made")
	}
	sent := unix(msg.Date)
	if was != nil {
		sent = was.at
	}
	r.note(key, indexed{at: sent, medium: now.medium, played: now.played, choices: now.choices, words: wordsOf(now.content), said: was != nil && was.said})

	f, err := r.factsOf(ctx, chat, at)
	if err != nil {
		return err
	}
	sender := r.senderOf(msg.Out, msg.FromID, msg.PeerID)
	original := r.session.messageID(chat, msg.ID)
	if now.content.Type == "data" && now.content.Kind != "interactive" && medium && was != nil {
		// a checklist ticked, an invoice paid: what it holds, not its words
		line := WebhookMessage{ConversationAddress: chat, Content: now.content, Timestamp: stamp(at)}
		line.ExternalID = editID(original, at, now.content)
		line.Content.ReMessageID = original
		r.author(ctx, &line, sender)
		f.on(&line)
		if sender == r.session.Address {
			line.Status = sentStatus(at)
		}
		r.message(line)
		return nil
	}
	line := WebhookEdit{
		OriginalMessageID: original, ConversationAddress: chat, ConversationName: f.name, SenderAddress: sender,
		Text: now.content.Text, Entities: now.content.Entities, Mentions: now.content.Mentions, Interactive: now.choices,
		Timestamp: stamp(at), Muted: f.muted, Archived: f.archived,
		ConversationMembers: f.members, ConversationAdmin: f.admin, ConversationBroadcast: f.broadcast,
	}
	line.ExternalID = editID(original, at, now.content)
	if medium && now.content.File != nil {
		line.File = now.content.File
		r.edit(line, now.media...)
		return nil
	}
	r.edit(line)
	return nil
}

// standing is what a message says now, whole.
func (r *run) standing(ctx context.Context, chat string, msg *tg.Message) part {
	now := r.part(ctx, chat, msg)
	r.envelope(ctx, chat, msg, &now.content)
	return now
}

// editID is an edit's own id: when it was made, and a hash of what the message
// says since, as a bot may edit twice within Telegram's second.
func editID(original string, at time.Time, content MessageContent) string {
	content.File = nil // whose uri is the bridge's own, new each time
	return fmt.Sprintf("%s/edit/%d/%s", original, at.Unix(), hashOf(encoded(content)))
}

// deleted is messages taken away. Telegram names one of a direct chat or a basic
// group by its id alone, and chat is ""; the index says where it was.
func (r *run) deleted(ctx context.Context, chat string, ids []int) error {
	at := r.m.now()
	for _, id := range ids {
		in := chat
		if in == "" {
			found, err := r.chatOf(ctx, id)
			if err != nil {
				return err
			}
			in = found
		}
		line := WebhookRevoke{OriginalMessageID: r.session.messageID(in, id), Timestamp: stamp(at)}
		if in != "" { // else a delete that names no chat, which always passes
			if ok, err := r.admits(ctx, lineTraffic, in, at, 0); err != nil {
				return err
			} else if !ok {
				continue
			}
			line.ConversationAddress = &in
		}
		line.ExternalID = line.OriginalMessageID + "/deleted"
		r.revoke(line)
	}
	return nil
}

// readUpTo is a chat read up to a message, by the other side or by the account on
// another device.
func (r *run) readUpTo(ctx context.Context, chat string, id int) error {
	at := r.m.now()
	if id == 0 {
		return nil
	}
	if ok, err := r.admits(ctx, lineTraffic, chat, at, 0); !ok || err != nil {
		return err
	}
	r.status(WebhookStatus{
		ExternalID: r.session.messageID(chat, id), ConversationAddress: chat,
		Status: map[string]any{"read": stamp(at)}, UpTo: true,
	})
	return nil
}

// played is voice notes heard and round videos watched. Telegram says the same of
// a mention or a reaction the account looked at, which is nothing of the kind: only
// the index tells them apart.
func (r *run) played(ctx context.Context, chat string, ids []int, at time.Time) error {
	if at.IsZero() {
		at = r.m.now()
	}
	for _, id := range ids {
		in := chat
		if in == "" {
			found, err := r.chatOf(ctx, id)
			if err != nil {
				return err
			}
			if in = found; in == "" {
				continue
			}
		}
		message, err := r.indexed(ctx, messageKey{in, id})
		if err != nil {
			return err
		}
		if message == nil || !message.played {
			continue
		}
		if ok, err := r.admits(ctx, lineTraffic, in, at, 0); err != nil {
			return err
		} else if !ok {
			continue
		}
		r.status(WebhookStatus{
			ExternalID: r.session.messageID(in, id), ConversationAddress: in, Status: map[string]any{"played": stamp(at)},
		})
	}
	return nil
}

// writing is somebody writing, or recording, or having stopped. It is no traffic:
// it moves no last activity.
func (r *run) writing(ctx context.Context, update tg.UpdateClass, chat, who string, action tg.SendMessageActionClass) error {
	line := WebhookTyping{ConversationAddress: chat, SenderAddress: who, State: "composing"}
	switch action.(type) {
	case *tg.SendMessageCancelAction:
		line.State = "paused"
	case *tg.SendMessageRecordAudioAction, *tg.SendMessageUploadAudioAction:
		line.Media = "audio"
	case *tg.SendMessageTypingAction, *tg.SendMessageChooseStickerAction, *tg.SendMessageChooseContactAction,
		*tg.SendMessageGeoLocationAction, *tg.SendMessageUploadPhotoAction, *tg.SendMessageUploadDocumentAction,
		*tg.SendMessageRecordVideoAction, *tg.SendMessageUploadVideoAction,
		*tg.SendMessageRecordRoundAction, *tg.SendMessageUploadRoundAction,
		*tg.SendMessageTextDraftAction, *tg.SendMessageRichMessageDraftAction:
	default:
		return r.drop(update, "nobody is writing")
	}
	if ok, err := r.admits(ctx, lineTraffic, chat, time.Time{}, 0); !ok || err != nil {
		return err
	}
	line.Timestamp = stamp(r.m.now())
	r.typing(line)
	return nil
}

// tally is a poll's count as it now stands.
func (r *run) tally(ctx context.Context, update *tg.UpdateMessagePoll) error {
	at := messageKey{peerAddress(update.Peer), update.MsgID}
	if at.chat == "" || at.id == 0 {
		found, ok, err := r.holding(ctx, pollMedium(update.PollID))
		if err != nil {
			return err
		}
		if !ok {
			return r.drop(update, "a poll of a message the bridge does not remember")
		}
		at = found
	}
	now := r.m.now()
	if ok, err := r.admits(ctx, lineTraffic, at.chat, now, 0); !ok || err != nil {
		return err
	}
	poll, asked := update.GetPoll()
	results := update.Results
	if !asked || results.Min { // the words, or the account's own answer, are left out: the message has them
		msg, err := r.messageAt(ctx, at)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.m.log.Warn("a poll is not read whole", "session", r.session.key(), "chat", at.chat, "error", err)
		} else if msg, ok := msg.(*tg.Message); ok {
			if media, ok := msg.Media.(*tg.MessageMediaPoll); ok {
				poll, results, asked = media.Poll, media.Results, true
			}
		}
	}
	if !asked {
		return r.drop(update, "a tally of a poll that cannot be read")
	}
	if len(results.Results) == 0 {
		return r.drop(update, "nobody's count is shown")
	}
	words := make(map[string]string)
	for _, class := range poll.Answers {
		if answer, ok := class.(*tg.PollAnswer); ok {
			words[string(answer.Option)] = answer.Text.Text
		}
	}
	vote := PollVoteData{Question: poll.Question.Text, Selected: []string{}}
	for _, one := range results.Results {
		vote.Results = append(vote.Results, PollResult{Option: words[string(one.Option)], Votes: one.Voters})
		if one.Chosen {
			vote.Selected = append(vote.Selected, words[string(one.Option)])
		}
	}
	f, err := r.factsOf(ctx, at.chat, now)
	if err != nil {
		return err
	}
	content := dataPart("poll_vote", vote)
	content.ReMessageID = r.session.messageID(at.chat, at.id)
	line := WebhookMessage{
		ExternalID: content.ReMessageID + "/tally/" + hashOf(content.Data), ConversationAddress: at.chat,
		Content: content, Timestamp: stamp(now),
	}
	f.on(&line)
	r.message(line)
	return nil
}

func positive(address string) bool {
	id, err := strconv.ParseInt(address, 10, 64)
	return err == nil && id > 0
}
