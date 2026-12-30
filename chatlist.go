package main

import (
	"context"
	"time"

	"github.com/gotd/td/tg"
)

// The account's chat list is read when its session connects, at most daily and
// after an absence: it says what no update does of a chat that has been quiet, its
// marks (muted, archived), its size, the hash a send needs, and the place each
// `-100` chat's updates stand at, so that what is posted there while the bridge is
// away is caught up. It becomes no line: it is what the lines after it are told
// from. Nothing of what the chats hold is read or kept. The first read after a pairing
// says which chats the history it asked for is of (askPast).

const (
	CHAT_LIST_EVERY = 24 * time.Hour
	CHAT_LIST_RETRY = 10 * time.Minute
	CHAT_LIST_PAGE  = 100
	// CHAT_LIST_ABSENCE is how long a session is away before its list is read again
	// on its return, whenever it last was.
	CHAT_LIST_ABSENCE = 10 * time.Minute
)

// CHAT_LIST_PACE is the wait between two pages.
var CHAT_LIST_PACE = time.Second

// chatListKey is what the last read is kept under, among the chats' states.
const chatListKey = "default:list"

// watchChatList reads the chat list whenever it is due, until ctx ends.
func (m *Manager) watchChatList(ctx context.Context, session *Session) {
	since := fromMillis(session.connectedFrom.Load())
	away := !since.IsZero() && m.now().Sub(since) > CHAT_LIST_ABSENCE
	for {
		wait := CHAT_LIST_RETRY
		state, err := m.newRun(session, nil, nil).chatState(ctx, chatListKey)
		if err == nil {
			if wait = CHAT_LIST_EVERY - m.now().Sub(fromMillis(state.ReadAt)); wait <= 0 || away {
				if err = m.readChatList(ctx, session); err == nil {
					away, wait = false, CHAT_LIST_EVERY
				} else {
					wait = CHAT_LIST_RETRY
				}
			}
		}
		if err != nil && ctx.Err() == nil {
			m.log.Warn("the chat list is not read: again shortly", "session", session.key(), "error", err)
		}
		if sleep(ctx, wait) != nil {
			return
		}
	}
}

// One read runs at a time.
func (m *Manager) readChatList(ctx context.Context, session *Session) error {
	session.listing.Lock()
	defer session.listing.Unlock()
	return m.readChatListNow(ctx, session, m.patient)
}

// readChatListNow reads the list, each call made under under: patient for the bridge
// itself, limited for a consumer that waits.
func (m *Manager) readChatListNow(ctx context.Context, session *Session, under calls) error {
	api, err := session.api()
	if err != nil {
		return err
	}
	if err := m.readMutes(ctx, session, api, under); err != nil {
		return err
	}
	folders, err := m.readFolders(ctx, session, under)
	if err != nil {
		return err
	}
	if err := m.inTurn(ctx, session, func(r *run) error { return r.foldersAre(ctx, folders) }); err != nil {
		return err
	}
	seen := make(map[string]int) // each chat on it, and its newest message
	for _, archive := range []int{0, folderArchive} {
		if err := m.readChatFolder(ctx, session, api, under, archive, seen); err != nil {
			return err
		}
	}
	m.log.Info("the chat list is read", "session", session.key(), "chats", len(seen))
	states, err := m.store.chatStates(ctx, session.key().String())
	if err != nil {
		return err
	}
	return m.inTurn(ctx, session, func(r *run) error {
		for chat, state := range states { // the ones taken off the list since
			if _, listed := seen[chat]; listed || !state.Listed {
				continue
			}
			now, err := r.chatState(ctx, chat)
			if err != nil {
				return err
			}
			now.Listed, now.LastAt = false, 0
			r.change(chat, now)
		}
		list, err := r.chatState(ctx, chatListKey)
		if err != nil {
			return err
		}
		if list.HistorySince > 0 {
			m.askPast(ctx, r, states, seen, list.HistorySince)
		}
		r.change(chatListKey, chatState{ReadAt: millis(m.now())})
		return nil
	})
}

// inTurn runs do on a run of its own and writes it, while nothing else of the
// session is being taken in.
func (m *Manager) inTurn(ctx context.Context, session *Session, do func(*run) error) error {
	session.taking.Lock()
	defer session.taking.Unlock()
	r := m.newRun(session, nil, nil)
	if err := do(r); err != nil {
		return err
	}
	return r.write(ctx, nil)
}

// readMutes reads whether each kind of chat is muted, for the chats with no
// setting of their own.
func (m *Manager) readMutes(ctx context.Context, session *Session, api *tg.Client, under calls) error {
	for key, kind := range map[string]tg.InputNotifyPeerClass{
		muteDirect: &tg.InputNotifyUsers{}, muteGroups: &tg.InputNotifyChats{}, muteBroadcast: &tg.InputNotifyBroadcasts{},
	} {
		var settings *tg.PeerNotifySettings
		if err := under(ctx, session, familyChats, func(ctx context.Context) (err error) {
			settings, err = api.AccountGetNotifySettings(ctx, kind)
			return err
		}); err != nil {
			return err
		}
		if err := m.inTurn(ctx, session, func(r *run) error {
			state, err := r.chatState(ctx, key)
			state.MutedUntil = muteOf(*settings)
			r.change(key, state)
			return err
		}); err != nil {
			return err
		}
	}
	return nil
}

// readChatFolder reads the list's chats, or the archive's, page by page. Telegram
// goes on from the last chat of a page by its newest message, its date and its
// chat, a service message's as any other's.
func (m *Manager) readChatFolder(ctx context.Context, session *Session, api *tg.Client, under calls, archive int, seen map[string]int) error {
	req := &tg.MessagesGetDialogsRequest{OffsetPeer: &tg.InputPeerEmpty{}, Limit: CHAT_LIST_PAGE}
	req.SetFolderID(archive)
	for {
		var answer tg.MessagesDialogsClass
		if err := under(ctx, session, familyChats, func(ctx context.Context) (err error) {
			answer, err = api.MessagesGetDialogs(ctx, req)
			return err
		}); err != nil {
			return err
		}
		page, ok := answer.AsModified()
		if !ok {
			return nil
		}
		if err := session.peers.meet(ctx, page.GetUsers(), page.GetChats()); err != nil {
			return err
		}
		fresh := 0
		if err := m.inTurn(ctx, session, func(r *run) error {
			r.name(page.GetUsers(), page.GetChats())
			dates := datesOf(page)
			for _, class := range page.GetDialogs() {
				dialog, ok := class.(*tg.Dialog)
				if !ok {
					continue
				}
				if _, again := seen[peerAddress(dialog.Peer)]; again {
					continue
				}
				seen[peerAddress(dialog.Peer)] = dialog.TopMessage
				fresh++
				if err := r.listed(ctx, dialog, archive, unix(dates[messageKey{peerAddress(dialog.Peer), dialog.TopMessage}])); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if _, all := answer.(*tg.MessagesDialogs); all || fresh == 0 {
			return nil
		}
		if !nextDialogs(ctx, session, page, req) {
			return nil
		}
		if err := sleep(ctx, CHAT_LIST_PACE); err != nil {
			return err
		}
	}
}

// nextDialogs moves the read past a page: past its last chat whose newest message
// came with it.
func nextDialogs(ctx context.Context, session *Session, page tg.ModifiedMessagesDialogs, req *tg.MessagesGetDialogsRequest) bool {
	dates := datesOf(page)
	dialogs := page.GetDialogs()
	for i := len(dialogs) - 1; i >= 0; i-- {
		dialog, ok := dialogs[i].(*tg.Dialog)
		if !ok || dialog.Pinned { // the pinned come first, whatever their date
			continue
		}
		chat := peerAddress(dialog.Peer)
		date, found := dates[messageKey{chat, dialog.TopMessage}]
		if !found {
			continue
		}
		peer, err := session.peers.input(ctx, chat)
		if err != nil {
			continue
		}
		req.OffsetDate, req.OffsetID, req.OffsetPeer = date, dialog.TopMessage, peer
		return true
	}
	return false
}

// datesOf is when each message a page of the list came with was sent.
func datesOf(page tg.ModifiedMessagesDialogs) map[messageKey]int {
	dates := make(map[messageKey]int)
	for _, class := range page.GetMessages() {
		switch msg := class.(type) {
		case *tg.Message:
			dates[messageKey{peerAddress(msg.PeerID), msg.ID}] = msg.Date
		case *tg.MessageService:
			dates[messageKey{peerAddress(msg.PeerID), msg.ID}] = msg.Date
		}
	}
	return dates
}

// listed takes in what the list says of one chat, its newest message sent at at.
func (r *run) listed(ctx context.Context, dialog *tg.Dialog, archive int, at time.Time) error {
	chat := peerAddress(dialog.Peer)
	state, err := r.hear(ctx, chat)
	if err != nil {
		return err
	}
	state.Archived, state.MutedUntil = archive == folderArchive, muteOf(dialog.NotifySettings)
	state.Listed, state.LastAt = true, millis(at)
	if kind, name, _, err := r.chatFacts(ctx, chat); err != nil {
		return err
	} else if verdict, err := r.m.judgeChat(ctx, r.session, sighting{
		chat: chat, kind: kind, line: lineTraffic, name: name, members: state.Members,
	}); err != nil || verdict == refuseIgnored {
		state.LastAt = 0 // a chat turned away keeps no trace of its activity
	}
	r.change(chat, state)
	channel, ok := r.chats[chat].(*tg.Channel)
	if pts, known := dialog.GetPts(); ok && known {
		return r.m.follows(ctx, r.session, channel, pts)
	}
	return nil
}

// follows makes the session follow a `-100` chat from pts, unless it does. One the
// account joined while the session was away has messages since that nobody will
// tell of: they are read back.
func (m *Manager) follows(ctx context.Context, session *Session, channel *tg.Channel, pts int) error {
	if channel.Left || channel.Min {
		return nil
	}
	owed := session.sinceJoined(channel)
	if err := session.sync.follow(ctx, channel.ID, pts, owed); err != nil || owed == nil {
		return err
	}
	session.owes()
	return nil
}

// oweSinceJoined notes what a `-100` chat is to be read back of, when it is to be, before
// the session follows it.
func (m *Manager) oweSinceJoined(ctx context.Context, session *Session, channel *tg.Channel) error {
	owed := session.sinceJoined(channel)
	if owed == nil {
		return nil
	}
	if err := m.persist(ctx, "read-back", func(ctx context.Context) error {
		return saveReadBack(ctx, m.store.DB, session.key().String(), *owed)
	}); err != nil {
		return err
	}
	session.owes()
	return nil
}

// sinceJoined is the read-back of a `-100` chat since the account joined it, if it did
// while the session was away or since; else nil.
func (session *Session) sinceJoined(channel *tg.Channel) *readBack {
	since, joined := fromMillis(session.connectedFrom.Load()), unix(channel.Date)
	if since.IsZero() || !joined.After(since) {
		return nil
	}
	return &readBack{chat: channelAddress(channel.ID), since: joined}
}
