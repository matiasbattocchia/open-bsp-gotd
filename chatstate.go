package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/gotd/td/tg"
	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// What the bridge knows of a chat beside its messages: how the account's own app
// shows it (muted, archived), how many are in it, and the facts Telegram says
// changed without saying to what (its description, its link, …). Each line of a
// chat carries the first; the last are what a change is told from. It is held in
// memory once read, and written with the lines that moved it.

// CHAT_READ_EVERY is how often a chat's facts are read whole while it has traffic,
// CHAT_READ_RETRY how long a read that failed is not tried again.
const (
	CHAT_READ_EVERY = 24 * time.Hour
	CHAT_READ_RETRY = 10 * time.Minute
)

// chatState is what the session knows of one chat.
type chatState struct {
	// The title a rename is told from.
	Title string `json:"title,omitempty"`
	// The chat's own setting, nil while it has none and follows its kind's
	// (muteDefaults): muted until then, 0 not muted.
	MutedUntil *int `json:"muted_until,omitempty"`
	Archived   bool `json:"archived,omitempty"`
	Members    int  `json:"members,omitempty"`
	// The account is its creator, or an admin in it.
	Admin bool `json:"admin,omitempty"`
	// Only its admins may send, nil while nothing said, and for a channel.
	Announce *bool `json:"announce,omitempty"`
	// The community it belongs to, by Telegram's id, whose name is kept under a key of
	// its own (communityKey).
	Community int64 `json:"community,omitempty"`
	// Its picture, by Telegram's id, "" for one that has none, nil while nothing said.
	Picture *string `json:"picture,omitempty"`
	// The account is not in it any more.
	Left bool `json:"left,omitempty"`
	// It was in the account's chat list when that was last read, and when it last had
	// traffic by it, in milliseconds: nothing for a chat on ignore.
	Listed bool  `json:"listed,omitempty"`
	LastAt int64 `json:"last_at,omitempty"`
	// The account's chat folders, kept under a key of their own (folders.go).
	Folders map[int]folder `json:"folders,omitempty"`

	// When the facts below were last read, whether one of them moved since with no
	// read to say which, and what they were.
	ReadAt      int64  `json:"read_at,omitempty"`
	Stale       bool   `json:"stale,omitempty"`
	Description string `json:"description,omitempty"`
	InviteLink  string `json:"invite_link,omitempty"`
	Approval    bool   `json:"approval,omitempty"`
	Linked      string `json:"linked,omitempty"`

	// Under the chat list's key alone (chatlist.go), the history a pairing asked for: from
	// then on, in milliseconds, until it is asked for chat by chat (historyrequest.go).
	HistorySince int64 `json:"history_since,omitempty"`
}

// The keys the mute of each kind of chat is kept under, for the chats with no
// setting of their own.
const (
	muteDirect    = "default:users"
	muteGroups    = "default:chats"
	muteBroadcast = "default:broadcasts"
)

// chatStates are a session's, by the chat's address.
type chatStates struct {
	mu     sync.Mutex
	known  map[string]*chatState // nil for a chat nothing is known of
	failed map[string]time.Time  // when a chat's read last failed
	untold map[string]time.Time  // when Telegram last refused to tell a group's size
	sized  map[string]int        // the size a group was last read to have, for a rule
	// When a channel nothing says of was last read, and is one the account only follows.
	follows map[string]time.Time
	// When the name of a community nothing says may be asked for again.
	unnamed map[int64]time.Time
}

func (c *chatStates) set(chat string, state *chatState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.known == nil {
		c.known = make(map[string]*chatState)
	}
	c.known[chat] = state
}

// chatState is what is known of a chat as of this run; the caller changes it
// through change.
func (r *run) chatState(ctx context.Context, chat string) (chatState, error) {
	for at := r; at != nil; at = at.parent {
		if state, ok := at.states[chat]; ok {
			return *state, nil
		}
	}
	states := &r.session.states
	states.mu.Lock()
	state, known := states.known[chat]
	states.mu.Unlock()
	if !known {
		var raw string
		err := r.m.store.DB.QueryRowContext(ctx, `
			select state from bridge_chat_state where session = $1 and chat = $2`, r.session.key().String(), chat).Scan(&raw)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return chatState{}, fmt.Errorf("read what is known of %s: %w", chat, err)
		default:
			state = &chatState{}
			if err := json.Unmarshal([]byte(raw), state); err != nil {
				return chatState{}, fmt.Errorf("what is known of %s: %w", chat, err)
			}
		}
		states.set(chat, state)
	}
	if state == nil {
		return chatState{}, nil
	}
	return *state, nil
}

// change keeps what is known of a chat from here on.
func (r *run) change(chat string, state chatState) {
	if r.states == nil {
		r.states = make(map[string]*chatState)
	}
	r.states[chat] = &state
}

func writeChatState(ctx context.Context, db execer, session, chat string, state *chatState) error {
	raw, err := json.Marshal(state)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
		insert into bridge_chat_state (session, chat, state) values ($1, $2, $3)
		on conflict (session, chat) do update set state = excluded.state`, session, chat, string(raw))
	return err
}

// chatFacts is what the bridge holds of a chat without a read: its kind, its
// name, and how many are in it, 0 when it does not know.
func (r *run) chatFacts(ctx context.Context, chat string) (kind chatKind, name string, members int, err error) {
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return 0, "", 0, err
	}
	members = state.Members
	defer func() { name = clean(name) }()
	switch named := r.chats[chat].(type) {
	case *tg.Chat:
		return chatGroup, named.Title, named.ParticipantsCount, nil
	case *tg.ChatForbidden:
		return chatGroup, named.Title, members, nil
	case *tg.Channel:
		if named.ParticipantsCount > 0 {
			members = named.ParticipantsCount
		}
		if named.Broadcast {
			return chatChannel, named.Title, members, nil
		}
		return chatGroup, named.Title, members, nil
	case *tg.ChannelForbidden:
		if named.Broadcast {
			return chatChannel, named.Title, members, nil
		}
		return chatGroup, named.Title, members, nil
	}
	known, found, err := r.session.peers.get(ctx, chat)
	if err != nil {
		return 0, "", 0, err
	}
	if found {
		return known.chatKind(), known.name, members, nil
	}
	of, _, err := mapping.ParseChatAddress(chat)
	if err != nil {
		return 0, "", 0, err
	}
	if of == mapping.User {
		return chatDirect, "", 0, nil
	}
	return chatGroup, "", members, nil
}

// handleOf is the public @handle of a group or a channel, "" for a private one.
func (r *run) handleOf(ctx context.Context, chat string) (string, error) {
	if positive(chat) {
		return "", nil
	}
	if named, ok := r.chats[chat].(*tg.Channel); ok {
		return handleOf(named.Username, named.Usernames), nil
	}
	known, _, err := r.session.peers.get(ctx, chat)
	return known.username, err
}

// chatPhoto is the picture Telegram says a chat has, by its id, 0 for none; said is false
// when what it answers of the chat says nothing of it.
func chatPhoto(class tg.ChatClass) (id int64, said bool) {
	var photo tg.ChatPhotoClass
	switch chat := class.(type) {
	case *tg.Chat:
		photo = chat.Photo
	case *tg.Channel:
		if !chat.Min {
			photo = chat.Photo
		}
	}
	if shown, ok := photo.(*tg.ChatPhoto); ok {
		id = shown.PhotoID
	}
	return id, photo != nil
}

// pictureID is chatPhoto as a consumer is told it: "" for none, nil for nothing said.
func pictureID(class tg.ChatClass) *string {
	id, said := chatPhoto(class)
	if !said {
		return nil
	}
	picture := ""
	if id != 0 {
		picture = strconv.FormatInt(id, 10)
	}
	return &picture
}

// adminsOnly is whether only a group's admins may send there, as what Telegram answers of
// it says, nil when that says nothing of it: a glimpse of the group, or a channel, which
// has no such setting.
func adminsOnly(class tg.ChatClass) *bool {
	switch chat := class.(type) {
	case *tg.Chat:
		return new(noText(chat.DefaultBannedRights))
	case *tg.Channel:
		if !chat.Min && !chat.Broadcast {
			return new(noText(chat.DefaultBannedRights))
		}
	}
	return nil
}

// noText is whether a group's default rights keep its members from writing: with the flag
// for every message, or with the one for text, which is what Telegram's apps now set.
func noText(banned tg.ChatBannedRights) bool { return banned.SendMessages || banned.SendPlain }

// hear takes in what an update says of a chat by naming it: how many are in it, its
// picture, who may send there, and the account's place there.
func (r *run) hear(ctx context.Context, chat string) (chatState, error) {
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return state, err
	}
	next, moved := state, false
	title := func(now string) {
		if next.Title == "" { // from there on a rename's own line moves it
			next.Title = now
		}
	}
	if picture := pictureID(r.chats[chat]); picture != nil && (state.Picture == nil || *state.Picture != *picture) {
		next.Picture, moved = picture, true
	}
	if only := adminsOnly(r.chats[chat]); only != nil && (state.Announce == nil || *state.Announce != *only) {
		next.Announce, moved = only, true
	}
	switch said := r.chats[chat].(type) {
	case *tg.Chat:
		title(said.Title)
		_, admin := said.GetAdminRights()
		next.Members, next.Admin = said.ParticipantsCount, said.Creator || admin
	case *tg.Channel:
		if said.Min {
			break
		}
		title(said.Title)
		_, admin := said.GetAdminRights()
		next.Admin, next.Community = said.Creator || admin, said.LinkedCommunityID
		if said.ParticipantsCount > 0 {
			next.Members = said.ParticipantsCount
		}
	}
	if !r.history && (moved || next.Members != state.Members || next.Admin != state.Admin || next.Title != state.Title || next.Community != state.Community) {
		r.change(chat, next)
	}
	return next, nil
}

// communityKey is what the name of a community is kept under, among the chats' states:
// it is a list of groups, in which nobody writes.
func communityKey(id int64) string { return fmt.Sprintf("community:%d", id) }

// communityName is what a community goes by, as the update names it or as it was last
// heard of, "" when nothing said it.
func (r *run) communityName(ctx context.Context, id int64) (string, error) {
	if id == 0 {
		return "", nil
	}
	switch said := r.chats[communityKey(id)].(type) {
	case *tg.Community:
		return clean(said.Title), nil
	case *tg.CommunityForbidden:
		return clean(said.Title), nil
	}
	known, err := r.chatState(ctx, communityKey(id))
	return known.Title, err
}

// community is communityName for a line on its way out: the name is kept, and read when
// nothing ever said it. The account's communities are read together, not again for a day
// when this one is not among them; a read that failed leaves the line without the name.
func (r *run) community(ctx context.Context, id int64) (string, error) {
	name, err := r.communityName(ctx, id)
	if err != nil || id == 0 || r.history {
		return name, err
	}
	if name == "" {
		if err := r.readCommunities(ctx, id); err != nil {
			return "", err
		}
		if name, err = r.communityName(ctx, id); err != nil {
			return "", err
		}
	}
	known, err := r.chatState(ctx, communityKey(id))
	if err == nil && known.Title != name {
		r.change(communityKey(id), chatState{Title: name})
	}
	return name, err
}

func (r *run) readCommunities(ctx context.Context, id int64) error {
	states := &r.session.states
	states.mu.Lock()
	wait := r.m.now().Before(states.unnamed[id])
	states.mu.Unlock()
	api, err := r.session.api()
	if wait || err != nil {
		return nil
	}
	var answer tg.MessagesChatsClass
	again := CHAT_READ_EVERY
	if err := r.m.limited(ctx, r.session, familyChats, func(ctx context.Context) (err error) {
		answer, err = api.CommunitiesGetJoinedCommunities(ctx)
		return err
	}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.m.log.Warn("the account's communities are not read", "session", r.session.key(), "error", err)
		again = CHAT_READ_RETRY
	} else {
		r.name(nil, answer.GetChats())
	}
	states.mu.Lock()
	defer states.mu.Unlock()
	if states.unnamed == nil {
		states.unnamed = make(map[int64]time.Time)
	}
	states.unnamed[id] = r.m.now().Add(again)
	return nil
}

// facts are what a line says of its chat, and the account's marks on it.
type facts struct {
	kind             chatKind
	name, username   string
	community        string
	members          int
	admin, broadcast bool
	announce         *bool
	muted, archived  bool
}

// factsOf is what the lines of an admitted chat say of it. A group or a channel
// is read whole first, when it is due: that is where a -100 chat says how many are
// in it, and what later changes are told from.
func (r *run) factsOf(ctx context.Context, chat string, at time.Time) (facts, error) {
	kind, name, _, err := r.chatFacts(ctx, chat)
	if err != nil {
		return facts{}, err
	}
	f := facts{kind: kind, name: name, broadcast: kind == chatChannel}
	if f.username, err = r.handleOf(ctx, chat); err != nil {
		return facts{}, err
	}
	if kind != chatDirect && !r.history {
		if err := r.readChat(ctx, chat, at, false); err != nil {
			return facts{}, err
		}
	}
	state, err := r.hear(ctx, chat)
	if err != nil {
		return facts{}, err
	}
	if kind != chatDirect {
		f.members, f.admin, f.announce = state.Members, state.Admin, state.Announce
		if f.community, err = r.community(ctx, state.Community); err != nil {
			return facts{}, err
		}
	}
	if r.history { // the marks are of what comes in now
		return f, nil
	}
	f.archived = state.Archived
	f.muted, err = r.muted(ctx, kind, state)
	return f, err
}

// muted is whether the account silenced the chat, by itself or with its kind.
func (r *run) muted(ctx context.Context, kind chatKind, state chatState) (bool, error) {
	until := state.MutedUntil
	if until == nil {
		all, err := r.chatState(ctx, map[chatKind]string{chatDirect: muteDirect, chatGroup: muteGroups, chatChannel: muteBroadcast}[kind])
		if err != nil {
			return false, err
		}
		until = all.MutedUntil
	}
	return until != nil && int64(*until) > r.m.now().Unix(), nil
}

// readChat reads a chat whole when it is due, or now, and says what moved since it
// was last read, dated at: its description, its link, whether joining asks an
// admin, the chat tied to it. The first read says nothing: it is what the next is
// told from. A read Telegram refuses, for its rate or because the account may not,
// leaves things as they are, and is tried again later.
func (r *run) readChat(ctx context.Context, chat string, at time.Time, now bool) error {
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return err
	}
	due := state.Stale || r.m.now().Sub(fromMillis(state.ReadAt)) >= CHAT_READ_EVERY
	if state.Left || (!now && !due) {
		return nil
	}
	states := &r.session.states
	states.mu.Lock()
	failed := states.failed[chat]
	states.mu.Unlock()
	if !failed.IsZero() && r.m.now().Sub(failed) < CHAT_READ_RETRY && !now {
		return nil
	}
	full, err := r.m.readFullChat(ctx, r.session, chat)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.m.log.Warn("a chat's facts are not read", "session", r.session.key(), "chat", chat, "error", err)
		if now && !state.Stale {
			state.Stale = true
			r.change(chat, state)
		}
		if errors.Is(err, errNotConnected) {
			return nil
		}
		states.mu.Lock()
		if states.failed == nil {
			states.failed = make(map[string]time.Time)
		}
		states.failed[chat] = r.m.now()
		states.mu.Unlock()
		return nil
	}
	if err := r.session.peers.meet(ctx, full.users, full.chats); err != nil {
		return err
	}
	r.name(nil, full.chats)
	if channel, ok := r.chats[chat].(*tg.Channel); ok && full.pts > 0 {
		if err := r.m.follows(ctx, r.session, channel, full.pts); err != nil {
			return err
		}
	}

	next := state
	next.Stale = false
	next.ReadAt, next.Description, next.InviteLink = millis(r.m.now()), full.description, full.inviteLink
	next.Approval, next.Linked = full.approval, full.linked
	if full.members > 0 {
		next.Members = full.members
	}
	if full.muteUntil != nil {
		next.MutedUntil = full.muteUntil
	}
	next.Archived = full.archived
	r.change(chat, next)
	if state.ReadAt == 0 {
		return nil
	}
	line := WebhookRoom{Address: chat, Timestamp: stamp(at)}
	moved := false
	if next.Description != state.Description {
		line.Description, moved = &next.Description, true
	}
	if next.InviteLink != state.InviteLink {
		line.InviteLink, moved = &next.InviteLink, true
	}
	if next.Approval != state.Approval {
		line.Approval, moved = &next.Approval, true
	}
	if next.Linked != state.Linked {
		moved = true
		for tied, into := range map[string]*[]roomLink{state.Linked: &line.Unlinked, next.Linked: &line.Linked} {
			if tied != "" {
				_, name, _, err := r.chatFacts(ctx, tied)
				if err != nil {
					return err
				}
				*into = []roomLink{{Address: tied, Name: name, Type: "discussion"}}
			}
		}
	}
	if !moved {
		return nil
	}
	return r.chatLine(ctx, line, at)
}

// fullChat is what a read of a chat says of it.
type fullChat struct {
	users []tg.UserClass
	chats []tg.ChatClass

	description, inviteLink, linked string
	approval, archived              bool
	members                         int
	muteUntil                       *int
	pts                             int // a -100 chat's
}

// readFullChat asks Telegram for a chat whole.
func (m *Manager) readFullChat(ctx context.Context, session *Session, chat string) (*fullChat, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	kind, id, err := mapping.ParseChatAddress(chat)
	if err != nil {
		return nil, err
	}
	var answer *tg.MessagesChatFull
	if err := m.limited(ctx, session, familyChats, func(ctx context.Context) error {
		if kind == mapping.Chat {
			answer, err = api.MessagesGetFullChat(ctx, id)
			return err
		}
		channel, err := session.peers.channel(ctx, chat)
		if err != nil {
			return err
		}
		answer, err = api.ChannelsGetFullChannel(ctx, channel)
		return err
	}); err != nil {
		return nil, err
	}
	full := &fullChat{users: answer.Users, chats: answer.Chats}
	link := func(invite tg.ExportedChatInviteClass) string {
		if invite, ok := invite.(*tg.ChatInviteExported); ok {
			return invite.Link
		}
		return ""
	}
	switch said := answer.FullChat.(type) {
	case *tg.ChatFull:
		full.description, full.inviteLink, full.archived = said.About, link(said.ExportedInvite), said.FolderID == folderArchive
		full.muteUntil = muteOf(said.NotifySettings)
		if roster, ok := said.Participants.(*tg.ChatParticipants); ok {
			full.members = len(roster.Participants)
		}
	case *tg.ChannelFull:
		full.description, full.inviteLink, full.archived = said.About, link(said.ExportedInvite), said.FolderID == folderArchive
		full.muteUntil, full.members, full.pts = muteOf(said.NotifySettings), said.ParticipantsCount, said.Pts
		if said.LinkedChatID != 0 {
			full.linked = channelAddress(said.LinkedChatID)
		}
	}
	for _, class := range answer.Chats {
		if channel, ok := class.(*tg.Channel); ok && channelAddress(channel.ID) == chat {
			full.approval = channel.JoinRequest
		}
	}
	return full, nil
}

// folderArchive is the folder Telegram keeps archived chats in.
const folderArchive = 1

// muteOf is a chat's own mute, nil when it follows its kind's.
func muteOf(settings tg.PeerNotifySettings) *int {
	if until, own := settings.GetMuteUntil(); own {
		return &until
	}
	return nil
}

// groupSize is the size of a group nothing said it of: one read of the chat. It answers 0
// for a group Telegram will not tell the size of, and an error while it may yet.
func (m *Manager) groupSize(ctx context.Context, session *Session, chat string) (int, error) {
	r := m.newRun(session, nil, nil)
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return 0, err
	}
	if state.Members > 0 {
		return state.Members, nil
	}
	states := &session.states
	states.mu.Lock()
	untold := states.untold[chat]
	states.mu.Unlock()
	if m.now().Sub(untold) < CHAT_READ_RETRY {
		return 0, nil
	}
	full, err := m.readFullChat(ctx, session, chat)
	if refusedForGood(err) || errors.Is(err, errUnknownPeer) {
		m.log.Warn("a group's size is not read: it passes the rule", "session", session.key(), "chat", chat, "error", err)
		states.mu.Lock()
		if states.untold == nil {
			states.untold = make(map[string]time.Time)
		}
		states.untold[chat] = m.now()
		states.mu.Unlock()
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return full.members, nil
}

// sizeForRule is groupSize for the filter's judge (Manager.readGroupSize): a group is not
// judged till it answers. The size is kept until the chat's own record has it, since what
// is held of a group is judged after the read, by itself (held.go).
func (m *Manager) sizeForRule(ctx context.Context, session *Session, chat string) (int, error) {
	states := &session.states
	states.mu.Lock()
	sized := states.sized[chat]
	states.mu.Unlock()
	if sized > 0 {
		return sized, nil
	}
	size, err := m.groupSize(ctx, session, chat)
	if err != nil {
		return 0, err
	}
	states.mu.Lock()
	defer states.mu.Unlock()
	if states.sized == nil {
		states.sized = make(map[string]int)
	}
	states.sized[chat] = size
	return size, nil
}

// runsChannel is whether the account runs a channel, as its creator or an admin, for a
// sighting whose update does not say it does. One it ran when last heard of still counts:
// the line that says it does no more is the last of it. A channel nothing says of is read
// once; one Telegram will not show is none the account runs.
func (m *Manager) runsChannel(ctx context.Context, session *Session, s sighting) (bool, error) {
	state, err := m.newRun(session, nil, nil).chatState(ctx, s.chat)
	if err != nil || state.Admin || s.role != roleUnsaid || state.Title != "" {
		return state.Admin, err
	}
	states := &session.states
	states.mu.Lock()
	follows := states.follows[s.chat]
	states.mu.Unlock()
	if m.now().Sub(follows) < CHAT_READ_EVERY {
		return false, nil
	}
	full, err := m.readFullChat(ctx, session, s.chat)
	if err != nil && !refusedForGood(err) && !errors.Is(err, errUnknownPeer) {
		return false, err
	}
	if err == nil {
		r := m.newRun(session, nil, full.chats)
		if r.roleIn(s.chat) == roleRuns {
			return true, nil
		}
	}
	states.mu.Lock()
	if states.follows == nil {
		states.follows = make(map[string]time.Time)
	}
	states.follows[s.chat] = m.now()
	states.mu.Unlock()
	return false, nil
}

// chatLine adds a chat's line about itself, with what every line says of its chat.
func (r *run) chatLine(ctx context.Context, line WebhookRoom, at time.Time) error {
	state, err := r.hear(ctx, line.Address)
	if err != nil {
		return err
	}
	kind, name, _, err := r.chatFacts(ctx, line.Address)
	if err != nil {
		return err
	}
	if line.Name == "" {
		line.Name = name
	}
	if line.Timestamp == "" {
		line.Timestamp = stamp(at)
	}
	if kind != chatDirect {
		line.Members, line.Admin, line.Broadcast = state.Members, state.Admin, kind == chatChannel
		if line.Username, err = r.handleOf(ctx, line.Address); err != nil {
			return err
		}
		if line.Community, err = r.community(ctx, state.Community); err != nil {
			return err
		}
	}
	if r.history { // the marks are of what comes in now
		r.room(line)
		return nil
	}
	// a line that silences the chat, or lifts it, is news of the silence: marked, a
	// consumer that hides silenced lines would hide it
	if line.View == nil || (line.View.Archived == nil && line.View.Muted == nil) {
		line.Archived = state.Archived
		if line.Muted, err = r.muted(ctx, kind, state); err != nil {
			return err
		}
	}
	r.room(line)
	return nil
}

// diff is what one list has and the other does not.
func diff(was, is []string) (added, removed []string) {
	for _, one := range is {
		if !slices.Contains(was, one) {
			added = append(added, one)
		}
	}
	for _, one := range was {
		if !slices.Contains(is, one) {
			removed = append(removed, one)
		}
	}
	return added, removed
}
