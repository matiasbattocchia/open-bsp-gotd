package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// Telegram lets an account address only who it has met: each person and each
// `-100` chat comes with an access hash, good for this account alone, and a call
// that names one without it is refused. So the bridge keeps what every update,
// chat list and page says of them: the hash, and the name an update that says only
// a number is named by. It is a session's own, kept for its life and forgotten
// with it, and never leaves the bridge.

// PEERS_CACHED is how many of a session's peers are held in memory; the rest are
// read from the store when an update names them.
const PEERS_CACHED = 5000

// What a peer is.
const (
	peerPerson    = "person"
	peerBot       = "bot"
	peerGroup     = "group"      // a basic group, which needs no hash
	peerBig       = "supergroup" // a group on a `-100` id
	peerBroadcast = "channel"
)

// peer is what the session holds of somebody, or of a chat.
type peer struct {
	kind string
	hash int64
	// A person's or a chat's name, its @handle without the @, and a person's phone when
	// Telegram shows it to the account.
	name, username, phone string
	// The person is in the account's contacts.
	saved bool
	// Telegram gave only a glimpse of them, whose hash addresses nobody (`min`):
	// they are reached through a message they were seen in.
	glimpse    bool
	viaChat    string
	viaMessage int
}

// chatKind is what a rule judges the peer's chat as.
func (p peer) chatKind() chatKind {
	switch p.kind {
	case peerGroup, peerBig:
		return chatGroup
	case peerBroadcast:
		return chatChannel
	}
	return chatDirect
}

// errUnknownPeer is a person or a chat the session never met.
var errUnknownPeer = errors.New("this account has not met it")

// namesOf are what a person goes by, as GET …/people and the `profile` word say it once
// their profile is read: nil for what they have none of, and an error when that is not
// known. An answer that leaves the account itself out adds nothing to what the session
// knows of it, which may be only what its connection said: it met nobody of that address,
// or kept a hash of theirs and no name.
func (s *Session) namesOf(ctx context.Context, who string) (name, username *string, err error) {
	known, met, err := s.peers.get(ctx, who)
	if err != nil {
		return nil, nil, err
	}
	if self := s.self.Load(); known.name == "" && who == s.Address && self != nil {
		known, met = personPeer(self), true
	}
	if !met {
		return nil, nil, fmt.Errorf("the name of %s is not known: %w", who, errUpstream)
	}
	if known.name != "" {
		name = &known.name
	}
	if known.username != "" {
		username = &known.username
	}
	return name, username, nil
}

// peerStore is a session's peers.
type peerStore struct {
	m       *Manager
	session string
	self    string // the account's own address

	mu    sync.Mutex
	known map[string]peer
}

var (
	_ updates.ChannelAccessHasher = (*peerStore)(nil)
	_ updates.UserAccessHasher    = (*peerStore)(nil)
)

// get is the peer at an address; found is false when the session never met it.
func (s *peerStore) get(ctx context.Context, address string) (p peer, found bool, err error) {
	s.mu.Lock()
	p, found = s.known[address]
	s.mu.Unlock()
	if found {
		return p, true, nil
	}
	err = s.m.store.DB.QueryRowContext(ctx, `
		select kind, access_hash, name, username, phone, saved, glimpse, via_chat, via_message
		from bridge_peers where session = $1 and peer = $2`, s.session, address).
		Scan(&p.kind, &p.hash, &p.name, &p.username, &p.phone, &p.saved, &p.glimpse, &p.viaChat, &p.viaMessage)
	if errors.Is(err, sql.ErrNoRows) {
		return peer{}, false, nil
	}
	if err != nil {
		return peer{}, false, fmt.Errorf("read peer %s: %w", address, err)
	}
	s.cache(address, p)
	return p, true, nil
}

func (s *peerStore) cache(address string, p peer) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.known == nil {
		s.known = make(map[string]peer)
	}
	if len(s.known) >= PEERS_CACHED {
		for other := range s.known { // any one: the store has them all
			delete(s.known, other)
			break
		}
	}
	s.known[address] = p
}

// put keeps what changed of a peer. A glimpse never replaces what the account
// holds of somebody it really met.
func (s *peerStore) put(ctx context.Context, address string, next peer) error {
	have, found, err := s.get(ctx, address)
	if err != nil {
		return err
	}
	if found && next.glimpse && !have.glimpse {
		return nil
	}
	if found && next.glimpse && next.viaChat == "" {
		next.viaChat, next.viaMessage = have.viaChat, have.viaMessage
	}
	if found && next == have {
		return nil
	}
	if _, err := s.m.store.DB.ExecContext(ctx, `
		insert into bridge_peers (session, peer, kind, access_hash, name, username, saved, glimpse, via_chat, via_message, phone)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		on conflict (session, peer) do update set
			kind = excluded.kind, access_hash = excluded.access_hash, name = excluded.name, username = excluded.username,
			saved = excluded.saved, glimpse = excluded.glimpse, via_chat = excluded.via_chat, via_message = excluded.via_message,
			phone = excluded.phone`,
		s.session, address, next.kind, next.hash, next.name, next.username, next.saved, next.glimpse, next.viaChat, next.viaMessage, next.phone); err != nil {
		return fmt.Errorf("keep peer %s: %w", address, err)
	}
	s.cache(address, next)
	return nil
}

// meet keeps everybody and every chat an update, a list or a page names.
func (s *peerStore) meet(ctx context.Context, users []tg.UserClass, chats []tg.ChatClass) error {
	for _, class := range users {
		if user, ok := class.(*tg.User); ok {
			if err := s.put(ctx, userAddress(user.ID), personPeer(user)); err != nil {
				return err
			}
		}
	}
	for _, class := range chats {
		address, p, ok := chatPeer(class)
		if !ok {
			continue
		}
		if err := s.put(ctx, address, p); err != nil {
			return err
		}
	}
	return nil
}

// meetAll is meet for what Telegram sends by itself, tried until it lands. Whom the store
// refuses every time while it takes others is let go: what they wrote is not held for
// their name.
func (m *Manager) meetAll(ctx context.Context, session *Session, users []tg.UserClass, chats []tg.ChatClass) error {
	tries := 0
	return m.persist(ctx, "peers", func(ctx context.Context) error {
		err := session.peers.meet(ctx, users, chats)
		if tries++; err != nil && tries >= INTAKE_TRIES && m.takesWrites(ctx, session) == nil {
			m.log.Error("the store refuses whom an update names: they are not kept", "session", session.key(), "error", err)
			return nil
		}
		return err
	})
}

func personPeer(user *tg.User) peer {
	p := peer{
		kind: peerPerson, hash: user.AccessHash, name: personName(user), username: handleOf(user.Username, user.Usernames),
		phone: clean(user.Phone), saved: user.Contact, glimpse: user.Min,
	}
	if user.Bot {
		p.kind = peerBot
	}
	return p
}

// chatPeer is what a chat an update names is; ok is false for one that says
// nothing of itself.
func chatPeer(class tg.ChatClass) (address string, p peer, ok bool) {
	switch chat := class.(type) {
	case *tg.Chat:
		return groupAddress(chat.ID), peer{kind: peerGroup, name: clean(chat.Title)}, true
	case *tg.Channel:
		p := peer{kind: peerBig, hash: chat.AccessHash, name: clean(chat.Title), username: handleOf(chat.Username, chat.Usernames), glimpse: chat.Min}
		if chat.Broadcast {
			p.kind = peerBroadcast
		}
		return channelAddress(chat.ID), p, true
	}
	return "", peer{}, false
}

// personName is a person's first and last name as one.
func personName(user *tg.User) string {
	return strings.TrimSpace(clean(user.FirstName + " " + user.LastName))
}

// handleOf is the @handle somebody goes by: the one Telegram gives, or the first
// in use of those it lists.
func handleOf(username string, listed []tg.Username) string {
	if username != "" {
		return clean(username)
	}
	for _, one := range listed {
		if one.Active {
			return clean(one.Username)
		}
	}
	return ""
}

// goingBy is the address of who goes by an @handle, "" for nobody the session met, and
// when several did: one of them does no more, and which is not known.
func (s *peerStore) goingBy(ctx context.Context, handle string) (string, error) {
	rows, err := s.m.store.DB.QueryContext(ctx, `
		select peer from bridge_peers where session = $1 and lower(username) = $2 limit 2`, s.session, strings.ToLower(handle))
	if err != nil {
		return "", fmt.Errorf("find @%s: %w", handle, err)
	}
	defer rows.Close()
	var found []string
	for rows.Next() {
		var address string
		if err := rows.Scan(&address); err != nil {
			return "", err
		}
		found = append(found, address)
	}
	if len(found) != 1 {
		return "", rows.Err()
	}
	if found[0] == s.self {
		return "", rows.Err() // the account's own is read off the account
	}
	return found[0], rows.Err()
}

// seenIn notes a message somebody was seen in, for one the session holds only a
// glimpse of: it is what a call names them by.
func (s *peerStore) seenIn(ctx context.Context, address, chat string, message int) error {
	p, found, err := s.get(ctx, address)
	if err != nil || !found || !p.glimpse || (p.viaChat == chat && p.viaMessage != 0) {
		return err
	}
	p.viaChat, p.viaMessage = chat, message
	return s.put(ctx, address, p)
}

// SetChannelAccessHash and the three beside it are gotd's: its update manager
// keeps the hashes of whom updates name, and asks for a chat's when it resumes.
// They are kept before the chat's place is, so a place never lacks its hash.
func (s *peerStore) SetChannelAccessHash(ctx context.Context, _, channelID, accessHash int64) error {
	return s.setHash(ctx, channelAddress(channelID), peerBig, accessHash)
}

func (s *peerStore) GetChannelAccessHash(ctx context.Context, _, channelID int64) (int64, bool, error) {
	return s.hashOf(ctx, channelAddress(channelID))
}

func (s *peerStore) SetUserAccessHash(ctx context.Context, _, userID, accessHash int64) error {
	return s.setHash(ctx, userAddress(userID), peerPerson, accessHash)
}

func (s *peerStore) GetUserAccessHash(ctx context.Context, _, userID int64) (int64, bool, error) {
	return s.hashOf(ctx, userAddress(userID))
}

func (s *peerStore) setHash(ctx context.Context, address, kind string, hash int64) error {
	return s.m.persist(ctx, "access hash", func(ctx context.Context) error {
		p, found, err := s.get(ctx, address)
		if err != nil || (found && !p.glimpse && p.hash == hash) {
			return err
		}
		if !found {
			p.kind = kind
		}
		p.hash, p.glimpse, p.viaChat, p.viaMessage = hash, false, "", 0
		return s.put(ctx, address, p)
	})
}

func (s *peerStore) hashOf(ctx context.Context, address string) (hash int64, found bool, err error) {
	err = s.m.persist(ctx, "read of an access hash", func(ctx context.Context) error {
		p, known, err := s.get(ctx, address)
		hash, found = p.hash, known && !p.glimpse
		return err
	})
	return hash, found, err
}

// input is how a call names a person or a chat by its address. A basic group is
// named by its id alone; anybody else must have been met: errUnknownPeer.
func (s *peerStore) input(ctx context.Context, address string) (tg.InputPeerClass, error) {
	kind, id, err := mapping.ParseChatAddress(address)
	if err != nil {
		return nil, err
	}
	if kind == mapping.Chat {
		return &tg.InputPeerChat{ChatID: id}, nil
	}
	if address == s.self {
		return &tg.InputPeerSelf{}, nil
	}
	p, found, err := s.get(ctx, address)
	if err != nil {
		return nil, err
	}
	switch {
	case !found:
		return nil, fmt.Errorf("%s: %w", address, errUnknownPeer)
	case kind == mapping.Channel && !p.glimpse:
		return &tg.InputPeerChannel{ChannelID: id, AccessHash: p.hash}, nil
	case !p.glimpse:
		return &tg.InputPeerUser{UserID: id, AccessHash: p.hash}, nil
	case p.viaMessage == 0 || p.viaChat == address:
		return nil, fmt.Errorf("%s: %w", address, errUnknownPeer)
	}
	via, err := s.input(ctx, p.viaChat)
	if err != nil {
		return nil, err
	}
	if kind == mapping.Channel {
		return &tg.InputPeerChannelFromMessage{Peer: via, MsgID: p.viaMessage, ChannelID: id}, nil
	}
	return &tg.InputPeerUserFromMessage{Peer: via, MsgID: p.viaMessage, UserID: id}, nil
}

// person is how a call names a person by their address.
func (s *peerStore) person(ctx context.Context, address string) (tg.InputUserClass, error) {
	input, err := s.input(ctx, address)
	if err != nil {
		return nil, err
	}
	switch input := input.(type) {
	case *tg.InputPeerSelf:
		return &tg.InputUserSelf{}, nil
	case *tg.InputPeerUser:
		return &tg.InputUser{UserID: input.UserID, AccessHash: input.AccessHash}, nil
	case *tg.InputPeerUserFromMessage:
		return &tg.InputUserFromMessage{Peer: input.Peer, MsgID: input.MsgID, UserID: input.UserID}, nil
	}
	return nil, fmt.Errorf("%s is no person", address)
}

// channel is how a call names a `-100` chat by its address.
func (s *peerStore) channel(ctx context.Context, address string) (tg.InputChannelClass, error) {
	input, err := s.input(ctx, address)
	if err != nil {
		return nil, err
	}
	switch input := input.(type) {
	case *tg.InputPeerChannel:
		return &tg.InputChannel{ChannelID: input.ChannelID, AccessHash: input.AccessHash}, nil
	case *tg.InputPeerChannelFromMessage:
		return &tg.InputChannelFromMessage{Peer: input.Peer, MsgID: input.MsgID, ChannelID: input.ChannelID}, nil
	}
	return nil, fmt.Errorf("%s is no -100 chat", address)
}

// peerAddress is the address of whoever, or whatever chat, Telegram names.
func peerAddress(p tg.PeerClass) string {
	switch p := p.(type) {
	case *tg.PeerUser:
		return userAddress(p.UserID)
	case *tg.PeerChat:
		return groupAddress(p.ChatID)
	case *tg.PeerChannel:
		return channelAddress(p.ChannelID)
	}
	return ""
}
