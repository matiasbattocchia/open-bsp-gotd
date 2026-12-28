package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/text/unicode/norm"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// The read family (API.md): what a consumer reads of a session's account, under
// /sessions/{session}. A read answers what the consumer asked for, filter or not,
// and keeps nothing in the stream, beyond a person's profile, which is posted on
// the contacts feed as every read of it is. Each goes through the account's limits
// (limits.go).

// A page of a list: PAGE lines unless the consumer asks for fewer, or more, up to
// PAGE_MAX.
const (
	PAGE     = 100
	PAGE_MAX = 200
)

// pageOf reads ?limit= and ?cursor=. A cursor is opaque to the consumer.
func pageOf(w http.ResponseWriter, r *http.Request) (after string, limit int, ok bool) {
	query := r.URL.Query()
	limit = PAGE
	if raw := query.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 {
			apiError(w, http.StatusBadRequest, "", fmt.Sprintf("limit %q is a number of lines, 1 or more", raw), nil)
			return "", 0, false
		}
		limit = min(n, PAGE_MAX)
	}
	if raw := query.Get("cursor"); raw != "" {
		data, err := base64.RawURLEncoding.DecodeString(raw)
		if err != nil || len(data) == 0 {
			apiError(w, http.StatusBadRequest, "", "a cursor is the next_cursor a page answered", nil)
			return "", 0, false
		}
		after = string(data)
	}
	return after, limit, true
}

func cursorOf(place string) *string {
	cursor := base64.RawURLEncoding.EncodeToString([]byte(place))
	return &cursor
}

// personOf reads {peer}: the person's address. A number or a handle nobody goes by is
// errNobody.
func (m *Manager) personOf(ctx context.Context, session *Session, raw string) (address string, err error) {
	if raw == "self" {
		return session.Address, nil
	}
	found, err := m.resolve(ctx, session, raw)
	switch {
	case err != nil:
		return "", err
	case !positive(found):
		return "", fmt.Errorf("%s is a chat, not a person: %w", raw, errUnknownPeer)
	}
	return found, nil
}

func (s *Server) handlePeer(w http.ResponseWriter, r *http.Request, session *Session) (string, bool) {
	raw := r.PathValue("peer")
	if strings.HasPrefix(raw, "-") {
		apiError(w, http.StatusBadRequest, "", fmt.Sprintf("%q is no person: an id, @handle, +<E.164> or self", raw), nil)
		return "", false
	}
	address, err := s.manager().personOf(r.Context(), session, raw)
	if errors.Is(err, errNoChat) {
		apiError(w, http.StatusBadRequest, "", fmt.Sprintf("%q is no person: an id, @handle, +<E.164> or self", raw), nil)
		return "", false
	}
	if err != nil {
		callRefused(w, err)
		return "", false
	}
	return address, true
}

// personAnswer is GET …/people/{peer}.
type personAnswer struct {
	Address    string       `json:"address"`
	OnPlatform bool         `json:"on_platform"`
	Name       *string      `json:"name"`
	Username   *string      `json:"username"`
	Profile    *ProfileData `json:"profile"`
}

// handlePerson is GET /sessions/{session}/people/{peer}: who goes by an id, a
// handle or a number, or the account itself, and their profile read afresh.
// Somebody else's is posted on the contacts feed too; the account's own is its
// `profile` word's, and posts nothing.
func (s *Server) handlePerson(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	manager, raw := s.manager(), r.PathValue("peer")
	if number, phone := strings.CutPrefix(raw, "+"); phone {
		if _, err := manager.resolve(r.Context(), session, raw); errors.Is(err, errNobody) {
			writeJSON(w, personAnswer{Address: number})
			return
		}
	}
	address, ok := s.handlePeer(w, r, session)
	if !ok {
		return
	}
	answer := personAnswer{Address: address, OnPlatform: true}
	var (
		profile ProfileData
		err     error
		media   []StreamMedium
	)
	if address == session.Address {
		var self *tg.User
		if profile, self, media, err = manager.readProfile(r.Context(), session, address); err == nil {
			if self != nil {
				session.learnSelf(self)
			}
			err = manager.stream.KeepMedia(r.Context(), session.key().String(), media)
		}
	} else {
		profile, err = manager.postProfile(r.Context(), session, address)
	}
	if err != nil {
		callRefused(w, err)
		return
	}
	answer.Profile = &profile
	name, username := session.ownName(), ""
	if self := session.self.Load(); address == session.Address && self != nil {
		username = handleOf(self.Username, self.Usernames)
	} else if known, _, err := session.peers.get(r.Context(), address); err == nil {
		name, username = known.name, known.username
	}
	if name != "" {
		answer.Name = &name
	}
	if username != "" {
		answer.Username = &username
	}
	writeJSON(w, answer)
}

// handlePersonPicture is GET /sessions/{session}/people/{peer}/picture: the
// picture's bytes, ?size=small (the default) or large, with its id.
func (s *Server) handlePersonPicture(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	large, ok := pictureSize(w, r)
	if !ok {
		return
	}
	address, ok := s.handlePeer(w, r, session)
	if !ok {
		return
	}
	user, err := s.manager().readUser(r.Context(), session, address)
	if err != nil {
		callRefused(w, err)
		return
	}
	id := int64(0)
	if photo, shown := user.Photo.(*tg.UserProfilePhoto); shown {
		id = photo.PhotoID
	}
	s.servePicture(w, r, session, address, id, large)
}

// handleChatPicture is GET /sessions/{session}/chats/{chat}/picture: a group's or a
// channel's, as a person's.
func (s *Server) handleChatPicture(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	large, ok := pictureSize(w, r)
	if !ok {
		return
	}
	chat, ok := s.chatOf(w, r, session)
	if !ok {
		return
	}
	if positive(chat) {
		apiError(w, http.StatusUnprocessableEntity, "invalid", chat+" is a person: their picture is /people/"+chat+"/picture", nil)
		return
	}
	id, err := s.manager().readChatPhoto(r.Context(), session, chat)
	if err != nil {
		chatRefused(w, chat, err)
		return
	}
	s.servePicture(w, r, session, chat, id, large)
}

// pictureSize reads ?size=, small unless it says large.
func pictureSize(w http.ResponseWriter, r *http.Request) (large, ok bool) {
	switch size := r.URL.Query().Get("size"); size {
	case "", "small":
		return false, true
	case "large":
		return true, true
	default:
		apiError(w, http.StatusBadRequest, "", fmt.Sprintf("size %q is small or large", size), nil)
		return false, false
	}
}

// servePicture answers the bytes of a person's or a chat's picture, by its id, 0 for one
// that has none.
func (s *Server) servePicture(w http.ResponseWriter, r *http.Request, session *Session, of string, id int64, large bool) {
	if id == 0 {
		apiError(w, http.StatusNotFound, "no_picture", "no picture the account may see", nil)
		return
	}
	d := &download{m: s.manager(), session: session, source: mediumSource{Kind: sourceProfile, ID: id, Peer: of, Big: large}}
	d.serve(w, r, 0, MEDIA_MAX, func() {
		w.Header().Set("Content-Type", "image/jpeg")
		w.Header().Set("Picture-Id", strconv.FormatInt(id, 10))
	})
}

// readChatPhoto asks Telegram for the picture a group or a channel has now, 0 for none.
func (m *Manager) readChatPhoto(ctx context.Context, session *Session, chat string) (int64, error) {
	api, err := session.api()
	if err != nil {
		return 0, err
	}
	kind, id, err := mapping.ParseChatAddress(chat)
	if err != nil {
		return 0, err
	}
	var answer tg.MessagesChatsClass
	if err := m.limited(ctx, session, familyChats, func(ctx context.Context) (err error) {
		if kind == mapping.Chat {
			answer, err = api.MessagesGetChats(ctx, []int64{id})
			return err
		}
		channel, err := session.peers.channel(ctx, chat)
		if err != nil {
			return err
		}
		answer, err = api.ChannelsGetChannels(ctx, []tg.InputChannelClass{channel})
		return err
	}); err != nil {
		return 0, err
	}
	for _, class := range answer.GetChats() {
		if address, _, ok := chatPeer(class); ok && address == chat {
			if photo, said := chatPhoto(class); said {
				return photo, nil
			}
		}
	}
	return 0, errUnknownPeer // it shows the account nothing of it
}

// readUser asks Telegram for a person as they now stand.
func (m *Manager) readUser(ctx context.Context, session *Session, address string) (*tg.User, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	input, err := session.peers.person(ctx, address)
	if err != nil {
		return nil, err
	}
	var found []tg.UserClass
	if err := m.limited(ctx, session, familyPeople, func(ctx context.Context) (err error) {
		found, err = api.UsersGetUsers(ctx, []tg.InputUserClass{input})
		return err
	}); err != nil {
		return nil, err
	}
	if err := session.peers.meet(ctx, found, nil); err != nil {
		return nil, err
	}
	for _, class := range found {
		if user, ok := class.(*tg.User); ok {
			return user, nil
		}
	}
	return nil, fmt.Errorf("%s: %w", address, errUnknownPeer)
}

// BOOK_KEPT is how long the address book, once read, answers without another read.
const BOOK_KEPT = 5 * time.Minute

// BOOK_LIMIT is the most entries one lookup answers: a lookup, never a dump of the
// book.
const BOOK_LIMIT = 25

// addressBook is the account's contacts, as last read whole.
type addressBook struct {
	mu     sync.Mutex
	readAt time.Time
	people []bookEntry
}

// bookEntry is one entry of the address book as a lookup answers it.
type bookEntry struct {
	Address  string `json:"address"`
	Name     string `json:"name"`
	Username string `json:"username,omitempty"`
	phone    string
}

// forget has the next lookup read the book again.
func (b *addressBook) forget() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.readAt = time.Time{}
}

// contactsOf is the account's address book.
func (m *Manager) contactsOf(ctx context.Context, session *Session) ([]bookEntry, error) {
	book := &session.book
	book.mu.Lock()
	defer book.mu.Unlock()
	if !book.readAt.IsZero() && m.now().Sub(book.readAt) < BOOK_KEPT {
		return book.people, nil
	}
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	var answer tg.ContactsContactsClass
	if err := m.limited(ctx, session, familyPeople, func(ctx context.Context) (err error) {
		answer, err = api.ContactsGetContacts(ctx, 0)
		return err
	}); err != nil {
		return nil, err
	}
	var people []bookEntry
	if all, ok := answer.(*tg.ContactsContacts); ok {
		if err := session.peers.meet(ctx, all.Users, nil); err != nil {
			return nil, err
		}
		for _, class := range all.Users {
			if user, ok := class.(*tg.User); ok && user.Contact && !handsOutCodes(userAddress(user.ID)) {
				people = append(people, bookEntry{Address: userAddress(user.ID), Name: personName(user), Username: handleOf(user.Username, user.Usernames), phone: user.Phone})
			}
		}
	}
	slices.SortFunc(people, func(a, b bookEntry) int {
		if a.Name != b.Name {
			return strings.Compare(a.Name, b.Name)
		}
		return strings.Compare(a.Address, b.Address)
	})
	book.people, book.readAt = people, m.now()
	return people, nil
}

// handleContacts is GET /sessions/{session}/contacts?q=: the address book's entries
// a query matches. Every word of it is found somewhere in the name, case and
// accents folded, in any order, or the whole of it in their public @handle, which one
// written with its @ matches alone; digits match the person's number, as they do on
// WhatsApp, where the number is the address, or their address. The answer carries
// no number.
func (s *Server) handleContacts(w http.ResponseWriter, r *http.Request) {
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	if query == "" {
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a contact lookup needs a query, q", nil)
		return
	}
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	people, err := s.manager().contactsOf(r.Context(), session)
	if err != nil {
		callRefused(w, err)
		return
	}
	digits, words := digitsOf(query), nameWords(query)
	handle, only := strings.CutPrefix(strings.ToLower(query), "@")
	if only {
		digits, words = "", nil
	}
	found := []bookEntry{}
	for _, one := range people {
		if namesMatch(words, one.Name) || (handle != "" && strings.Contains(strings.ToLower(one.Username), handle)) ||
			(digits != "" && (strings.Contains(one.phone, digits) || strings.Contains(one.Address, digits))) {
			if found = append(found, one); len(found) == BOOK_LIMIT {
				break
			}
		}
	}
	writeJSON(w, map[string]any{"contacts": found})
}

// foldName is the comparable form of a name: accents stripped, lower case,
// whitespace collapsed.
func foldName(name string) string {
	var out strings.Builder
	for _, r := range norm.NFD.String(name) {
		if !unicode.Is(unicode.Mn, r) {
			out.WriteRune(unicode.ToLower(r))
		}
	}
	return strings.Join(strings.Fields(out.String()), " ")
}

// nameWords splits a query into its folded words, punctuation aside.
func nameWords(query string) []string {
	return strings.FieldsFunc(foldName(query), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsNumber(r)
	})
}

// namesMatch is whether every word is found in the name. No word names nobody.
func namesMatch(words []string, name string) bool {
	folded := foldName(name)
	for _, word := range words {
		if !strings.Contains(folded, word) {
			return false
		}
	}
	return len(words) > 0
}

// memberAnswer is one member of a chat. Bot is nil when Telegram did not say who the
// member is.
type memberAnswer struct {
	Address   string `json:"address"`
	Name      string `json:"name,omitempty"`
	Bot       *bool  `json:"bot,omitempty"`
	Role      string `json:"role"`
	JoinedAt  string `json:"joined_at,omitempty"`
	InvitedBy string `json:"invited_by,omitempty"`
}

// membersPage is GET …/chats/{chat}/members. Complete is false when Telegram
// answers less than everybody, said on the last page; Hidden when it hides them
// from this account.
type membersPage struct {
	Members    []memberAnswer `json:"members"`
	NextCursor *string        `json:"next_cursor"`
	Complete   bool           `json:"complete"`
	Hidden     bool           `json:"hidden"`
}

// The roles a member has.
const (
	roleCreator = "creator"
	roleAdmin   = "admin"
	roleMember  = "member"
)

// handleMembers is GET /sessions/{session}/chats/{chat}/members: who is in a group,
// or in a channel the account runs, read afresh.
func (s *Server) handleMembers(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	after, limit, ok := pageOf(w, r)
	if !ok {
		return
	}
	offset := 0
	if after != "" {
		n, err := strconv.Atoi(after)
		if err != nil || n < 0 {
			apiError(w, http.StatusBadRequest, "", "a cursor is the next_cursor a page answered", nil)
			return
		}
		offset = n
	}
	chat, ok := s.chatOf(w, r, session)
	if !ok {
		return
	}
	if positive(chat) {
		apiError(w, http.StatusUnprocessableEntity, "invalid", chat+" is a person: only a group or a channel has members", nil)
		return
	}
	page, err := s.manager().membersOf(r.Context(), session, chat, offset, limit)
	if err != nil {
		chatRefused(w, chat, err)
		return
	}
	writeJSON(w, page)
}

// membersOf reads a page of a chat's members.
func (m *Manager) membersOf(ctx context.Context, session *Session, chat string, offset, limit int) (*membersPage, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	kind, id, err := mapping.ParseChatAddress(chat)
	if err != nil {
		return nil, err
	}
	page := &membersPage{Members: []memberAnswer{}, Complete: true}
	r := m.newRun(session, nil, nil)
	add := func(who int64, role string, joined int, by int64) {
		one := memberAnswer{Address: userAddress(who), Name: r.memberName(ctx, who), Bot: r.memberBot(ctx, who), Role: role}
		if joined != 0 {
			one.JoinedAt = stamp(unix(joined))
		}
		if by != 0 {
			one.InvitedBy = userAddress(by)
		}
		page.Members = append(page.Members, one)
	}
	if kind == mapping.Chat {
		var full *tg.MessagesChatFull
		if err := m.limited(ctx, session, familyMembers, func(ctx context.Context) (err error) {
			full, err = api.MessagesGetFullChat(ctx, id)
			return err
		}); err != nil {
			return nil, err
		}
		if err := session.peers.meet(ctx, full.Users, full.Chats); err != nil {
			return nil, err
		}
		r.name(full.Users, full.Chats)
		said, _ := full.FullChat.(*tg.ChatFull)
		if said == nil {
			return nil, fmt.Errorf("Telegram answers a group with %s", full.FullChat.TypeName())
		}
		roster, ok := said.Participants.(*tg.ChatParticipants)
		if !ok {
			page.Complete, page.Hidden = false, true
			return page, nil
		}
		for i, class := range roster.Participants {
			if i < offset || i >= offset+limit {
				continue
			}
			switch one := class.(type) {
			case *tg.ChatParticipantCreator:
				add(one.UserID, roleCreator, 0, 0)
			case *tg.ChatParticipantAdmin:
				add(one.UserID, roleAdmin, one.Date, one.InviterID)
			case *tg.ChatParticipant:
				add(one.UserID, roleMember, one.Date, one.InviterID)
			}
		}
		if offset+limit < len(roster.Participants) {
			page.NextCursor = cursorOf(strconv.Itoa(offset + limit))
		}
		return page, nil
	}

	channel, err := session.peers.channel(ctx, chat)
	if err != nil {
		return nil, err
	}
	var answer tg.ChannelsChannelParticipantsClass
	err = m.limited(ctx, session, familyMembers, func(ctx context.Context) (err error) {
		answer, err = api.ChannelsGetParticipants(ctx, &tg.ChannelsGetParticipantsRequest{
			Channel: channel, Filter: &tg.ChannelParticipantsRecent{}, Offset: offset, Limit: limit,
		})
		return err
	})
	if tgerr.Is(err, "CHAT_ADMIN_REQUIRED") {
		page.Complete, page.Hidden = false, true
		return page, nil
	}
	if err != nil {
		return nil, err
	}
	seats, ok := answer.(*tg.ChannelsChannelParticipants)
	if !ok {
		return nil, fmt.Errorf("Telegram answers members with %s", answer.TypeName())
	}
	if err := session.peers.meet(ctx, seats.Users, seats.Chats); err != nil {
		return nil, err
	}
	r.name(seats.Users, seats.Chats)
	for _, class := range seats.Participants {
		switch one := class.(type) {
		case *tg.ChannelParticipantCreator:
			add(one.UserID, roleCreator, 0, 0)
		case *tg.ChannelParticipantAdmin:
			add(one.UserID, roleAdmin, one.Date, one.InviterID)
		case *tg.ChannelParticipantSelf:
			add(one.UserID, roleMember, one.Date, one.InviterID)
		case *tg.ChannelParticipant:
			add(one.UserID, roleMember, one.Date, 0)
		}
	}
	read := offset + len(seats.Participants)
	if len(seats.Participants) > 0 && read < seats.Count {
		page.NextCursor = cursorOf(strconv.Itoa(read))
		return page, nil
	}
	// the last page: Telegram lists at most so many of a large chat's, and may hide
	// all but its admins
	size, _ := m.groupSize(ctx, session, chat)
	page.Complete = read >= max(seats.Count, size)
	return page, nil
}

// chatRefused answers a call on a chat Telegram did not make: the account is not in
// it, or no admin of it, or what any call is refused by.
func chatRefused(w http.ResponseWriter, chat string, err error) {
	refuseIn(w, chat, err, nil)
}

// refuseIn is chatRefused with more in its answer.
func refuseIn(w http.ResponseWriter, chat string, err error, extra map[string]any) {
	switch {
	case errors.Is(err, errUnknownPeer),
		tgerr.Is(err, "CHANNEL_PRIVATE", "CHANNEL_INVALID", "CHAT_ID_INVALID", "PEER_ID_INVALID", "USER_NOT_PARTICIPANT", "CHANNEL_PUBLIC_GROUP_NA"):
		apiError(w, http.StatusNotFound, "unknown_chat", "the account is in no chat "+chat+": "+err.Error(), extra)
	case tgerr.Is(err, "CHAT_ADMIN_REQUIRED", "CHAT_WRITE_FORBIDDEN", "CHAT_FORBIDDEN", "RIGHT_FORBIDDEN", "USER_ADMIN_INVALID", "CHAT_SEND_PLAIN_FORBIDDEN"),
		tgerr.IsCode(err, http.StatusForbidden) && !tgerr.Is(err, "USER_PRIVACY_RESTRICTED"):
		apiError(w, http.StatusForbidden, "", err.Error()+": the account may not do this there", extra)
	default:
		refuse(w, err, extra)
	}
}
