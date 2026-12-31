package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// The chats of a session's account (API.md: Chats, Rooms), under
// /sessions/{session}/chats. Telegram keeps the account's chat list, so the list is
// chats.list "all": every chat of it as last read (chatlist.go), and every other
// the bridge has seen since. A read keeps nothing.
//
// A write answers when Telegram has. What the consumer sees of the change is the
// chat's own room line, which comes with the write's answer (heard).

// chatListing is one chat of the list. A chat on ignore has no last activity: the
// bridge keeps none for it. Picture is a group's or a channel's, and Announce a group's
// (chatState).
type chatListing struct {
	Address      string  `json:"address"`
	Kind         string  `json:"kind"`
	Name         string  `json:"name,omitempty"`
	Username     string  `json:"username,omitempty"`
	Picture      *string `json:"picture_id,omitempty"`
	Members      int     `json:"members,omitempty"`
	Admin        bool    `json:"admin"`
	Announce     *bool   `json:"announce,omitempty"`
	Muted        bool    `json:"muted"`
	Archived     bool    `json:"archived"`
	LastActivity string  `json:"last_activity,omitempty"`
}

// chatStates is what is known of every chat of a session.
func (s *Store) chatStates(ctx context.Context, session string) (map[string]*chatState, error) {
	rows, err := s.DB.QueryContext(ctx, `select chat, state from bridge_chat_state where session = $1`, session)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make(map[string]*chatState)
	for rows.Next() {
		var chat, raw string
		if err := rows.Scan(&chat, &raw); err != nil {
			return nil, err
		}
		state := &chatState{}
		if err := json.Unmarshal([]byte(raw), state); err != nil {
			return nil, fmt.Errorf("what is known of %s: %w", chat, err)
		}
		if _, _, err := mapping.ParseChatAddress(chat); err == nil { // else a key of the bridge's own
			states[chat] = state
		}
	}
	return states, rows.Err()
}

// everyChat is the address of every chat the account has, but for those where Telegram
// hands out codes (codes.go), in the order the list answers them, by address, which no
// traffic moves: a chat active between two pages' reads is neither skipped nor answered
// twice.
func (m *Manager) everyChat(ctx context.Context, session *Session) ([]string, error) {
	if err := m.listOnce(ctx, session); err != nil {
		return nil, err
	}
	states, err := m.store.chatStates(ctx, session.key().String())
	if err != nil {
		return nil, err
	}
	var chats []string
	for chat, state := range states {
		if state.Listed && !state.Left {
			chats = append(chats, chat)
		}
	}
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if !records.gone {
		if err := m.loadChats(ctx, session); err != nil {
			return nil, err
		}
	}
	for chat := range records.chats {
		if state := states[chat]; state == nil || (!state.Listed && !state.Left) {
			chats = append(chats, chat)
		}
	}
	chats = slices.DeleteFunc(chats, handsOutCodes)
	slices.Sort(chats)
	return chats, nil
}

// listOnce reads the chat list if it never was, waiting for a read that runs: but not
// for as long as Telegram may hold that one, which is refused as a call of its own is.
func (m *Manager) listOnce(ctx context.Context, session *Session) error {
	read := func() (bool, error) {
		state, err := m.newRun(session, nil, nil).chatState(ctx, chatListKey)
		return state.ReadAt != 0, err
	}
	if done, err := read(); done || err != nil {
		return err
	}
	for !session.listing.TryLock() {
		if _, err := session.api(); err != nil {
			return err
		}
		if wait := m.limits.flooded(session.Address, familyChats); wait > LIMIT_ABSORB {
			return &rateLimited{family: familyChats, wait: wait}
		}
		if err := sleep(ctx, LIST_LOOK); err != nil {
			return err
		}
	}
	defer session.listing.Unlock()
	if done, err := read(); done || err != nil {
		return err
	}
	return m.readChatListNow(ctx, session, m.limited)
}

// LIST_LOOK is how often a consumer's call looks whether the read of the list that runs
// is done.
const LIST_LOOK = 100 * time.Millisecond

// handleChatList is GET /sessions/{session}/chats, a page at a time.
func (s *Server) handleChatList(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	after, limit, ok := pageOf(w, r)
	if !ok {
		return
	}
	if !s.keysOpen(w, session) {
		return
	}
	manager := s.manager()
	chats, err := manager.everyChat(r.Context(), session)
	if err != nil {
		callRefused(w, err)
		return
	}
	start, _ := slices.BinarySearch(chats, after)
	if start < len(chats) && chats[start] == after {
		start++
	}
	end := min(start+limit, len(chats))
	page, reading := make([]chatListing, 0, end-start), manager.newRun(session, nil, nil)
	for _, chat := range chats[start:end] {
		one, err := reading.listing(r.Context(), chat)
		if err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		}
		page = append(page, one)
	}
	var next *string
	if end < len(chats) {
		next = cursorOf(chats[end-1])
	}
	writeJSON(w, map[string]any{"chats": page, "next_cursor": next})
}

// listing is one chat as the list names it.
func (r *run) listing(ctx context.Context, chat string) (chatListing, error) {
	kind, name, _, err := r.chatFacts(ctx, chat)
	if err != nil {
		return chatListing{}, err
	}
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return chatListing{}, err
	}
	known, err := r.m.knownChat(ctx, r.session, chat)
	if err != nil {
		return chatListing{}, err
	}
	one := chatListing{Address: chat, Kind: kind.String(), Name: name, Archived: state.Archived}
	if chat == r.session.Address {
		one.Name = r.session.ownName()
	}
	if one.Name == "" {
		one.Name = known.name
	}
	if kind != chatDirect {
		if one.Username, err = r.handleOf(ctx, chat); err != nil {
			return one, err
		}
		one.Members, one.Admin, one.Announce, one.Picture = max(state.Members, 0), state.Admin, state.Announce, state.Picture
		if one.Members == 0 {
			one.Members = known.members
		}
	}
	if one.Muted, err = r.muted(ctx, kind, state); err != nil {
		return one, err
	}
	last := known.lastActivity
	if at := fromMillis(state.LastAt); at.After(last) {
		last = at
	}
	if !last.IsZero() {
		one.LastActivity = stamp(last)
	}
	return one, nil
}

// chatAnswer is one chat's facts.
type chatAnswer struct {
	Address   string  `json:"address"`
	Kind      string  `json:"kind"`
	Name      string  `json:"name,omitempty"`
	Members   int     `json:"members,omitempty"`
	Admin     *bool   `json:"admin,omitempty"`
	Announce  *bool   `json:"announce,omitempty"`
	Broadcast bool    `json:"broadcast,omitempty"`
	Community string  `json:"community,omitempty"`
	Username  string  `json:"username,omitempty"`
	Picture   *string `json:"picture_id,omitempty"`
}

// factsAnswer is a chat's facts as the bridge holds them, a group's or a channel's
// size read when nothing said it yet and the session has a link.
func (m *Manager) factsAnswer(ctx context.Context, session *Session, chat string) (chatAnswer, error) {
	r := m.newRun(session, nil, nil)
	one, err := r.listing(ctx, chat)
	if err != nil {
		return chatAnswer{}, err
	}
	state, err := r.chatState(ctx, chat)
	if err != nil {
		return chatAnswer{}, err
	}
	answer := chatAnswer{Address: chat, Kind: one.Kind, Name: one.Name, Broadcast: one.Kind == chatChannel.String(), Username: one.Username, Picture: one.Picture}
	if answer.Community, err = r.communityName(ctx, state.Community); err != nil {
		return chatAnswer{}, err
	}
	if one.Kind != chatDirect.String() {
		answer.Members, answer.Admin, answer.Announce = one.Members, &one.Admin, one.Announce
		if answer.Members == 0 {
			answer.Members, _ = m.groupSize(ctx, session, chat)
		}
	}
	return answer, nil
}

// handleChat is GET /sessions/{session}/chats/{chat}.
func (s *Server) handleChat(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r)
	if !ok || !s.keysOpen(w, session) {
		return
	}
	chat, ok := s.chatOf(w, r, session)
	if !ok {
		return
	}
	answer, err := s.manager().factsAnswer(r.Context(), session, chat)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, answer)
}

// roomRequest is the body of a write: the fields each takes, the rest ignored.
type roomRequest struct {
	Kind    string   `json:"kind"`
	Name    string   `json:"name"`
	Members []string `json:"members"`
	Link    string   `json:"link"`
	Handle  string   `json:"handle"`
}

// seatRefusal is a seat Telegram would not fill, or empty: the person as the
// consumer wrote them, and why.
type seatRefusal struct {
	Address string `json:"address"`
	Message string `json:"message"`
}

func readRoomRequest(w http.ResponseWriter, r *http.Request) (roomRequest, bool) {
	var req roomRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		badBody(w, fmt.Errorf("the body is no JSON: %w", err), nil)
		return req, false
	}
	req.Name = strings.TrimSpace(req.Name)
	return req, true
}

// seat is a person a write names: as the consumer wrote them, by their address, and as a
// call names them.
type seat struct {
	written, address string
	input            tg.InputUserClass
}

func (s seat) refused(why string) seatRefusal { return seatRefusal{Address: s.written, Message: why} }

// seatsOf reads the people a write names, and whom of them the account cannot address,
// which costs them their seat and nobody else's. It writes the refusal of a write that
// names nobody, or something that is no person.
func (s *Server) seatsOf(w http.ResponseWriter, r *http.Request, session *Session, members []string) (seats []seat, unmet []seatRefusal, ok bool) {
	for _, raw := range members {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		address, err := s.manager().personOf(r.Context(), session, strings.TrimSpace(raw))
		if err == nil {
			var input tg.InputUserClass
			if input, err = session.peers.person(r.Context(), address); err == nil {
				seats = append(seats, seat{written: raw, address: address, input: input})
				continue
			}
		}
		switch {
		case errors.Is(err, errUnknownPeer), errors.Is(err, errNobody):
			unmet = append(unmet, seatRefusal{Address: raw, Message: err.Error()})
			continue
		case errors.Is(err, errNoChat):
			apiError(w, http.StatusUnprocessableEntity, "invalid", fmt.Sprintf("%q is no person: an id, @handle or +<E.164>", raw), nil)
		default:
			callRefused(w, err)
		}
		return nil, nil, false
	}
	if len(seats)+len(unmet) == 0 {
		apiError(w, http.StatusUnprocessableEntity, "invalid", "no members named", nil)
		return nil, nil, false
	}
	return seats, unmet, true
}

// notDone refuses a write on a chat's members Telegram did not carry out for some of
// them, each named under how with why: 422, whoever else it was for being done.
func notDone(w http.ResponseWriter, how, what string, refused []seatRefusal, of int) {
	apiError(w, http.StatusUnprocessableEntity, "refused", fmt.Sprintf("%d of %d not %s", len(refused), of, what), map[string]any{how: refused})
}

// cutShort answers a write on a chat's members that stopped halfway for a reason that is
// none of theirs, and names under how those it did not get to, the one it stopped at
// first.
func cutShort(w http.ResponseWriter, chat string, err error, how string, refused []seatRefusal, left []seat) {
	for _, one := range left {
		refused = append(refused, one.refused(err.Error()))
	}
	refuseIn(w, chat, err, map[string]any{how: refused})
}

func inputs(seats []seat) []tg.InputUserClass {
	named := make([]tg.InputUserClass, len(seats))
	for i, one := range seats {
		named[i] = one.input
	}
	return named
}

// whyMissing is why Telegram would not seat somebody.
func whyMissing(one tg.MissingInvitee) string {
	why := "their settings keep the account from adding them: they join by an invite link"
	if one.PremiumWouldAllowInvite {
		why += ", or are added by a premium account"
	}
	return why
}

// asked makes a call that changes a chat, under the account's limits, meets whoever
// its answer names, and has the session hear of the change (heard).
func (m *Manager) asked(ctx context.Context, session *Session, chat string, call func(context.Context, *tg.Client) (tg.UpdatesClass, error)) (tg.UpdatesClass, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	var answer tg.UpdatesClass
	if err := m.changing(ctx, session, familyChats, chat, func(ctx context.Context) (err error) {
		answer, err = call(ctx, api)
		return err
	}); err != nil {
		return nil, err
	}
	if err := m.meetAnswer(ctx, session, answer); err != nil { // it is done all the same
		m.log.Error("whom a change's answer names is not kept", "session", session.key(), "error", err)
	}
	m.heard(session, chat, answer)
	return answer, nil
}

// named are the people and the chats a call's answer names, and its updates.
func named(answer tg.UpdatesClass) (updates []tg.UpdateClass, users []tg.UserClass, chats []tg.ChatClass) {
	switch answer := answer.(type) {
	case *tg.Updates:
		return answer.Updates, answer.Users, answer.Chats
	case *tg.UpdatesCombined:
		return answer.Updates, answer.Users, answer.Chats
	case *tg.UpdateShort:
		return []tg.UpdateClass{answer.Update}, nil, nil
	}
	return nil, nil, nil
}

func (m *Manager) meetAnswer(ctx context.Context, session *Session, answer tg.UpdatesClass) error {
	_, users, chats := named(answer)
	return session.peers.meet(ctx, users, chats)
}

// chatIn is the chat a call's answer is of: the group made, the channel joined.
func chatIn(answer tg.UpdatesClass) (address string, class tg.ChatClass) {
	_, _, chats := named(answer)
	for _, class := range chats {
		if address, _, ok := chatPeer(class); ok {
			return address, class
		}
	}
	return "", nil
}

// answerChat answers a chat a write made or joined, as the write's own answer names
// it: what it changes in what the bridge knows comes with the updates.
func answerChat(chat string, class tg.ChatClass) chatAnswer {
	answer := chatAnswer{Address: chat, Kind: chatGroup.String(), Announce: adminsOnly(class), Picture: pictureID(class)}
	admin := false
	switch made := class.(type) {
	case *tg.Chat:
		_, admin = made.GetAdminRights()
		admin = admin || made.Creator
		answer.Name, answer.Members = made.Title, made.ParticipantsCount
	case *tg.Channel:
		_, admin = made.GetAdminRights()
		admin = admin || made.Creator
		answer.Name, answer.Members, answer.Broadcast = made.Title, made.ParticipantsCount, made.Broadcast
		answer.Username = handleOf(made.Username, made.Usernames)
		if made.Broadcast {
			answer.Kind = chatChannel.String()
		}
	}
	answer.Admin = &admin
	return answer
}

// handleChatCreate is POST /sessions/{session}/chats {kind, name, members}: a group made
// under the name, with these people in it and the account; or a channel, with nobody in
// it but the account, whose creator it is.
func (s *Server) handleChatCreate(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	req, ok := readRoomRequest(w, r)
	if !ok {
		return
	}
	channel := req.Kind == chatChannel.String()
	switch {
	case !channel && req.Kind != "" && req.Kind != chatGroup.String():
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a chat is made a group or a channel (kind)", nil)
		return
	case req.Name == "":
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a group or a channel needs a name", nil)
		return
	case channel && len(req.Members) > 0:
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a channel is made with nobody in it: members are for a group", nil)
		return
	}
	var (
		answer  tg.UpdatesClass
		refused = []seatRefusal{}
		err     error
	)
	if channel {
		answer, err = s.manager().asked(r.Context(), session, "", func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
			return api.ChannelsCreateChannel(ctx, &tg.ChannelsCreateChannelRequest{Broadcast: true, Title: req.Name})
		})
	} else if answer, refused, ok, err = s.makeGroup(w, r, session, req); !ok {
		return
	}
	if err != nil {
		callRefused(w, err)
		return
	}
	chat, class := chatIn(answer)
	if chat == "" {
		callRefused(w, &unconfirmed{cause: errors.New("it made the chat and did not name it")})
		return
	}
	s.manager().followNow(r.Context(), session, answer, class)
	writeJSON(w, struct {
		chatAnswer
		NotAdded []seatRefusal `json:"not_added"`
	}{answerChat(chat, class), refused})
}

// makeGroup makes a group with the people a request names, and answers whom of them it
// has not. It exists whoever Telegram would not seat; but none is made for people the
// account can address none of, since Telegram makes no group of one: that refusal it
// writes itself, as seatsOf does its own.
func (s *Server) makeGroup(w http.ResponseWriter, r *http.Request, session *Session, req roomRequest) (answer tg.UpdatesClass, refused []seatRefusal, ok bool, err error) {
	seats, refused, ok := s.seatsOf(w, r, session, req.Members)
	if !ok {
		return nil, nil, false, nil
	}
	if len(seats) == 0 {
		notDone(w, "not_added", "added, and no group is made", refused, len(refused))
		return nil, nil, false, nil
	}
	var made *tg.MessagesInvitedUsers
	answer, err = s.manager().asked(r.Context(), session, "", func(ctx context.Context, api *tg.Client) (_ tg.UpdatesClass, err error) {
		if made, err = api.MessagesCreateChat(ctx, &tg.MessagesCreateChatRequest{Users: inputs(seats), Title: req.Name}); err != nil {
			return nil, err
		}
		return made.Updates, nil
	})
	if err != nil {
		return nil, nil, true, err
	}
	return answer, append(append([]seatRefusal{}, refused...), missing(made, seats)...), true, nil
}

// missing are those of the seats Telegram says it did not fill, which it names by their
// ids.
func missing(invited *tg.MessagesInvitedUsers, seats []seat) []seatRefusal {
	refused := make([]seatRefusal, len(invited.MissingInvitees))
	for i, one := range invited.MissingInvitees {
		who := seat{written: userAddress(one.UserID)}
		if at := slices.IndexFunc(seats, func(asked seat) bool { return asked.address == who.written }); at >= 0 {
			who = seats[at]
		}
		refused[i] = who.refused(whyMissing(one))
	}
	return refused
}

// inviteHash is the hash of an invite link, "" when the link is no invite; and the
// handle of a public chat's link, "" when it names none.
func inviteHash(link string) (hash, handle string) {
	link = strings.TrimSpace(link)
	if !strings.Contains(link, "://") {
		link = "https://" + link
	}
	at, err := url.Parse(link)
	if err != nil {
		return "", ""
	}
	if at.Scheme == "tg" { // tg://join?invite=<hash>, tg://resolve?domain=<handle>
		return at.Query().Get("invite"), at.Query().Get("domain")
	}
	if host := strings.TrimPrefix(strings.ToLower(at.Host), "www."); host != "t.me" && host != "telegram.me" && host != "telegram.dog" {
		return "", ""
	}
	first, rest, _ := strings.Cut(strings.Trim(at.Path, "/"), "/")
	switch {
	case first == "joinchat":
		hash, _, _ = strings.Cut(rest, "/")
		return hash, ""
	case strings.HasPrefix(first, "+"):
		return first[1:], ""
	}
	return "", first
}

// handleChatJoin is POST /sessions/{session}/chats/join {link} or {handle}: the
// account comes into a chat by its invite link, or into a public one by its handle.
// A chat whose admins let people in one by one answers 202, asked: nobody is in yet,
// and the chat's own line says when they are.
func (s *Server) handleChatJoin(w http.ResponseWriter, r *http.Request) {
	session, ok := s.readSession(w, r)
	if !ok {
		return
	}
	req, ok := readRoomRequest(w, r)
	if !ok {
		return
	}
	hash, handle := "", strings.TrimPrefix(strings.TrimSpace(req.Handle), "@")
	if req.Link != "" {
		hash, handle = inviteHash(req.Link)
	}
	if hash == "" && handle == "" {
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a chat is joined by its invite link (link) or its handle (handle)", nil)
		return
	}
	manager := s.manager()
	joined := func(result tg.MessagesChatInviteJoinResultClass, err error) (tg.UpdatesClass, error) {
		if err != nil {
			return nil, err
		}
		if ok, in := result.(*tg.MessagesChatInviteJoinResultOk); in {
			return ok.Updates, nil
		}
		return nil, fmt.Errorf("Telegram asks for more than a join, which only its own app gives: %w", &tgerr.Error{
			Code: http.StatusBadRequest, Type: "JOIN_NEEDS_APP", Message: "JOIN_NEEDS_APP",
		})
	}
	var (
		answer tg.UpdatesClass
		err    error
	)
	if hash != "" {
		answer, err = manager.asked(r.Context(), session, "", func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
			return joined(api.MessagesImportChatInvite(ctx, hash))
		})
	} else {
		var chat string
		if chat, err = manager.resolve(r.Context(), session, "@"+handle); err == nil {
			if kind, _, _ := mapping.ParseChatAddress(chat); kind != mapping.Channel {
				apiError(w, http.StatusUnprocessableEntity, "invalid", "@"+handle+" is a person: there is nothing to join", nil)
				return
			}
			var channel tg.InputChannelClass
			if channel, err = session.peers.channel(r.Context(), chat); err == nil {
				answer, err = manager.asked(r.Context(), session, "", func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
					return joined(api.ChannelsJoinChannel(ctx, &tg.ChannelsJoinChannelRequest{Channel: channel}))
				})
			}
		}
	}
	chat, class := chatIn(answer)
	switch {
	case tgerr.Is(err, "INVITE_REQUEST_SENT"):
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"asked": true})
		return
	case tgerr.Is(err, "USER_ALREADY_PARTICIPANT") && hash != "":
		if chat, class, err = manager.invitedTo(r.Context(), session, hash); err != nil {
			callRefused(w, err)
			return
		}
	case errors.Is(err, errNobody), tgerr.Is(err, "INVITE_HASH_INVALID", "INVITE_HASH_EXPIRED", "INVITE_HASH_EMPTY"):
		apiError(w, http.StatusNotFound, "unknown_chat", err.Error(), nil)
		return
	case err != nil:
		callRefused(w, err)
		return
	}
	if chat == "" {
		callRefused(w, &unconfirmed{cause: errors.New("it let the account in and did not name the chat")})
		return
	}
	manager.followNow(r.Context(), session, answer, class)
	writeJSON(w, answerChat(chat, class))
}

// invitedTo is the chat an invite link leads to, for an account in it already.
func (m *Manager) invitedTo(ctx context.Context, session *Session, hash string) (string, tg.ChatClass, error) {
	api, err := session.api()
	if err != nil {
		return "", nil, err
	}
	var invite tg.ChatInviteClass
	if err := m.limited(ctx, session, familyChats, func(ctx context.Context) (err error) {
		invite, err = api.MessagesCheckChatInvite(ctx, hash)
		return err
	}); err != nil {
		return "", nil, err
	}
	already, ok := invite.(*tg.ChatInviteAlready)
	if !ok {
		return "", nil, fmt.Errorf("Telegram answers the invite with %s", invite.TypeName())
	}
	if err := session.peers.meet(ctx, nil, []tg.ChatClass{already.Chat}); err != nil {
		return "", nil, err
	}
	address, _, ok := chatPeer(already.Chat)
	if !ok {
		return "", nil, errors.New("Telegram does not name the invite's chat")
	}
	return address, already.Chat, nil
}

// followNow makes the session follow the `-100` chat the account just made or joined, from
// where it stands now: Telegram tells of it only to a client that says where it was. When
// the call's answer tells something of the chat itself, that it was made or who came in,
// the session follows it from there by hearing it (heard), and from now would miss it.
func (m *Manager) followNow(ctx context.Context, session *Session, answer tg.UpdatesClass, class tg.ChatClass) {
	channel, ok := class.(*tg.Channel)
	if !ok {
		return
	}
	updates, _, _ := named(answer)
	for _, update := range updates {
		if id, _, count, told, _ := tg.IsChannelPtsUpdate(update); told && id == channel.ID && count > 0 {
			return
		}
	}
	if err := m.follow(ctx, session, channel.ID); err != nil {
		m.log.Warn("a chat just made or joined is not followed yet", "session", session.key(), "chat", channelAddress(channel.ID), "error", err)
	}
}

func (m *Manager) follow(ctx context.Context, session *Session, channel int64) error {
	if _, known, err := session.sync.GetChannelPts(ctx, 0, channel); known || err != nil {
		return err
	}
	full, err := m.readFullChat(ctx, session, channelAddress(channel))
	if err != nil || full.pts == 0 {
		return err
	}
	return session.sync.follow(ctx, channel, full.pts, nil)
}

// roomOf answers the session and the chat a write on {chat} names: a group or a
// channel, since a person's chat has no name and no members to change.
func (s *Server) roomOf(w http.ResponseWriter, r *http.Request) (session *Session, chat string, kind mapping.PeerKind, id int64, ok bool) {
	if session, ok = s.readSession(w, r); !ok {
		return nil, "", 0, 0, false
	}
	if chat, ok = s.chatOf(w, r, session); !ok {
		return nil, "", 0, 0, false
	}
	kind, id, _ = mapping.ParseChatAddress(chat)
	if kind == mapping.User {
		apiError(w, http.StatusUnprocessableEntity, "invalid", chat+" is a person's chat: only a group or a channel has a name and members", nil)
		return nil, "", 0, 0, false
	}
	return session, chat, kind, id, true
}

// handleChatRename is PATCH /sessions/{session}/chats/{chat} {name}.
func (s *Server) handleChatRename(w http.ResponseWriter, r *http.Request) {
	session, chat, kind, id, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	req, ok := readRoomRequest(w, r)
	if !ok {
		return
	}
	if req.Name == "" {
		apiError(w, http.StatusUnprocessableEntity, "invalid", "a chat needs a name", nil)
		return
	}
	_, err := s.manager().asked(r.Context(), session, chat, func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
		if kind == mapping.Chat {
			return api.MessagesEditChatTitle(ctx, &tg.MessagesEditChatTitleRequest{ChatID: id, Title: req.Name})
		}
		channel, err := session.peers.channel(ctx, chat)
		if err != nil {
			return nil, err
		}
		return api.ChannelsEditTitle(ctx, &tg.ChannelsEditTitleRequest{Channel: channel, Title: req.Name})
	})
	if err != nil && !tgerr.Is(err, "CHAT_NOT_MODIFIED") { // it had that name
		chatRefused(w, chat, err)
		return
	}
	writeJSON(w, map[string]any{})
}

// handleChatLeave is DELETE /sessions/{session}/chats/{chat}: the account leaves.
func (s *Server) handleChatLeave(w http.ResponseWriter, r *http.Request) {
	session, chat, kind, id, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	_, err := s.manager().asked(r.Context(), session, chat, func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
		if kind == mapping.Chat {
			return api.MessagesDeleteChatUser(ctx, &tg.MessagesDeleteChatUserRequest{ChatID: id, UserID: &tg.InputUserSelf{}})
		}
		channel, err := session.peers.channel(ctx, chat)
		if err != nil {
			return nil, err
		}
		return api.ChannelsLeaveChannel(ctx, channel)
	})
	if err != nil {
		chatRefused(w, chat, err)
		return
	}
	writeJSON(w, map[string]any{})
}

// FORWARDED_TO_NEWCOMER is how many of a basic group's last messages somebody added
// to it is shown, what Telegram's own apps offer.
const FORWARDED_TO_NEWCOMER = 100

// handleChatAdd is POST /sessions/{session}/chats/{chat}/members {members}. A seat
// Telegram would not fill fails the call, 422 naming each in not_added: the consumer
// asked for all of them, and the ones that made it are in the chat.
func (s *Server) handleChatAdd(w http.ResponseWriter, r *http.Request) {
	session, chat, kind, id, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	req, ok := readRoomRequest(w, r)
	if !ok {
		return
	}
	seats, refused, ok := s.seatsOf(w, r, session, req.Members)
	if !ok {
		return
	}
	invite := func(call func(context.Context, *tg.Client) (*tg.MessagesInvitedUsers, error)) error {
		_, err := s.manager().asked(r.Context(), session, chat, func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
			invited, err := call(ctx, api)
			if err != nil {
				return nil, err
			}
			refused = append(refused, missing(invited, seats)...)
			return invited.Updates, nil
		})
		return err
	}
	if kind == mapping.Channel && len(seats) > 0 {
		channel, err := session.peers.channel(r.Context(), chat)
		if err == nil {
			err = invite(func(ctx context.Context, api *tg.Client) (*tg.MessagesInvitedUsers, error) {
				return api.ChannelsInviteToChannel(ctx, &tg.ChannelsInviteToChannelRequest{Channel: channel, Users: inputs(seats)})
			})
		}
		if err != nil && seatError(err) == "" {
			chatRefused(w, chat, err)
			return
		} else if err != nil {
			for _, one := range seats {
				refused = append(refused, one.refused(seatError(err)))
			}
		}
	} else {
		for i, one := range seats { // a basic group takes them one at a time
			err := invite(func(ctx context.Context, api *tg.Client) (*tg.MessagesInvitedUsers, error) {
				return api.MessagesAddChatUser(ctx, &tg.MessagesAddChatUserRequest{ChatID: id, UserID: one.input, FwdLimit: FORWARDED_TO_NEWCOMER})
			})
			if err != nil && seatError(err) == "" {
				cutShort(w, chat, err, "not_added", refused, seats[i:])
				return
			} else if err != nil {
				refused = append(refused, one.refused(seatError(err)))
			}
		}
	}
	if len(refused) > 0 {
		notDone(w, "not_added", "added", refused, len(req.Members))
		return
	}
	writeJSON(w, map[string]any{})
}

// seatError is why Telegram refused a person's seat, "" when it refused the call for
// another reason.
func seatError(err error) string {
	refused, ok := tgerr.As(err)
	if !ok {
		return ""
	}
	switch refused.Type {
	case "USER_ALREADY_PARTICIPANT":
		return "already in the chat"
	case "USER_PRIVACY_RESTRICTED":
		return whyMissing(tg.MissingInvitee{})
	case "USER_NOT_MUTUAL_CONTACT":
		return "they left the chat, and only a mutual contact brings them back"
	case "USER_CHANNELS_TOO_MUCH", "USERS_TOO_MUCH":
		return "too many: " + refused.Type
	case "USER_KICKED", "USER_BANNED_IN_CHANNEL", "USER_BLOCKED", "USER_BOT", "BOT_GROUPS_BLOCKED", "INPUT_USER_DEACTIVATED", "USER_ID_INVALID":
		return refused.Type
	}
	return ""
}

// notIn are the wanted people who are not in the chat.
func (m *Manager) notIn(ctx context.Context, session *Session, chat string, kind mapping.PeerKind, seats []seat) ([]seatRefusal, error) {
	var missing []seatRefusal
	if kind == mapping.Chat {
		seated := make(map[string]bool)
		page, err := m.membersOf(ctx, session, chat, 0, 1<<20)
		if err != nil {
			return nil, err
		}
		for _, one := range page.Members {
			seated[one.Address] = true
		}
		for _, one := range seats {
			if !seated[one.address] {
				missing = append(missing, one.refused("not in the chat"))
			}
		}
		return missing, nil
	}
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	channel, err := session.peers.channel(ctx, chat)
	if err != nil {
		return nil, err
	}
	for _, one := range seats {
		peer, err := session.peers.input(ctx, one.address)
		if err != nil {
			return nil, err
		}
		var found *tg.ChannelsChannelParticipant
		err = m.limited(ctx, session, familyMembers, func(ctx context.Context) (err error) {
			found, err = api.ChannelsGetParticipant(ctx, &tg.ChannelsGetParticipantRequest{Channel: channel, Participant: peer})
			return err
		})
		if err != nil && !tgerr.Is(err, "USER_NOT_PARTICIPANT") {
			return nil, err
		}
		if err == nil {
			switch is := found.Participant.(type) {
			case *tg.ChannelParticipantLeft:
			case *tg.ChannelParticipantBanned:
				if !is.Left {
					continue
				}
			default:
				continue
			}
		}
		missing = append(missing, one.refused("not in the chat"))
	}
	return missing, nil
}

// REMOVED_FOR is how long the ban lasts that takes somebody out of a large group,
// which Telegram does no other way. It is lifted at once, and ends by itself should
// the lift never come: Telegram takes one under half a minute for a ban without an
// end.
const REMOVED_FOR = time.Minute

// handleChatRemove is DELETE /sessions/{session}/chats/{chat}/members {members}.
// Somebody who is not in the chat fails the call, 422 naming each in not_removed,
// before anything is sent.
func (s *Server) handleChatRemove(w http.ResponseWriter, r *http.Request) {
	session, chat, kind, id, ok := s.roomOf(w, r)
	if !ok {
		return
	}
	req, ok := readRoomRequest(w, r)
	if !ok {
		return
	}
	seats, unmet, ok := s.seatsOf(w, r, session, req.Members)
	if !ok {
		return
	}
	manager := s.manager()
	absent, err := manager.notIn(r.Context(), session, chat, kind, seats)
	if err != nil {
		chatRefused(w, chat, err)
		return
	}
	if absent = append(unmet, absent...); len(absent) > 0 {
		apiError(w, http.StatusUnprocessableEntity, "invalid", fmt.Sprintf("%d of %d not in the chat", len(absent), len(req.Members)),
			map[string]any{"not_removed": absent})
		return
	}
	var refused []seatRefusal
	for i, one := range seats {
		if kind == mapping.Chat {
			_, err = manager.asked(r.Context(), session, chat, func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
				return api.MessagesDeleteChatUser(ctx, &tg.MessagesDeleteChatUserRequest{ChatID: id, UserID: one.input})
			})
		} else {
			err = manager.takeOut(r.Context(), session, chat, one)
		}
		if err != nil && seatError(err) == "" {
			cutShort(w, chat, err, "not_removed", refused, seats[i:])
			return
		} else if err != nil {
			refused = append(refused, one.refused(seatError(err)))
		}
	}
	if len(refused) > 0 {
		notDone(w, "not_removed", "removed", refused, len(req.Members))
		return
	}
	writeJSON(w, map[string]any{})
}

// takeOut takes somebody out of a `-100` chat: banned, and the ban lifted, so they
// may come back. They are out once banned, whatever becomes of the lift.
func (m *Manager) takeOut(ctx context.Context, session *Session, chat string, one seat) error {
	channel, err := session.peers.channel(ctx, chat)
	if err != nil {
		return err
	}
	peer, err := session.peers.input(ctx, one.address)
	if err != nil {
		return err
	}
	ban := func(rights tg.ChatBannedRights) error {
		_, err := m.asked(ctx, session, chat, func(ctx context.Context, api *tg.Client) (tg.UpdatesClass, error) {
			return api.ChannelsEditBanned(ctx, &tg.ChannelsEditBannedRequest{Channel: channel, Participant: peer, BannedRights: rights})
		})
		return err
	}
	if err := ban(tg.ChatBannedRights{ViewMessages: true, UntilDate: int(m.now().Add(REMOVED_FOR).Unix())}); err != nil {
		return err
	}
	if err := ban(tg.ChatBannedRights{}); err != nil {
		m.log.Warn("somebody taken out of a chat cannot come back at once", "session", session.key(), "chat", chat, "for", REMOVED_FOR, "error", err)
	}
	return nil
}
