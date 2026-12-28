package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// A consumer names a person or a chat by the address its items carry; it may also
// write a person's @handle or phone number, which Telegram is asked about once and
// answers with who goes by it. That is also how a session first meets somebody no
// update ever named.

// RESOLVED_KEPT is how long an answer stands: Telegram rates these questions hard,
// and a handle seldom changes hands.
const RESOLVED_KEPT = time.Hour

// errNobody is a handle or a number nobody goes by, as far as Telegram tells this
// account.
var errNobody = errors.New("nobody goes by it on Telegram")

// errNoChat is what names no chat at all.
var errNoChat = errors.New("is no chat: a person's id, -<id> for a basic group, -100<id> for a channel or a large group, @handle or +<E.164>")

// resolutions are a session's answers, by the handle or the number asked.
type resolutions struct {
	mu    sync.Mutex
	known map[string]resolution
}

type resolution struct {
	address string // "" for nobody
	at      time.Time
}

// resolve is the address of whoever, or whatever chat, a consumer writes: an
// address as it is, a handle or a number as Telegram answers it (errNobody when
// it is nobody's). A chat where Telegram hands out codes is refused by either.
func (m *Manager) resolve(ctx context.Context, session *Session, raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	number, phone := strings.CutPrefix(raw, "+")
	handle, named := strings.CutPrefix(raw, "@")
	switch {
	case named && handle != "":
		raw = "@" + strings.ToLower(handle)
	case phone && number != "" && digitsOf(number) == number:
	default:
		if _, _, err := mapping.ParseChatAddress(raw); err != nil {
			return "", fmt.Errorf("%q %w", raw, errNoChat)
		}
		if handsOutCodes(raw) {
			return "", codesKept(raw)
		}
		return raw, nil
	}
	known := &session.resolved
	known.mu.Lock()
	have, found := known.known[raw]
	known.mu.Unlock()
	if !found || m.now().Sub(have.at) > RESOLVED_KEPT {
		address, err := m.askWho(ctx, session, raw)
		if err != nil {
			return "", err
		}
		have = resolution{address: address, at: m.now()}
		known.mu.Lock()
		if known.known == nil {
			known.known = make(map[string]resolution)
		}
		known.known[raw] = have
		known.mu.Unlock()
	}
	if have.address == "" {
		return "", fmt.Errorf("%s: %w", raw, errNobody)
	}
	if handsOutCodes(have.address) {
		return "", codesKept(raw)
	}
	return have.address, nil
}

// askWho asks Telegram who goes by an @handle or a +number, "" when nobody does.
func (m *Manager) askWho(ctx context.Context, session *Session, raw string) (string, error) {
	api, err := session.api()
	if err != nil {
		return "", err
	}
	var found *tg.ContactsResolvedPeer
	err = m.limited(ctx, session, familyPeople, func(ctx context.Context) (err error) {
		if handle, named := strings.CutPrefix(raw, "@"); named {
			found, err = api.ContactsResolveUsername(ctx, &tg.ContactsResolveUsernameRequest{Username: handle})
		} else {
			found, err = api.ContactsResolvePhone(ctx, strings.TrimPrefix(raw, "+"))
		}
		return err
	})
	if tgerr.Is(err, "USERNAME_NOT_OCCUPIED", "USERNAME_INVALID", "PHONE_NOT_OCCUPIED", "PHONE_NUMBER_INVALID") {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	if err := session.peers.meet(ctx, found.Users, found.Chats); err != nil {
		return "", err
	}
	return peerAddress(found.Peer), nil
}

// digitsOf keeps only the digits of a text.
func digitsOf(text string) string {
	return strings.Map(func(r rune) rune {
		if r < '0' || r > '9' {
			return -1
		}
		return r
	}, text)
}

// readSession answers the session a call into Telegram names, or writes the
// refusal of one the bridge does not hold, or that has no link.
func (s *Server) readSession(w http.ResponseWriter, r *http.Request) (*Session, bool) {
	session, ok := s.resolve(w, r)
	if !ok {
		return nil, false
	}
	if _, err := session.api(); err != nil {
		callRefused(w, err)
		return nil, false
	}
	return session, true
}

// chatOf reads {chat}: its address, its kind by it, and its number. A chat the
// session never met is unknown.
func (s *Server) chatOf(w http.ResponseWriter, r *http.Request, session *Session) (address string, ok bool) {
	raw := r.PathValue("chat")
	address, err := s.manager().resolve(r.Context(), session, raw)
	switch {
	case errors.Is(err, errNoChat):
		apiError(w, http.StatusBadRequest, "", err.Error(), nil)
		return "", false
	case errors.Is(err, errNobody), errors.Is(err, errUnknownPeer):
		apiError(w, http.StatusNotFound, "unknown_chat", err.Error(), nil)
		return "", false
	case err != nil:
		callRefused(w, err)
		return "", false
	}
	if address == session.Address {
		return address, true
	}
	_, met, err := session.peers.get(r.Context(), address)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return "", false
	}
	if !met {
		apiError(w, http.StatusNotFound, "unknown_chat", "the account never met "+raw, nil)
		return "", false
	}
	return address, true
}
