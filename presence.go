package main

import (
	"context"
	"sync"
	"time"

	"github.com/gotd/td/tg"
)

// A session shows its account online while a conversation it spoke in is engaged (a
// dispatch's engaged_until): online is the one state Telegram tells who is typing
// in, and the one in which it holds back the notifications of the account's other
// devices, so it lasts only until the latest window a send asked for closes.
// Telegram takes an account that says nothing for offline after a few minutes, so
// it is said again meanwhile.

const (
	// ONLINE_AGAIN is how often a session held online says so again, ONLINE_RETRY how
	// soon after a say that failed.
	ONLINE_AGAIN = 2 * time.Minute
	ONLINE_RETRY = 10 * time.Second
)

type onlineHold struct {
	mu    sync.Mutex
	until time.Time
	held  bool // somebody is saying it
}

// holdOnline keeps the session online until a moment, or the later one it is held
// until already.
func (m *Manager) holdOnline(session *Session, until time.Time) {
	hold := &session.online
	hold.mu.Lock()
	defer hold.mu.Unlock()
	if !until.After(m.now()) || !until.After(hold.until) {
		return
	}
	hold.until = until
	if !hold.held {
		hold.held = true
		go m.keepOnline(session)
	}
}

// keepOnline says the session online for as long as it is held so, and offline once.
func (m *Manager) keepOnline(session *Session) {
	hold := &session.online
	m.log.Debug("online", "session", session.key())
	for {
		hold.mu.Lock()
		left := hold.until.Sub(m.now())
		if left <= 0 || !m.holds(session) {
			hold.held = false
			hold.mu.Unlock()
			break
		}
		hold.mu.Unlock()
		wait := ONLINE_AGAIN
		if err := m.sayOnline(session, true); err != nil {
			m.log.Warn("a session is not shown online", "session", session.key(), "error", err)
			wait = ONLINE_RETRY
		}
		if sleep(m.life, min(wait, left)) != nil {
			return
		}
	}
	if err := m.sayOnline(session, false); err != nil {
		m.log.Warn("a session is not shown offline: Telegram does by itself", "session", session.key(), "error", err)
	}
}

func (m *Manager) sayOnline(session *Session, online bool) error {
	ctx, cancel := context.WithTimeout(m.life, 10*time.Second)
	defer cancel()
	api, err := session.api()
	if err != nil {
		return err
	}
	return m.limited(ctx, session, familySend, func(ctx context.Context) error {
		_, err := api.AccountUpdateStatus(ctx, !online)
		return err
	})
}

// sayTyping tells a chat the account is writing.
func (m *Manager) sayTyping(ctx context.Context, session *Session, chat string) error {
	api, err := session.api()
	if err != nil {
		return err
	}
	peer, err := session.peers.input(ctx, chat)
	if err != nil {
		return err
	}
	return m.limitedIn(ctx, session, familySend, chat, func(ctx context.Context) error {
		_, err := api.MessagesSetTyping(ctx, &tg.MessagesSetTypingRequest{Peer: peer, Action: &tg.SendMessageTypingAction{}})
		return err
	})
}
