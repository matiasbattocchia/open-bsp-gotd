package main

import (
	"context"

	"github.com/gotd/td/tg"
)

// intake takes in what Telegram sent: gotd's update manager hands it each run of
// updates in order, and writes the session's new place once it returns.
func (m *Manager) intake(ctx context.Context, session *Session, u tg.UpdatesClass) error {
	batch, ok := u.(*tg.Updates)
	if !ok {
		return nil
	}
	return m.persist(ctx, "peers", func(ctx context.Context) error {
		return session.peers.meet(ctx, batch.Users, batch.Chats)
	})
}
