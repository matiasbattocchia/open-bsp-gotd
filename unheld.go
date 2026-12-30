package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"time"
)

// The logins the bridge made that no session holds, and is to log out: a pairing's, from
// before anybody can sign in with its keys until its session is kept, and a session's that
// a new pairing took the place of, or that its owner deleted once Telegram had ended it.
// Each is written before it comes to be one, so a process that ends before the logout
// leaves it to the next start, rather than a device on the account's list that nobody
// holds. Keys of no session that are not written here are not the bridge's to log out: a
// logout cannot be undone.

// unheldLogin is a row of bridge_unheld.
type unheldLogin struct {
	device string // its key's id
	// What its keys are sealed for: the session it was, or, for a pairing's, whose account
	// is not known yet, the key's id in the address's place.
	bound sessionKey
	kind  string
	data  []byte
	// Until when, by the machine's clock, somebody may yet sign in with it: by then a code
	// it shows can be scanned no more.
	lapses time.Time
}

// keepUnheld writes a login to be logged out, or until when somebody may sign in with one
// that is written already.
func (s *Store) keepUnheld(ctx context.Context, db execer, login unheldLogin) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_unheld (device, session, sealer, data, lapses) values ($1, $2, $3, $4, $5)
		on conflict (device) do update set lapses = excluded.lapses`,
		login.device, login.bound.String(), login.kind, login.data, login.lapses.Unix())
	return err
}

// leaveUnheld is the login of the session under key written as one to log out, in the write
// that drops or replaces the session, and its device; "" for a session with none that is
// the bridge's to end. An import's is its last holder's until Telegram has said that it is
// the account's.
func (s *Store) leaveUnheld(ctx context.Context, tx *sql.Tx, key sessionKey) (device string, err error) {
	err = tx.QueryRowContext(ctx, `
		insert into bridge_unheld (device, session, sealer, data, lapses)
		select device, session, sealer, data, 0 from bridge_sessions join bridge_auth using (session)
		where session = $1 and not claimed
		on conflict (device) do update set lapses = excluded.lapses
		returning device`, key.String()).Scan(&device)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return device, err
}

// dropUnheld forgets a login: a session holds it now, or Telegram knows it no more.
func (s *Store) dropUnheld(ctx context.Context, db execer, device string) error {
	_, err := db.ExecContext(ctx, `delete from bridge_unheld where device = $1`, device)
	return err
}

// unheld is the login of a device, nil when there is none to log out.
func (s *Store) unheld(ctx context.Context, device string) (*unheldLogin, error) {
	login, lapses, bound := &unheldLogin{device: device}, int64(0), ""
	err := s.DB.QueryRowContext(ctx, `select session, sealer, data, lapses from bridge_unheld where device = $1`, device).
		Scan(&bound, &login.kind, &login.data, &lapses)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	login.bound, _ = parseSessionKey(bound)
	login.lapses = time.Unix(lapses, 0)
	return login, err
}

// isUnheld answers whether the login of a device is still one to log out. It asks with a
// write to the login's row, so a write that drops the row and is yet to land comes first: a
// read would answer from before it.
func (s *Store) isUnheld(ctx context.Context, device string) (bool, error) {
	found, err := s.DB.ExecContext(ctx, `update bridge_unheld set lapses = lapses where device = $1`, device)
	if err != nil {
		return false, err
	}
	n, err := found.RowsAffected()
	return n > 0, err
}

// Unheld is the devices to log out. One a session holds is not to be: a store put back to
// an earlier day may have both.
func (s *Store) Unheld(ctx context.Context) (devices []string, err error) {
	if _, err := s.DB.ExecContext(ctx, `
		delete from bridge_unheld where device in (select device from bridge_sessions)`); err != nil {
		return nil, err
	}
	rows, err := s.DB.QueryContext(ctx, `select device from bridge_unheld order by device`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var device string
		if err := rows.Scan(&device); err != nil {
			return nil, err
		}
		devices = append(devices, device)
	}
	return devices, rows.Err()
}

// expectLogin writes a pairing's login as one to log out, before a call that may sign it
// in: the key it is on now, which is another once Telegram has sent it to the account's
// data center. One that cannot be written fails the pairing, with nobody signed in.
func (m *Manager) expectLogin(ctx context.Context, pending *PendingSession) error {
	keys, err := pending.homeKeys(ctx)
	if err != nil {
		return err
	}
	was, device := pending.login.device, hex.EncodeToString(homeKey(ctx, keys).id)
	if was == device {
		return nil
	}
	login := unheldLogin{device: device, bound: sessionKey{owner: pending.asks().Owner, address: device}}
	if login.kind, login.data, err = m.store.seal(ctx, keys, sealAAD(login.bound.owner, login.bound.address)); err == nil {
		err = m.store.write(ctx, func(tx *sql.Tx) error {
			return errors.Join(m.store.dropUnheld(ctx, tx, was), m.store.keepUnheld(ctx, tx, login))
		})
	}
	if err != nil {
		return &pairingFailed{reason: failRejected, message: fmt.Sprintf("the pairing's keys could not be kept, and nobody is signed in: %v", err)}
	}
	pending.login = login
	return nil
}

// homeKeys is what gotd keeps of the pairing's client, once it is of the data center the
// client is at: gotd writes it a moment after it has moved there.
func (p *PendingSession) homeKeys(ctx context.Context) ([]byte, error) {
	for {
		keys, err := p.keys.Bytes(nil)
		if err == nil && homeKey(ctx, keys).dc == p.client.Config().ThisDC {
			return keys, nil
		}
		if err := sleep(ctx, 5*time.Millisecond); err != nil {
			return nil, err
		}
	}
}

// showing writes until when the code the pairing is about to show can be scanned, to the
// second after, since the store keeps whole ones.
func (m *Manager) showing(ctx context.Context, pending *PendingSession, lapses time.Time) error {
	pending.login.lapses = lapses.Add(time.Second)
	return m.store.keepUnheld(ctx, m.store.DB, pending.login)
}

// UNLINK_WAIT is how long a login no session holds is given to log out.
const UNLINK_WAIT = 30 * time.Second

// endUnheld logs a login out that no session holds, in the background, once nobody can sign
// in with it any more. One that Telegram cannot be asked about, or whose keys do not open,
// is left to the next start.
func (m *Manager) endUnheld(device string) {
	m.finish(func() {
		if err := m.unlink(device); err != nil {
			m.log.Warn("a login no session holds is not logged out: again at the next start", "device", device, "error", err)
		}
	})
}

func (m *Manager) unlink(device string) error {
	login, err := m.store.unheld(m.late, device)
	if err != nil || login == nil {
		return err
	}
	_ = sleep(m.life, login.lapses.Sub(m.machine.Now()))
	ctx, cancel := context.WithTimeout(m.late, UNLINK_WAIT)
	defer cancel()
	keys, err := m.store.open(ctx, login.kind, login.data, sealAAD(login.bound.owner, login.bound.address))
	if err != nil {
		return fmt.Errorf("%w: %w", errKeysUnavailable, err)
	}
	if err := m.logOut(ctx, keys); err != nil {
		return err
	}
	if m.machine.Now().Before(login.lapses) { // stopping: whoever scans its code yet is the next start's to log out
		return nil
	}
	return m.store.dropUnheld(ctx, m.store.DB, device)
}
