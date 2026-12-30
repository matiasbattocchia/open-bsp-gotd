package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// The bridge never waits without limit for its database: what it asked of Postgres has
// failed once nothing has come back for STORE_ANSWER. At its start that ends the process, and
// whoever runs it starts it again; later it is an error like any other of the store's.
//
// An answer may be lost for good. A line is cut and neither end hears of it, or a pooler
// drops the answer and goes on answering TCP, which is all that would tell a dead line.
// Whoever waited for that answer waited for ever, and said nothing.
//
// It counts from the last word that came back, so a long answer is never cut while it comes;
// and only while one is waited for, so neither is a connection nobody uses. Postgres says
// nothing while it works on a statement, though: ONE STATEMENT THAT TAKES LONGER THAN
// STORE_ANSWER IS CUT, however good its reason, and at a start it would be cut each time. A
// migration that may take as long on a big store goes in smaller steps.
//
// open-bsp-gotd and open-bsp-whatsmeow have this file in the same words. What the hold on
// the store asks has less, on top of it: STORE_CONNECT before the lock, and HOLD_ANSWER from
// there on.
var (
	STORE_ANSWER = 5 * time.Minute
	// STORE_CONNECT is how long each address DATABASE_URL names has to open a connection,
	// where it names no connect_timeout.
	STORE_CONNECT = 30 * time.Second
)

// answeredInTime is the configuration of a pool of connections to the Postgres dsn names,
// each of which gives up what it asked as said above.
func answeredInTime(dsn string) (*pgx.ConnConfig, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if config.ConnectTimeout == 0 {
		config.ConnectTimeout = STORE_CONNECT
	}
	dial, limit := config.DialFunc, STORE_ANSWER
	config.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}
		return &answering{Conn: conn, limit: limit}, nil
	}
	return config, nil
}

// answering is a connection to Postgres that waits limit for each word of its answers, and as
// long for one of the bridge's to be taken. The driver reads only for an answer it waits for.
type answering struct {
	net.Conn
	limit time.Duration

	mu sync.Mutex
	// The driver has set a deadline, a context's or its own, which stands.
	set bool
	// A read was given up, and with it the connection: the driver reads once more before it
	// says so, and is not to wait as long again.
	silent bool
}

func (a *answering) Read(into []byte) (int, error) {
	if a.waits(a.Conn.SetReadDeadline) {
		return 0, noAnswer(a.limit)
	}
	n, err := a.Conn.Read(into)
	if a.ranOut(err) {
		return n, noAnswer(a.limit)
	}
	return n, err
}

func (a *answering) Write(words []byte) (int, error) {
	a.waits(a.Conn.SetWriteDeadline)
	n, err := a.Conn.Write(words)
	if a.ranOut(err) {
		return n, noAnswer(a.limit)
	}
	return n, err
}

// waits gives what comes next the limit, unless the driver gave it less, and answers whether
// the database is known to say nothing.
func (a *answering) waits(until func(time.Time) error) (silent bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.set {
		_ = until(time.Now().Add(a.limit))
	}
	return a.silent
}

// ranOut answers whether err is the limit's.
func (a *answering) ranOut(err error) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.set || !errors.Is(err, os.ErrDeadlineExceeded) {
		return false
	}
	a.silent = true
	return true
}

func (a *answering) SetDeadline(at time.Time) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.set = !at.IsZero()
	return a.Conn.SetDeadline(at)
}

// noAnswer is why a question failed that the database said nothing to for as long. It is a
// timeout to the driver, which closes the connection for one and passes it on. For any other
// failure of a read it may say that nothing was sent, and the statement would run again.
type noAnswer time.Duration

func (n noAnswer) Error() string {
	return fmt.Sprintf("the database said nothing for %s: its answer is lost, or one statement took longer, and is cut", time.Duration(n))
}

func (noAnswer) Timeout() bool   { return true }
func (noAnswer) Temporary() bool { return false }
