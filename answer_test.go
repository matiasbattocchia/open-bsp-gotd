package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
	"github.com/jackc/pgx/v5/stdlib"
)

// open-bsp-gotd and open-bsp-whatsmeow have this file in the same words.

// postgresThat is the DSN of a Postgres that greets a connection, by its number, or says
// nothing to it; and has answers answer each question, or says nothing more where that is
// false. It takes everything in all the same, as a pooler does that lost the answer.
func postgresThat(t *testing.T, greets func(connection int) bool, answers func(to *pgproto3.Backend, connection int, question string) bool) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	over, end := context.WithCancel(context.Background())
	t.Cleanup(func() { listener.Close(); end() })
	serve := func(connection int, conn net.Conn) {
		defer conn.Close()
		defer context.AfterFunc(over, func() { conn.Close() })()
		backend := pgproto3.NewBackend(conn, conn)
		first, err := backend.ReceiveStartupMessage()
		if _, starts := first.(*pgproto3.StartupMessage); err != nil || !starts { // a cancel
			return
		}
		mute := !greets(connection)
		if !mute {
			backend.Send(&pgproto3.AuthenticationOk{})
			backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
			backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
			backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
		for mute || backend.Flush() == nil {
			message, err := backend.Receive()
			if err != nil {
				return
			}
			var question string
			switch message := message.(type) {
			case *pgproto3.Query:
				question = message.String
			case *pgproto3.Parse: // the extended protocol's
				backend.Send(&pgproto3.ParseComplete{})
				backend.Send(&pgproto3.BindComplete{})
				question = message.Query
			case *pgproto3.Bind, *pgproto3.Describe, *pgproto3.Execute:
				continue
			case *pgproto3.Sync:
				if !mute {
					backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
				}
				continue
			default:
				return
			}
			if mute = mute || !answers(backend, connection, question); mute {
				continue
			}
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
			if _, simple := message.(*pgproto3.Query); simple {
				backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
			}
		}
	}
	go func() {
		for connection := 1; ; connection++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serve(connection, conn)
		}
	}()
	return fmt.Sprintf("postgres://t@%s/t?sslmode=disable&default_query_exec_mode=simple_protocol", listener.Addr())
}

// sayNumbers answers a question with a column of numbers, each after a wait.
func sayNumbers(to *pgproto3.Backend, each time.Duration, numbers ...int) bool {
	to.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("n"), DataTypeOID: 23, DataTypeSize: 4}}})
	for _, number := range numbers {
		time.Sleep(each)
		to.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(strconv.Itoa(number))}})
		_ = to.Flush()
	}
	return true
}

func always(int) bool { return true }

// limited is the pool the bridge asks a Postgres on, with limit for its answers.
func limited(t *testing.T, dsn string, limit time.Duration) *sql.DB {
	t.Helper()
	defer func(answer time.Duration) { STORE_ANSWER = answer }(STORE_ANSWER)
	STORE_ANSWER = limit
	config, err := answeredInTime(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db := stdlib.OpenDB(*config)
	t.Cleanup(func() { db.Close() })
	return db
}

// inTime is what do answers, and fails the test when it is long past limit.
func inTime(t *testing.T, limit time.Duration, what string, do func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- do() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit + 5*time.Second):
		t.Fatalf("%s: it waits still, %s past the %s it has", what, 5*time.Second, limit)
		return nil
	}
}

// What Postgres never answers fails once it said nothing for as long as it has, on a
// connection that TCP finds in order, and so does one it does not take in. It is not run
// again, since it may have been done; the next one goes out on another connection. Catches a
// bridge that waits for ever for an answer a pooler lost, and one that writes everything it
// asked three times.
func TestAnAnswerThatNeverComesIsNotWaitedFor(t *testing.T) {
	const limit = 500 * time.Millisecond
	var asked atomic.Int64
	dsn := postgresThat(t, always, func(to *pgproto3.Backend, _ int, question string) bool {
		if strings.Contains(question, "lost") {
			asked.Add(1)
			return false
		}
		return sayNumbers(to, 0, 7)
	})
	for _, mode := range []string{"simple_protocol", "exec"} {
		db := limited(t, strings.Replace(dsn, "simple_protocol", mode, 1), limit)
		var n int
		for what, ask := range map[string]func() error{
			"a query":     func() error { return db.QueryRow(`select lost`).Scan(&n) },
			"a statement": func() error { _, err := db.Exec(`insert lost`); return err },
		} {
			asked.Store(0)
			began := time.Now()
			err := inTime(t, limit, what, ask)
			if err == nil || !strings.Contains(err.Error(), "said nothing for "+limit.String()) {
				t.Errorf("%s that has no answer (%s): %v", what, mode, err)
			}
			if took := time.Since(began); took >= 2*limit {
				t.Errorf("%s (%s) is given up after %s, and has %s", what, mode, took, limit)
			}
			if times := asked.Load(); times != 1 { // it may have been done
				t.Errorf("%s (%s) is run %d times", what, mode, times)
			}
		}
		if err := inTime(t, limit, "the next", func() error { return db.QueryRow(`select n`).Scan(&n) }); err != nil || n != 7 {
			t.Errorf("the question after them (%s): %d, %v", mode, n, err)
		}
	}

	near, far := net.Pipe() // whose far end reads nothing
	defer near.Close()
	defer far.Close()
	conn := &answering{Conn: near, limit: limit}
	if err := inTime(t, limit, "one nobody takes in", func() error { _, err := conn.Write(make([]byte, 1)); return err }); err == nil {
		t.Error("what nobody takes in was sent")
	}
}

// A connection that is taken in and never greeted fails to open, and a DSN's own
// connect_timeout is the one it has. Catches a start that waits for ever on a pooler that is
// up before its database.
func TestAConnectionThatNeverOpensIsNotWaitedFor(t *testing.T) {
	defer func(connect time.Duration) { STORE_CONNECT = connect }(STORE_CONNECT)
	STORE_CONNECT = 300 * time.Millisecond
	db := limited(t, postgresThat(t, func(int) bool { return false }, nil), time.Hour)
	if err := inTime(t, STORE_CONNECT, "opening", db.Ping); err == nil {
		t.Error("a connection nobody greeted opened")
	}
	config, err := answeredInTime("postgres://t@127.0.0.1/t?connect_timeout=7")
	if err != nil || config.ConnectTimeout != 7*time.Second {
		t.Errorf("connect_timeout=7 is %v (%v)", config.ConnectTimeout, err)
	}
}

// The limit counts from the last word Postgres said, and only while an answer is waited for.
// So an answer that takes longer as a whole is had whole, and a connection nobody asks
// anything on for longer is there still. Catches a large stream that is never read to its
// end, and a pool that opens a connection for every question.
func TestOnlySilenceIsCut(t *testing.T) {
	const limit = 600 * time.Millisecond
	var connections atomic.Int64
	dsn := postgresThat(t, func(int) bool { connections.Add(1); return true }, func(to *pgproto3.Backend, _ int, question string) bool {
		if strings.Contains(question, "long") {
			return sayNumbers(to, limit/4, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
		}
		return sayNumbers(to, 0, 7)
	})
	db := limited(t, dsn, limit)
	began := time.Now()
	rows, err := db.Query(`select long`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	read := 0
	for rows.Next() {
		read++
	}
	if err := rows.Err(); err != nil || read != 10 {
		t.Errorf("%d rows of the 10 of a long answer: %v", read, err)
	}
	if took := time.Since(began); took < 2*limit {
		t.Errorf("the long answer took %s, which shows nothing", took)
	}

	time.Sleep(2 * limit)
	var n int
	if err := db.QueryRow(`select n`).Scan(&n); err != nil || n != 7 {
		t.Errorf("asked after a while of silence: %d, %v", n, err)
	}
	if opened := connections.Load(); opened != 1 {
		t.Errorf("%d connections were opened for two questions, one after the other", opened)
	}
}

// A call that has less time than the store's own limit has what it asked for, and says so as
// ever. Catches a hold whose 5 seconds became 5 minutes.
func TestACallsOwnDeadlineStands(t *testing.T) {
	db := limited(t, postgresThat(t, always, func(*pgproto3.Backend, int, string) bool { return false }), time.Hour)
	const own = 200 * time.Millisecond
	ctx, cancel := context.WithTimeout(context.Background(), own)
	defer cancel()
	err := inTime(t, own, "a call with a deadline", func() error { _, err := db.ExecContext(ctx, `select n`); return err })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a call past its own deadline: %v", err)
	}
}
