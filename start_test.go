package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// START_LIMIT is what a bridge under test gives its database for an answer.
const START_LIMIT = time.Second

// startEnv says where a process of the tests' own is to listen, and on which store it is a
// bridge: `<socket> <dsn>`.
const startEnv = "BRIDGE_UNDER_TEST"

// TestTheBridgeItself is no test: it is a bridge, from its config on, in the process another
// test starts for it (startBridge).
func TestTheBridgeItself(t *testing.T) {
	socket, dsn, asked := strings.Cut(os.Getenv(startEnv), " ")
	if !asked {
		t.Skip("another test starts it")
	}
	// The hold is not asked after meanwhile, so a start's questions are the same each time.
	HOLD_RETRY, HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE = 10*time.Millisecond, time.Hour, START_LIMIT, START_LIMIT/10
	STORE_ANSWER, STORE_CONNECT = START_LIMIT, START_LIMIT
	sealer, err := sealerConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM)
	defer stop()
	serve(ctx, &Config{DatabaseURL: dsn, BridgeToken: "t", ListenAddr: "unix:" + socket, Sealer: sealer,
		AppID: 1, AppHash: strings.Repeat("0", 32), WindowHours: 12, WindowMaxHours: 168}, newLogger(os.Stderr, ""))
}

// takeHold is what a start does first with the store dsn names, and BEFORE_THE_LOCK what it
// has asked by the time it asks for the lock: two connections, and whose they are.
const BEFORE_THE_LOCK = 2 + 1 + 5*2

func takeHold(dsn string) error {
	store, err := OpenStore(context.Background(), dsn, "", nil, quiet)
	if err == nil {
		store.Close()
	}
	return err
}

// storeToStartOn is a store of the test's own with a session in it, which dials nobody.
func storeToStartOn(t *testing.T) (dsn string) {
	t.Helper()
	dsn = testDSN(t)
	store := openTestStore(t, dsn)
	defer store.Close()
	if err := store.SaveSession(context.Background(), store.DB, sessionRow{key: testKey, stopped: true}); err != nil {
		t.Fatal(err)
	}
	return dsn
}

// keysInTheClear gives the session of storeToStartOn keys nobody sealed, and answers what
// the write that seals them says.
func keysInTheClear(t *testing.T, dsn string) (sealing string) {
	t.Helper()
	store := openTestStore(t, dsn)
	defer store.Close()
	if err := store.writeAuth(context.Background(), store.DB, testKey.String(), "", []byte("keys")); err != nil {
		t.Fatal(err)
	}
	return "set sealer"
}

// From here on open-bsp-gotd and open-bsp-whatsmeow have this file in the same words.

// The first thing a start asks is whether its connection is its own, on two of them, before
// it waits for any hold, and so before it says it is in standby. Whichever of those answers
// is lost, or of the two greetings, it ends within what a connection has to open. Catches a
// limit that begins with the lock.
func TestTheHoldsFirstQuestionsAreNotWaitedForWithoutLimit(t *testing.T) {
	defer func(connect time.Duration) { STORE_CONNECT = connect }(STORE_CONNECT)
	STORE_CONNECT = 200 * time.Millisecond
	for lost := int64(1); lost <= BEFORE_THE_LOCK; lost++ {
		var asked atomic.Int64
		dsn := postgresThat(t, func(int) bool { return asked.Add(1) != lost }, func(to *pgproto3.Backend, connection int, _ string) bool {
			return asked.Add(1) != lost && sayNumbers(to, 0, connection)
		})
		if err := inTime(t, STORE_CONNECT, fmt.Sprintf("answer %d lost", lost), func() error { return takeHold(dsn) }); err == nil {
			t.Errorf("answer %d lost: the store is held", lost)
		}
		if n := asked.Load(); n != lost {
			t.Errorf("answer %d lost: %d are asked for", lost, n)
		}
	}
}

// A pooler takes a connection in at once, and may have a session of the server's for it only
// later, longer than what the hold asks once it asks for the lock is waited for. Nothing is
// held before that, so a start waits for each of its first answers as for a connection to
// open, and for the lock's no longer than the hold has. Catches a bridge that ends at every
// start behind a pooler that is slow to begin.
func TestAStartWaitsForASessionThatComesLate(t *testing.T) {
	defer func(answer, connect time.Duration) { HOLD_ANSWER, STORE_CONNECT = answer, connect }(HOLD_ANSWER, STORE_CONNECT)
	HOLD_ANSWER, STORE_CONNECT = 100*time.Millisecond, time.Minute
	var locks atomic.Int64
	dsn := postgresThat(t, always, func(to *pgproto3.Backend, connection int, question string) bool {
		if strings.Contains(question, "pg_try_advisory_lock") {
			locks.Add(1)
			return false
		}
		time.Sleep(2 * HOLD_ANSWER)
		return sayNumbers(to, 0, connection)
	})
	asked := 2 * HOLD_ANSWER * (BEFORE_THE_LOCK + 1)
	err := inTime(t, asked, "a lock whose answer is lost", func() error { return takeHold(dsn) })
	if err == nil || locks.Load() != 1 {
		t.Errorf("a start whose first answers come late asks for the lock %d times: %v", locks.Load(), err)
	}
}

// A database of two addresses is asked at the second when the first says nothing for as long
// as a connection has to open, which is longer than the hold's questions have. Catches a
// bridge that ends before it gets there, at every start. Runs with TEST_POSTGRES_URL.
func TestAStartGoesPastAnAddressThatSaysNothing(t *testing.T) {
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	dsn := storeToStartOn(t)
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	defer func(answer, connect time.Duration) { HOLD_ANSWER, STORE_CONNECT = answer, connect }(HOLD_ANSWER, STORE_CONNECT)
	HOLD_ANSWER, STORE_CONNECT = 500*time.Millisecond, time.Second
	both := strings.Replace(dsn, "@", "@"+silent.Addr().String()+",", 1)
	if err := inTime(t, 10*STORE_CONNECT, "a start", func() error { return takeHold(both) }); err != nil {
		t.Errorf("a database whose second address answers: %v", err)
	}
}

// Whichever answer of the database's is lost as the bridge starts, from the first
// connection's greeting to the last thing its sessions are read with, the process ends in
// time and says why, and one started again on the same store serves. Catches a bridge that
// logs that it listens, and answers 503 for as long as nobody looks, with every connection of
// its in order. Runs with TEST_POSTGRES_URL.
func TestAStartWaitsForNoAnswerForEver(t *testing.T) {
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	const healthy, atOnce = time.Minute, 8
	dsn := storeToStartOn(t)
	through, asked := losing(t, dsn, 0)
	whole := startBridge(t, through)
	if !whole.serves(t, "a start that loses nothing", healthy) {
		t.Fatalf("a start that loses nothing ends:\n%s", whole.said.String())
	}
	questions := asked.Load()
	whole.kill()

	var ended atomic.Int64
	t.Run("lost", func(t *testing.T) {
		for lane := range int64(atOnce) {
			t.Run(fmt.Sprint(lane), func(t *testing.T) {
				t.Parallel()
				dsn := storeToStartOn(t)
				for lost := lane + 1; lost <= questions; lost += atOnce {
					what := fmt.Sprintf("answer %d of %d lost", lost, questions)
					through, _ := losing(t, dsn, lost)
					bridge := startBridge(t, through)
					if bridge.serves(t, what, 10*START_LIMIT) {
						// It does without: a connection is asked whether it is alive and is not, or
						// what a sweep did not do is there for the next.
						t.Logf("%s: it serves", what)
						bridge.kill()
						continue
					}
					ended.Add(1)
					said := bridge.said.String()
					if code := bridge.process.ProcessState.ExitCode(); code != 1 {
						t.Errorf("%s: it ends with %d:\n%s", what, code, said)
					}
					if !strings.Contains(said, "said nothing for") && !strings.Contains(said, "deadline exceeded") {
						t.Errorf("%s: it ends, and does not say why:\n%s", what, said)
					}
				}
				if again := startBridge(t, dsn); !again.serves(t, "started again", healthy) {
					t.Errorf("started again, it ends:\n%s", again.said.String())
				}
			})
		}
	})
	if n := ended.Load(); n < questions*3/4 {
		t.Errorf("of %d starts that lost an answer, %d ended", questions, n)
	}
}

// A start that cannot tell whether it sealed the keys it found in the clear ends, as for any
// other answer it is owed, and the next one goes by what it finds. Catches a bridge that
// says so in its log alone, and serves until the next start with keys anybody who reads the
// store can take. Runs with TEST_POSTGRES_URL.
func TestAStartThatDoesNotSealEnds(t *testing.T) {
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	dsn := storeToStartOn(t)
	sealing := keysInTheClear(t, dsn)
	t.Setenv("SEALER", "file")
	t.Setenv("SEALER_KEY_FILE", writeKey(t, t.TempDir(), "key"))
	pooler := newPooler(t, dsn)
	pooler.loses(sealing, 0)
	bridge := startBridge(t, pooler.dsn)
	if bridge.serves(t, "a seal whose answer is lost", time.Minute) {
		t.Fatalf("it serves with what it did not seal:\n%s", bridge.said.String())
	}
	if code, said := bridge.process.ProcessState.ExitCode(), bridge.said.String(); code != 1 || !strings.Contains(said, "sealing") {
		t.Errorf("it ends with %d:\n%s", code, said)
	}
	<-pooler.lost
	if again := startBridge(t, pooler.dsn); !again.serves(t, "started again", time.Minute) {
		t.Errorf("started again, it ends:\n%s", again.said.String())
	}
}

// bridgeProcess is a bridge in a process of its own.
type bridgeProcess struct {
	process *exec.Cmd
	socket  string
	said    saidByIt
	ended   chan struct{}
}

type saidByIt struct {
	mu   sync.Mutex
	said bytes.Buffer
}

func (s *saidByIt) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.said.Write(p)
}

func (s *saidByIt) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.said.String()
}

func startBridge(t *testing.T, dsn string) *bridgeProcess {
	t.Helper()
	dir, err := os.MkdirTemp("", "b") // the path of a socket is short
	if err != nil {
		t.Fatal(err)
	}
	b := &bridgeProcess{socket: filepath.Join(dir, "s"), ended: make(chan struct{})}
	b.process = exec.Command(os.Args[0], "-test.run=^TestTheBridgeItself$")
	b.process.Env = append(os.Environ(), startEnv+"="+b.socket+" "+dsn)
	b.process.Stdout, b.process.Stderr = &b.said, &b.said
	if err := b.process.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = b.process.Wait(); close(b.ended) }()
	t.Cleanup(func() {
		b.kill()
		_ = os.RemoveAll(dir)
	})
	return b
}

func (b *bridgeProcess) kill() {
	_ = b.process.Process.Kill()
	<-b.ended
}

// serves waits until the bridge has its sessions up (true) or has ended (false). One that
// does neither in time fails the test.
func (b *bridgeProcess) serves(t *testing.T, what string, within time.Duration) bool {
	t.Helper()
	client := onSocket(b.socket)
	client.Timeout = time.Second
	for deadline := time.Now().Add(within); time.Now().Before(deadline); {
		select {
		case <-b.ended:
			return false
		case <-time.After(20 * time.Millisecond):
		}
		request, _ := http.NewRequest("GET", "http://bridge/capabilities", nil)
		request.Header.Set("Authorization", "Bearer t")
		if response, err := client.Do(request); err == nil {
			response.Body.Close()
			if response.StatusCode == http.StatusOK {
				return true
			}
		}
	}
	t.Fatalf("%s: after %s the bridge neither serves nor has ended. It said:\n%s", what, within, b.said.String())
	return false
}

// losing is dsn through a pooler that loses the answer to one question, by its number, and
// says nothing more on that connection, while the others go on, and so does TCP. The
// greeting of a connection is one, and asked counts them. None is lost for 0.
func losing(t *testing.T, dsn string, lost int64) (through string, asked *atomic.Int64) {
	asked = new(atomic.Int64)
	return between(t, dsn, func(near, far net.Conn) {
		var silent atomic.Bool
		go func() {
			defer far.Close()
			for started := false; ; started = true {
				words, asks, err := nextWords(near, started)
				if err != nil {
					near.Close()
					return
				}
				if asks && asked.Add(1) == lost {
					silent.Store(true)
				}
				_, _ = far.Write(words)
			}
		}()
		go func() {
			piece := make([]byte, 32<<10)
			for {
				n, err := far.Read(piece)
				if silent.Load() {
					_, _ = io.Copy(io.Discard, far)
					return // and the bridge does not hear of its end
				}
				if err != nil {
					near.Close()
					return
				}
				_, _ = near.Write(piece[:n])
			}
		}()
	}), asked
}

// pooler is a way to a Postgres that takes one write to its end and loses the answer, and
// the connection with it. It is then away for a while to whatever names a table of the
// bridge's, whose hold goes on.
type pooler struct {
	dsn  string
	lost chan struct{} // told once the answer is

	mu   sync.Mutex
	says string        // what is in the write whose answer it is to lose, "" for none
	away time.Duration // how long it is away after it
	back time.Time     // and so when it is back
	late time.Duration // how long after the answer is lost the write gets to its end
	cut  bool          // the connection is closed, and nothing said of it
}

func newPooler(t *testing.T, dsn string) *pooler {
	t.Helper()
	p := &pooler{lost: make(chan struct{}, 1)}
	p.dsn = between(t, dsn, func(near, far net.Conn) {
		var losing atomic.Bool
		ended := make(chan struct{})
		gone := func() {
			says, _ := (&pgproto3.ErrorResponse{Severity: "FATAL", Code: "08006", Message: "the server is gone"}).Encode(nil)
			_, _ = near.Write(says)
		}
		go func() {
			defer far.Close()
			defer near.Close()
			for started, inside, said := false, false, false; ; started = true {
				words, _, err := nextWords(near, started)
				if err != nil {
					return
				}
				says := string(bytes.TrimRight(words[5:], "\x00"))
				if p.isAway() && strings.Contains(says, "bridge_") {
					return
				}
				switch says {
				case "begin":
					inside = true
				case "commit":
					inside = false
				case "rollback":
					inside, said = false, false
				default:
					said = said || p.isToLose(says)
				}
				if said && !inside {
					losing.Store(true)
					if late := p.leaves(); late > 0 {
						gone()
						time.Sleep(late)
						_, _ = far.Write(words)
						<-ended
						return
					}
				}
				_, _ = far.Write(words)
			}
		}()
		go func() {
			defer close(ended)
			defer near.Close()
			piece := make([]byte, 32<<10)
			for {
				n, err := far.Read(piece)
				if losing.Load() {
					if p.saysSo() {
						gone()
					}
					p.lost <- struct{}{}
					return
				}
				if err != nil {
					return
				}
				_, _ = near.Write(piece[:n])
			}
		}()
	}) + "&default_query_exec_mode=simple_protocol" // a statement is one message, with what it says
	return p
}

// loses has the pooler lose the answer to the next write that says what, and be away then.
func (p *pooler) loses(what string, away time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.says, p.away, p.late, p.cut = what, away, 0, false
}

// delays has it lose the answer to the next write that says what before the write itself
// has got to its end, which it does late.
func (p *pooler) delays(what string, late time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.says, p.away, p.late, p.cut = what, 0, late, false
}

// cuts has it lose the answer to the next write that says what with no word of its own, and
// be there all the while. The driver then takes it that nothing was sent, and runs the write
// again.
func (p *pooler) cuts(what string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.says, p.away, p.late, p.cut = what, 0, 0, true
}

func (p *pooler) saysSo() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.cut
}

func (p *pooler) isToLose(says string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.says != "" && strings.Contains(says, p.says)
}

func (p *pooler) leaves() (late time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.says, p.back = "", time.Now().Add(p.away)
	return p.late
}

func (p *pooler) isAway() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return time.Now().Before(p.back)
}

// nextWords reads one message of a client's to Postgres, and whether it waits for an answer
// then: to its first, to a statement, and to the end of what it says of a prepared one.
func nextWords(from io.Reader, started bool) (words []byte, asks bool, err error) {
	head := make([]byte, 4) // the length, itself included
	if started {
		head = make([]byte, 5) // after the kind
	}
	if _, err := io.ReadFull(from, head); err != nil {
		return nil, false, err
	}
	words = make([]byte, len(head)-4+int(binary.BigEndian.Uint32(head[len(head)-4:])))
	copy(words, head)
	if _, err := io.ReadFull(from, words[len(head):]); err != nil {
		return nil, false, err
	}
	if !started {
		return words, binary.BigEndian.Uint16(words[4:]) == 3, nil // the protocol's version, or a cancel
	}
	return words, words[0] == 'Q' || words[0] == 'S', nil
}
