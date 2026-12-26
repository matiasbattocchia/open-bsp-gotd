package main

import (
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"net"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/transport"
)

// No test leaves this machine. Whatever a test forgets to wire refuses to dial, and a
// run in which something tried is a failed run even where every test passed: a client of
// Telegram, whoever built its Manager; Cloud KMS, whoever built its sealer; and every
// HTTP client of the process, which reaches loopback and nothing else, by no proxy.
func TestMain(m *testing.M) {
	telegramServers = nowhere{}
	kmsClient = func(context.Context) (kmsAPI, error) { return nil, strayed("Cloud KMS") }
	way := http.DefaultTransport.(*http.Transport)
	way.Proxy, way.DialContext = nil, loopbackOnly
	code := m.Run()
	if strays := strayTo.all(); len(strays) > 0 {
		fmt.Fprintf(os.Stderr, "FAIL: a test dialled %s\n", strings.Join(strays, ", "))
		code = 1
	}
	if said := heard.said(); len(said) > 0 {
		fmt.Fprintf(os.Stderr, "FAIL: %d lines of the log say what it may not, the first of them:\n%s", len(said), strings.Join(said[:min(len(said), 20)], ""))
		code = 1
	}
	os.Exit(code)
}

// strayTo is where the run tried to go.
var strayTo stray

type stray struct {
	sync.Mutex
	to []string
}

func (s *stray) all() []string {
	s.Lock()
	defer s.Unlock()
	return slices.Clone(s.to)
}

// strayed notes a dial out of this machine, and refuses it.
func strayed(to string) error {
	strayTo.Lock()
	defer strayTo.Unlock()
	strayTo.to = append(strayTo.to, to)
	return fmt.Errorf("a test may not reach %s", to)
}

// loopbackOnly dials this machine by its address. A name is refused before it is
// looked up.
func loopbackOnly(ctx context.Context, network, address string) (net.Conn, error) {
	host, _, _ := net.SplitHostPort(address)
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return nil, strayed(address)
	}
	return new(net.Dialer).DialContext(ctx, network, address)
}

// nowhere is what a client dials when no fake Telegram was wired to it. With a test to
// blame, that test fails.
type nowhere struct{ t *testing.T }

func (n nowhere) refuse() (transport.Conn, error) {
	if n.t == nil {
		return nil, strayed("Telegram")
	}
	n.t.Error("a client dials, and the test gave it no Telegram")
	return nil, errors.New("there is no Telegram here")
}

func (n nowhere) Primary(context.Context, int, dcs.List) (transport.Conn, error)   { return n.refuse() }
func (n nowhere) MediaOnly(context.Context, int, dcs.List) (transport.Conn, error) { return n.refuse() }
func (n nowhere) CDN(context.Context, int, dcs.List) (transport.Conn, error)       { return n.refuse() }

// takeStrays runs do and returns where it tried to go, which the run then forgets.
func takeStrays(do func()) []string {
	before := len(strayTo.all())
	do()
	strayTo.Lock()
	defer strayTo.Unlock()
	to := slices.Clone(strayTo.to[before:])
	strayTo.to = strayTo.to[:before]
	return to
}

// What a test did not wire is refused and noted: a Manager built by hand that pairs, a
// sealer built by hand, a file's link and a receiver out of this machine, by address or
// by name. Catches the guard itself going missing.
func TestNothingUnwiredLeavesThisMachine(t *testing.T) {
	cfg := &Config{BridgeToken: "t", AppID: 1, AppHash: strings.Repeat("0", 32)}
	to := takeStrays(func() {
		ctx, cancel := context.WithCancel(context.Background())
		client := testManager(t, cfg).newClient(new(session.StorageMemory), func(*telegram.Options) {})
		go func() {
			eventually(t, "it dials", func() bool { return len(strayTo.all()) > 0 })
			cancel()
		}()
		client.Run(ctx, func(context.Context) error { return nil })
	})
	if len(to) == 0 || to[0] != "Telegram" {
		t.Errorf("a Manager's client went to %q", to)
	}
	to = takeStrays(func() { newKMSSealer("key").Seal(context.Background(), []byte("x"), nil) })
	if len(to) == 0 || to[0] != "Cloud KMS" {
		t.Errorf("a sealer went to %q", to)
	}
	receiver := NewOpenBSP(cfg)
	for want, client := range map[string]*http.Client{
		"192.0.2.1:80": http.DefaultClient, "receiver.example:443": http.DefaultClient,
		"192.0.2.2:80": receiver.http, "192.0.2.3:80": receiver.mediaHTTP,
	} {
		scheme := "http://"
		if strings.HasSuffix(want, ":443") {
			scheme = "https://"
		}
		to := takeStrays(func() {
			if resp, err := client.Get(scheme + want); err == nil {
				resp.Body.Close()
				t.Errorf("%s was reached", want)
			}
		})
		if !slices.Equal(to, []string{want}) {
			t.Errorf("a call to %s went to %q", want, to)
		}
	}
}

// Each way out of the process is in one place, which the guard above closes, so a new
// file cannot open another without this test saying so. Dialling a socket by its path
// stays on this machine.
func TestEveryWayOutIsGuarded(t *testing.T) {
	ways := map[string][]string{
		"telegram.NewClient":             {"telegram.go"},
		"kms.NewKeyManagementClient":     {"sealer_kms.go"},
		"http.Transport":                 {"child_test.go", "guard_test.go"},
		"net.Dial":                       {"child.go"},
		"net.Dialer":                     {"child_test.go", "guard_test.go"},
		"net.DialTimeout":                nil,
		"net.DialTCP":                    nil,
		"tls.Dial":                       nil,
		"tls.Dialer":                     nil,
		"dcs.Plain":                      nil,
		"dcs.Websocket":                  nil,
		"dcs.DefaultResolver":            nil,
		"kms.NewKeyManagementRESTClient": nil,
	}
	files, err := fs.Glob(os.DirFS("."), "*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("no source to read: %v", err)
	}
	for _, name := range files {
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(node ast.Node) bool {
			if of, ok := node.(*ast.SelectorExpr); ok {
				if pkg, ok := of.X.(*ast.Ident); ok {
					way := pkg.Name + "." + of.Sel.Name
					if where, is := ways[way]; is && !slices.Contains(where, name) {
						t.Errorf("%s opens a way out of its own: %s", name, way)
					}
				}
			}
			return true
		})
	}
}
