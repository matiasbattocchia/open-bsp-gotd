package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// A unix: address is a socket its user alone may open; a file left by an
// earlier run gives way, and a live bridge on the path is refused.
func TestListenUnix(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.sock")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}

	ln, err := listen("unix:" + path)
	if err != nil {
		t.Fatalf("over a stale file: %v", err)
	}
	defer ln.Close()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if fi.Mode()&os.ModeSocket == 0 || fi.Mode().Perm() != 0o600 {
		t.Errorf("mode = %v, want a socket at 0600", fi.Mode())
	}

	go func() {
		if c, err := ln.Accept(); err == nil {
			c.Close()
		}
	}()
	if _, err := listen("unix:" + path); err == nil || !strings.Contains(err.Error(), "already answers") {
		t.Errorf("a second listener over a live one: %v, want a refusal", err)
	}
}

// Any other address is TCP, as before.
func TestListenTCP(t *testing.T) {
	ln, err := listen("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if _, ok := ln.Addr().(*net.TCPAddr); !ok {
		t.Errorf("addr = %T, want TCP", ln.Addr())
	}
}

// The bridge ends once the parent's end of stdin closes, and not before.
func TestExitWithStdin(t *testing.T) {
	r, w := io.Pipe()
	ended := make(chan struct{})
	go exitWithStdin(r, func() { close(ended) })

	w.Write([]byte("anything the parent says is read and dropped\n"))
	select {
	case <-ended:
		t.Fatal("ended while the parent still holds the pipe")
	case <-time.After(50 * time.Millisecond):
	}

	w.Close()
	select {
	case <-ended:
	case <-time.After(time.Second):
		t.Fatal("still running after the pipe closed")
	}
}

// onSocket is a client of the bridge that answers on the socket at path.
func onSocket(path string) *http.Client {
	return &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return new(net.Dialer).DialContext(ctx, "unix", path)
	}}}
}

// A bridge started on a SQLite store another one holds, at its address, listens on nothing
// until that one ends, and then serves. Catches one that ends itself because the address is
// taken, and the restart that leaves no bridge.
func TestASecondProcessWaitsForTheFirst(t *testing.T) {
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	dir := t.TempDir()
	path := filepath.Join(dir, "bridge.sock")
	cfg := &Config{DatabaseURL: "file:" + filepath.Join(dir, "gotd.db"), BridgeToken: "t", ListenAddr: "unix:" + path,
		AppID: 1, AppHash: strings.Repeat("0", 32), WindowHours: 12, WindowMaxHours: 168}
	start := func() (stop func()) {
		ctx, cancel := context.WithCancel(context.Background())
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			serve(ctx, cfg, quiet)
		}()
		return func() {
			cancel()
			<-ended
		}
	}
	client := onSocket(path)
	serves := func() bool {
		req, _ := http.NewRequest("GET", "http://bridge/capabilities", nil)
		req.Header.Set("Authorization", "Bearer t")
		resp, err := client.Do(req)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}

	first := start()
	eventually(t, "the first serves", serves)
	waits := start()
	time.Sleep(100 * time.Millisecond)
	waits() // one told to stop as it waits ends, and takes nothing with it
	second := start()
	time.Sleep(100 * time.Millisecond)
	if !serves() {
		t.Error("the first serves no more, with a second waiting")
	}
	first()
	eventually(t, "the second serves once the first ended", serves)
	second()
}

// A stop does not wait for whoever reads an empty stream: they are answered at once, and
// the process ends well. Catches a stop that is reported as a failure.
func TestAStopAnswersWhoeverWaits(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	path := filepath.Join(t.TempDir(), "bridge.sock")
	b.cfg.ListenAddr = "unix:" + path
	server := NewServer(b.cfg, quiet)
	server.hold(b.Manager)
	ctx, stop := context.WithCancel(b.ctx)
	ended := make(chan error, 1)
	go func() { ended <- server.Serve(ctx) }()
	client := onSocket(path)
	eventually(t, "it listens", func() bool { _, err := os.Stat(path); return err == nil })
	answered := make(chan int, 1)
	go func() {
		req, _ := http.NewRequest("POST", "http://bridge/sessions/"+testKey.String()+"/pull", strings.NewReader(`{"wait":25}`))
		req.Header.Set("Authorization", "Bearer t")
		resp, err := client.Do(req)
		if err != nil {
			answered <- 0
			return
		}
		resp.Body.Close()
		answered <- resp.StatusCode
	}()
	time.Sleep(100 * time.Millisecond)
	began := time.Now()
	stop()
	b.Manager.stop()
	if err := <-ended; err != nil || time.Since(began) > SHUTDOWN_WAIT/2 {
		t.Errorf("the server ended after %s: %v", time.Since(began), err)
	}
	if code := <-answered; code != 200 {
		t.Errorf("whoever waited is answered %d", code)
	}
}
