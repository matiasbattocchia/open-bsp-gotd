package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"testing"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// testServer serves the bridge's routes with the bearer "t", holding an
// in-memory store unless standby.
func testServer(t *testing.T, standby bool) (*httptest.Server, *Server) {
	t.Helper()
	s := NewServer(&Config{BridgeToken: "t", WindowHours: 12, WindowMaxHours: 168, AllowImport: true}, quiet)
	if !standby {
		s.hold(testManager(t, s.cfg))
	}
	server := httptest.NewServer(s.routes())
	t.Cleanup(server.Close)
	return server, s
}

// testManager holds an in-memory store.
func testManager(t *testing.T, cfg *Config) *Manager {
	t.Helper()
	store, err := OpenStore(context.Background(), "file::memory:", "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	return NewManager(cfg, store, quiet)
}

// call is one call to the bridge, with the bearer and, when contract is not
// empty, the Bridge-Contract header.
func call(t *testing.T, server *httptest.Server, method, path, bearer, contract string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(method, server.URL+path, strings.NewReader(`{}`))
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	if contract != "" {
		req.Header.Set(contractHeader, contract)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

type refusal struct {
	Code       string
	Capability string
	Supported  []string
}

func refusalOf(t *testing.T, resp *http.Response, data []byte) refusal {
	t.Helper()
	var r refusal
	if err := json.Unmarshal(data, &r); err != nil || resp.Header.Get("Content-Type") != "application/json" {
		t.Fatalf("%d %q: not a JSON refusal (%v)", resp.StatusCode, data, err)
	}
	return r
}

// documentedCapabilities is the Telegram declaration API.md shows under
// GET /capabilities: the JSON block there whose platform is telegram.
func documentedCapabilities(t *testing.T) map[string]any {
	t.Helper()
	doc, err := os.ReadFile("API.md")
	if err != nil {
		t.Fatal(err)
	}
	_, section, ok := strings.Cut(string(doc), "\n### GET /capabilities\n")
	if !ok {
		t.Fatal("API.md has no GET /capabilities section")
	}
	section, _, _ = strings.Cut(section, "\n### ")
	for _, block := range strings.Split(section, "```json\n")[1:] {
		block, _, _ = strings.Cut(block, "```")
		var declared map[string]any
		if err := json.Unmarshal([]byte(block), &declared); err != nil {
			t.Fatalf("a capabilities block of API.md does not parse: %v\n%s", err, block)
		}
		if declared["platform"] == "telegram" {
			return declared
		}
	}
	t.Fatal("API.md shows no Telegram capabilities")
	return nil
}

// GET /capabilities is API.md's Telegram declaration, key by key and value by value,
// on a bridge whose operator took no default away (import is the operator's to
// enable), and the contract it names is the one every response's header names.
// Catches a capability declared in the code and not in the document a consumer
// reads, or in the document and not served.
func TestCapabilitiesAreAPIMdsTelegramDeclaration(t *testing.T) {
	server, _ := testServer(t, false)
	resp, data := call(t, server, http.MethodGet, "/capabilities", "t", "")
	var served map[string]any
	if err := json.Unmarshal(data, &served); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("capabilities: %d %s", resp.StatusCode, data)
	}
	if served["contract"] != resp.Header.Get(contractHeader) {
		t.Errorf("declares contract %v under the header %q", served["contract"], resp.Header.Get(contractHeader))
	}
	documented := documentedCapabilities(t)
	for _, declared := range []map[string]any{served, documented} {
		if bridge, _ := declared["bridge"].(string); !strings.HasPrefix(bridge, "open-bsp-gotd/") {
			t.Errorf("bridge is %q", declared["bridge"])
		}
		delete(declared, "bridge")
	}
	for key, value := range served {
		if want, ok := documented[key]; !ok {
			t.Errorf("%s is served and not in API.md: %v", key, value)
		} else if !reflect.DeepEqual(value, want) {
			t.Errorf("%s is served as %v, API.md shows %v", key, value, want)
		}
	}
	for key := range documented {
		if _, ok := served[key]; !ok {
			t.Errorf("%s is in API.md and not served", key)
		}
	}
}

// The feeds the bridge declares are the lists a batch has, each by the name it goes by
// there. Catches a feed added to the batch that no consumer is told of.
func TestTheFeedsDeclaredAreABatchs(t *testing.T) {
	server, _ := testServer(t, false)
	_, data := call(t, server, http.MethodGet, "/capabilities", "t", "")
	var declared struct{ Feeds []string }
	if err := json.Unmarshal(data, &declared); err != nil {
		t.Fatal(err)
	}
	var feeds []string
	for _, field := range reflect.VisibleFields(reflect.TypeFor[WebhookBatch]()) {
		if field.Type.Kind() == reflect.Slice {
			name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
			feeds = append(feeds, name)
		}
	}
	if !reflect.DeepEqual(declared.Feeds, feeds) {
		t.Errorf("the bridge declares %v, and a batch has %v", declared.Feeds, feeds)
	}
}

// A request naming a major the bridge does not serve, contract 1 included, is
// refused before anything reads it, saying which it serves; any minor of
// contract 2 is served. Every answer says the contract served.
func TestARequestForAnotherContractIsRefused(t *testing.T) {
	server, _ := testServer(t, false)
	for _, asked := range []string{"1", "1.0", "3"} {
		resp, data := call(t, server, http.MethodGet, "/capabilities", "t", asked)
		if r := refusalOf(t, resp, data); resp.StatusCode != http.StatusBadRequest ||
			r.Code != "contract_unsupported" || strings.Join(r.Supported, ",") != "2" {
			t.Errorf("contract %s: %d %s", asked, resp.StatusCode, data)
		}
		if resp.Header.Get(contractHeader) != contractServed {
			t.Errorf("contract %s: the refusal says %q", asked, resp.Header.Get(contractHeader))
		}
	}
	for _, asked := range []string{"2", "2.0", "2.1", "2.9"} {
		if resp, data := call(t, server, http.MethodGet, "/capabilities", "t", asked); resp.StatusCode != http.StatusOK {
			t.Errorf("contract %s: %d %s", asked, resp.StatusCode, data)
		}
	}
}

// A bearer missing, or one letter longer than BRIDGE_TOKEN, is a JSON 401 on
// every route, before the route says anything of itself.
func TestAWrongBearerIsRefused(t *testing.T) {
	server, _ := testServer(t, false)
	for _, route := range []struct{ method, path string }{
		{http.MethodGet, "/capabilities"},
		{http.MethodPost, "/sessions"},
		{http.MethodGet, "/sessions/5491155550100@acme"},
		{http.MethodPost, "/sessions/5491155550100@acme/pull"},
		{http.MethodPost, "/sessions/pending/4be0a1c39f2d7e18"},
	} {
		for _, bearer := range []string{"", "tt"} {
			resp, data := call(t, server, route.method, route.path, bearer, "")
			if r := refusalOf(t, resp, data); resp.StatusCode != http.StatusUnauthorized || r.Code != "unauthorized" {
				t.Errorf("%s %s, bearer %q: %d %s", route.method, route.path, bearer, resp.StatusCode, data)
			}
		}
	}
}

// Until the process holds the store, every call answers 503 standby, even
// /capabilities: another process may be running the sessions. Once it holds
// the store, the same call is served.
func TestAProcessServesOnlyOnceItHoldsTheStore(t *testing.T) {
	server, s := testServer(t, true)
	resp, data := call(t, server, http.MethodGet, "/capabilities", "t", "")
	if r := refusalOf(t, resp, data); resp.StatusCode != http.StatusServiceUnavailable || r.Code != "standby" {
		t.Errorf("in standby: %d %s", resp.StatusCode, data)
	}
	s.hold(testManager(t, s.cfg))
	if resp, data := call(t, server, http.MethodGet, "/capabilities", "t", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("held: %d %s", resp.StatusCode, data)
	}
}

// A body is read to a limit, whatever it is of. Catches a process killed by one call.
func TestABodyTooLargeIsRefused(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	large := strings.Repeat(" ", BODY_MAX) + "{}"
	for _, call := range [][2]string{
		{"POST", "/sessions"}, {"POST", "/sessions/import"}, {"PATCH", "/sessions/" + testKey.String()},
		{"PUT", "/sessions/" + testKey.String() + "/filter"}, {"POST", "/sessions/" + testKey.String() + "/pull"},
		{"POST", "/sessions/" + testKey.String() + "/dispatch"},
	} {
		if resp, raw := b.request(call[0], call[1], large); resp.StatusCode != http.StatusRequestEntityTooLarge || !strings.Contains(string(raw), "too_large") {
			t.Errorf("%s %s answers %d %s", call[0], call[1], resp.StatusCode, raw)
		}
	}
}

// A route the bridge does not have, or has for another method, is refused as any call
// is: behind the bearer, in JSON. Catches a client that decodes every answer and fails
// on a page of text.
func TestAnUnknownRouteIsRefusedInJSON(t *testing.T) {
	server, _ := testServer(t, false)
	for _, tc := range []struct {
		method, path, bearer, code, allow string
		status                            int
	}{
		{"GET", "/nothing", "t", "not_found", "", 404},
		{"GET", "/sessions/1@acme/nothing", "t", "not_found", "", 404},
		{"GET", "/sessions/1@acme/dispatch", "t", "method_not_allowed", "POST", 405},
		{"PUT", "/capabilities", "t", "method_not_allowed", "GET, HEAD", 405},
		{"GET", "/nothing", "", "unauthorized", "", 401},
	} {
		resp, data := call(t, server, tc.method, tc.path, tc.bearer, "")
		if said := refusalOf(t, resp, data); resp.StatusCode != tc.status || said.Code != tc.code || resp.Header.Get("Allow") != tc.allow {
			t.Errorf("%s %s answers %d %s, and allows %q", tc.method, tc.path, resp.StatusCode, data, resp.Header.Get("Allow"))
		}
		if resp.Header.Get(contractHeader) == "" {
			t.Errorf("%s %s names no contract", tc.method, tc.path)
		}
	}
}
