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
	s := NewServer(&Config{BridgeToken: "t"}, quiet)
	if !standby {
		store, err := OpenStore(context.Background(), "file::memory:", "", nil, quiet)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })
		s.hold(store)
	}
	server := httptest.NewServer(s.routes())
	t.Cleanup(server.Close)
	return server, s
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

// Every key GET /capabilities serves is API.md's Telegram declaration's, with
// its value, and the contract it names is the one every response's header
// names. The declaration grows with the bridge, so a key API.md shows may be
// missing (unsupported, until it is served), but none may disagree. Catches a
// capability declared in the code and not in the document a consumer reads, or
// declared differently.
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
}

// Each route of API.md answers: /capabilities its declaration, every other one
// 501 in JSON naming the capability that will declare it, never a 404, which
// keeps its meaning of an unknown session. A release (DELETE ?logout=false)
// names sessions.release, not the logout it would otherwise be taken for.
func TestEveryRouteOfAPIMdAnswersOr501s(t *testing.T) {
	server, _ := testServer(t, false)
	s := "/sessions/5491155550100@acme"
	for _, route := range []struct{ method, path, capability string }{
		{http.MethodPost, "/sessions", "pairing"},
		{http.MethodGet, "/sessions?owner=acme", "sessions"},
		{http.MethodPost, "/sessions/import", "sessions.import"},
		{http.MethodGet, "/sessions/pending/4be0a1c39f2d7e18", "pairing"},
		{http.MethodPost, "/sessions/pending/4be0a1c39f2d7e18", "pairing.steps"},
		{http.MethodGet, s, "sessions"},
		{http.MethodPatch, s, "window"},
		{http.MethodDelete, s, "sessions"},
		{http.MethodDelete, s + "?logout=false", "sessions.release"},
		{http.MethodPost, s + "/start", "sessions.import"},
		{http.MethodPost, s + "/pull", "delivery"},
		{http.MethodGet, s + "/media/0123456789abcdef", "media"},
		{http.MethodGet, s + "/filter", "filter"},
		{http.MethodPut, s + "/filter", "filter"},
		{http.MethodPost, s + "/dispatch", "dispatch"},
		{http.MethodGet, s + "/people/self", "people"},
		{http.MethodGet, s + "/people/@ana/picture", "people"},
		{http.MethodGet, s + "/contacts?q=ana", "people"},
		{http.MethodGet, s + "/chats", "chats.list"},
		{http.MethodPost, s + "/chats", "chats"},
		{http.MethodPost, s + "/chats/join", "chats.join"},
		{http.MethodGet, s + "/chats/-4123456789", "chats"},
		{http.MethodPatch, s + "/chats/-4123456789", "chats"},
		{http.MethodDelete, s + "/chats/-4123456789", "chats"},
		{http.MethodGet, s + "/chats/-4123456789/members", "members"},
		{http.MethodPost, s + "/chats/-4123456789/members", "members"},
		{http.MethodDelete, s + "/chats/-4123456789/members", "members"},
		{http.MethodGet, s + "/chats/-1001234567890/messages?since=2026-12-01T00:00:00Z", "history.read"},
		{http.MethodPost, s + "/chats/-1001234567890/history", "history.request"},
	} {
		resp, data := call(t, server, route.method, route.path, "t", "")
		if resp.StatusCode != http.StatusNotImplemented {
			t.Errorf("%s %s: %d %s, want 501", route.method, route.path, resp.StatusCode, data)
			continue
		}
		if r := refusalOf(t, resp, data); r.Code != "unsupported" || r.Capability != route.capability {
			t.Errorf("%s %s: %s, want unsupported %s", route.method, route.path, data, route.capability)
		}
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
	store, err := OpenStore(context.Background(), "file::memory:", "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	s.hold(store)
	if resp, data := call(t, server, http.MethodGet, "/capabilities", "t", ""); resp.StatusCode != http.StatusOK {
		t.Errorf("held: %d %s", resp.StatusCode, data)
	}
}
