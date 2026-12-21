package mapping

import "testing"

// The addresses API.md shows are each kind's, and read back as written.
func TestChatAddressesAreTelegramsMarkedIDs(t *testing.T) {
	for _, tc := range []struct {
		kind    PeerKind
		id      int64
		address string
	}{
		{User, 777000111, "777000111"},
		{Chat, 4123456789, "-4123456789"},
		{Channel, 1234567890, "-1001234567890"},
		{Channel, 1, "-1000000000001"},
		{Chat, 1, "-1"},
	} {
		if got := ChatAddress(tc.kind, tc.id); got != tc.address {
			t.Errorf("%v %d: %q, want %q", tc.kind, tc.id, got, tc.address)
		}
		kind, id, err := ParseChatAddress(tc.address)
		if err != nil || kind != tc.kind || id != tc.id {
			t.Errorf("%q: %v %d %v, want %v %d", tc.address, kind, id, err, tc.kind, tc.id)
		}
	}
}

// One chat has one address: any other spelling of a number, or a number no
// kind writes, is refused rather than read as some chat. Catches two spellings
// of one chat reaching a filter or a key as two chats.
func TestOnlyTheOneSpellingIsAnAddress(t *testing.T) {
	for _, address := range []string{
		"", "0", "+777000111", "0777000111", " 777000111", "777000111 ", "-0",
		"-1000000000000", "-2000000000000", "abc", "-100abc", "1e9",
	} {
		if kind, id, err := ParseChatAddress(address); err == nil {
			t.Errorf("%q read as %v %d", address, kind, id)
		}
	}
	for _, tc := range []struct {
		kind PeerKind
		id   int64
	}{{User, 0}, {Chat, -5}, {Chat, 1_000_000_000_000}, {Channel, 1_000_000_000_000}, {0, 5}} {
		if got := ChatAddress(tc.kind, tc.id); got != "" {
			t.Errorf("%v %d: %q, want none", tc.kind, tc.id, got)
		}
	}
}
