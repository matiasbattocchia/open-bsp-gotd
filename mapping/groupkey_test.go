package mapping

import (
	"testing"
	"time"
)

// The keys of messages of each kind, as every account in the group makes them,
// written out: a consumer keeps them, and matches the next against them. Catches a
// change of the formula, which would make every message kept a new one.
func TestAGroupKeyNeverChanges(t *testing.T) {
	at := time.Date(2026, 12, 17, 8, 0, 0, 999, time.FixedZone("", 3600*3)).Add(5 * time.Hour)
	if at.Unix() != 1797501600 {
		t.Fatalf("the second is %d", at.Unix())
	}
	for _, tc := range []struct {
		name string
		GroupMessage
		key string
	}{
		{"a text", GroupMessage{Text: "hello"}, "-4001/5001@1797501600.2cf24dba"},
		{"any script", GroupMessage{Text: "héllo 👋"}, "-4001/5001@1797501600.241bff40"},
		{"an answer", GroupMessage{Text: "yes", Action: Reply}, "-4001/5001@1797501600~reply.8a798890"},
		{"a photo", GroupMessage{Text: "look", Files: []File{{MimeType: "image/jpeg"}}}, "-4001/5001@1797501600.74a0137f"},
		{"files", GroupMessage{Files: []File{{"plan.pdf", "application/pdf"}, {"b.txt", "text/plain"}}}, "-4001/5001@1797501600.2cfceee4"},
		{"a person's words", GroupMessage{Text: "news", Action: Forward, FromPerson: true, From: "5002"}, "-4001/5001@1797501600~forward.d00a71ee"},
		{"a hidden person's", GroupMessage{Text: "news", Action: Forward, FromPerson: true}, "-4001/5001@1797501600~forward.7784d653"},
		{"a channel's", GroupMessage{Text: "news", Action: Forward}, "-4001/5001@1797501600~forward.19fba0e9"},
		{"people added", GroupMessage{Action: Add, Members: []string{"5002", "5003"}}, "-4001/5001@1797501600~add.c4300278"},
		{"somebody taken out", GroupMessage{Action: Remove, Members: []string{"5002"}}, "-4001/5001@1797501600~remove.aeb819ab"},
	} {
		tc.Chat, tc.Sender, tc.At = "-4001", "5001", at
		if got := tc.GroupKey(); got != tc.key {
			t.Errorf("%s: %s, want %s", tc.name, got, tc.key)
		}
	}
	if got := (GroupMessage{Chat: "-4001", At: at}).GroupKey(); got != "-4001/@1797501600.e3b0c442" {
		t.Errorf("a message of nobody's: %s", got)
	}
}
