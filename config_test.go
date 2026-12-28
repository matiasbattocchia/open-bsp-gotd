package main

import (
	"maps"
	"reflect"
	"testing"
)

// operatorSets is the environment of an operator who sets what the bridge requires and
// more, whose empty values are as good as unset.
func operatorSets(t *testing.T, more map[string]string) {
	t.Helper()
	env := map[string]string{
		"DATABASE_URL": "file:gotd.db", "BRIDGE_TOKEN": "t", "TELEGRAM_APP_ID": "12345",
		"TELEGRAM_APP_HASH": "0123456789abcdef0123456789abcdef",
		"LISTEN_ADDR":       "", "PORT": "", "WINDOW_HOURS": "", "WINDOW_MAX_HOURS": "", "SEALER": "",
	}
	maps.Copy(env, more)
	for name, value := range env {
		t.Setenv(name, value)
	}
}

// The bridge stops at start without what every session needs: its store, its
// bearer, and the operator's Telegram application.
func TestConfigRequiresStoreTokenAndApplication(t *testing.T) {
	operatorSets(t, nil)
	cfg, err := ConfigFromEnv()
	if err != nil {
		t.Fatalf("full: %v", err)
	}
	if cfg.AppID != 12345 || cfg.ListenAddr != "127.0.0.1:8082" || cfg.WindowHours != 12 || cfg.WindowMaxHours != 168 {
		t.Errorf("defaults: %+v", cfg)
	}
	for _, missing := range []string{"DATABASE_URL", "BRIDGE_TOKEN", "TELEGRAM_APP_ID", "TELEGRAM_APP_HASH"} {
		operatorSets(t, map[string]string{missing: ""})
		if _, err := ConfigFromEnv(); err == nil {
			t.Errorf("without %s the bridge started", missing)
		}
	}
}

// A setting that v0.1.0 had and this version does not changes nothing for an operator who
// still sets it, whatever it says. Catches one that stops the bridge at start.
func TestASettingThatIsGoneChangesNothing(t *testing.T) {
	operatorSets(t, nil)
	without, err := ConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	for name, value := range map[string]string{"ALLOW_IMPORT": "1", "TELEGRAM_TEST_DC": "none"} {
		operatorSets(t, map[string]string{name: value})
		if with, err := ConfigFromEnv(); err != nil || !reflect.DeepEqual(with, without) {
			t.Errorf("with %s the bridge runs on %+v (%v), not on %+v", name, with, err, without)
		}
	}
}

// An application's number is a positive whole number and its hash 32 hex
// digits; anything else, a hash pasted with a typo above all, stops the bridge
// at start rather than at the first pairing.
func TestTelegramApp(t *testing.T) {
	if id, hash, err := telegramApp("2040", "0123456789abcdef0123456789abcdef"); err != nil || id != 2040 || hash == "" {
		t.Errorf("valid: %d %q %v", id, hash, err)
	}
	for _, tc := range [][2]string{
		{"0", "0123456789abcdef0123456789abcdef"},
		{"-1", "0123456789abcdef0123456789abcdef"},
		{"app", "0123456789abcdef0123456789abcdef"},
		{"2040", "0123456789abcdef0123456789abcde"},
		{"2040", "0123456789ABCDEF0123456789ABCDEF"},
		{"2040", "0123456789abcdef0123456789abcdeg"},
	} {
		if _, _, err := telegramApp(tc[0], tc[1]); err == nil {
			t.Errorf("%q %q should be refused", tc[0], tc[1])
		}
	}
}

// A session's window defaults to WINDOW_HOURS, and may be asked up to
// WINDOW_MAX_HOURS; a default longer than the most, or a value that is no count
// of hours, stops the bridge at start.
func TestWindowHours(t *testing.T) {
	if def, most, err := windowHours("", ""); err != nil || def != 12 || most != 168 {
		t.Errorf("unset: %d %d %v", def, most, err)
	}
	if def, most, err := windowHours("200", ""); err != nil || def != 200 || most != 200 {
		t.Errorf("a default past a week: %d %d %v", def, most, err)
	}
	for _, tc := range [][2]string{{"0", ""}, {"", "-1"}, {"x", ""}, {"72", "24"}} {
		if _, _, err := windowHours(tc[0], tc[1]); err == nil {
			t.Errorf("%q %q should be refused", tc[0], tc[1])
		}
	}
}
