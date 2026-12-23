package main

import (
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strconv"
)

// Config is read once from the environment; all durable state lives in the
// store DATABASE_URL points at.
type Config struct {
	// Database DSN; the engine follows the scheme.
	//
	//	postgres://…  the bridge's tables live in the `gotd` schema; a
	//	              search_path option is appended if the DSN has none.
	//	file:… │ sqlite:…
	//	              embedded SQLite, no server to run. Put it on a persistent
	//	              volume: it IS the sessions.
	DatabaseURL string
	// The receiver of every push session whose pairing names none (OPENBSP_URL), "" for
	// a bridge whose pairings each name theirs.
	OpenBSPURL string
	// Shared bearer token, both ways: every call to the bridge carries it, and the
	// bridge's posts to a push session's receiver do.
	BridgeToken string
	// HTTP listen address: host:port, or unix:<path> for a socket the bridge's
	// own user alone may open.
	ListenAddr string
	// EXIT_WITH_STDIN set: the bridge exits when its stdin closes, so a parent
	// holding the other end takes the bridge with it when it goes.
	ExitWithStdin bool
	// The Telegram application every session runs as (my.telegram.org): the
	// operator's own, never shipped with the bridge.
	AppID   int
	AppHash string
	// How the account's list of sessions shows the bridge (DEVICE_NAME).
	DeviceName string
	// TELEGRAM_TEST_DC set: every session runs on Telegram's test servers, dialled
	// first at this data center, 1 to 3. 0 is Telegram itself.
	TestDC int
	// The delivery window of a session that asks none (WINDOW_HOURS), and the
	// longest one a session may ask (WINDOW_MAX_HOURS), in hours.
	WindowHours    int
	WindowMaxHours int
	// ALLOW_IMPORT set: POST /sessions/import takes sessions moved from
	// another holder (API.md, Moving a session). Off, it answers 403.
	AllowImport bool
	// What seals each session's keys (SEALER, sealer.go).
	Sealer SealerConfig
}

// DEFAULT_DEVICE_NAME is what an account's list of sessions calls the bridge.
const DEFAULT_DEVICE_NAME = "OpenBSP"

// DEFAULT_WINDOW_HOURS is the window a session has when neither it nor
// WINDOW_HOURS names one; DEFAULT_WINDOW_MAX_HOURS the most a session may ask
// when WINDOW_MAX_HOURS says nothing: a week, which a pull session pays for in
// disk with its unread items.
const (
	DEFAULT_WINDOW_HOURS     = 12
	DEFAULT_WINDOW_MAX_HOURS = 168
)

// appHashPattern is an application's hash as my.telegram.org hands it out.
var appHashPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func ConfigFromEnv() (*Config, error) {
	cfg := &Config{
		DatabaseURL:   os.Getenv("DATABASE_URL"),
		OpenBSPURL:    os.Getenv("OPENBSP_URL"),
		BridgeToken:   os.Getenv("BRIDGE_TOKEN"),
		ListenAddr:    os.Getenv("LISTEN_ADDR"),
		ExitWithStdin: os.Getenv("EXIT_WITH_STDIN") != "",
		AllowImport:   os.Getenv("ALLOW_IMPORT") != "",
		DeviceName:    os.Getenv("DEVICE_NAME"),
	}
	if cfg.DeviceName == "" {
		cfg.DeviceName = DEFAULT_DEVICE_NAME
	}
	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	if cfg.BridgeToken == "" {
		return nil, fmt.Errorf("BRIDGE_TOKEN is required")
	}
	if cfg.OpenBSPURL != "" && !isReceiver(cfg.OpenBSPURL) {
		return nil, fmt.Errorf("OPENBSP_URL must be an absolute http(s) URL (got %q)", cfg.OpenBSPURL)
	}
	var err error
	if cfg.AppID, cfg.AppHash, err = telegramApp(os.Getenv("TELEGRAM_APP_ID"), os.Getenv("TELEGRAM_APP_HASH")); err != nil {
		return nil, err
	}
	if cfg.TestDC, err = testDC(os.Getenv("TELEGRAM_TEST_DC")); err != nil {
		return nil, err
	}
	if cfg.WindowHours, cfg.WindowMaxHours, err = windowHours(
		os.Getenv("WINDOW_HOURS"), os.Getenv("WINDOW_MAX_HOURS"),
	); err != nil {
		return nil, err
	}
	if cfg.Sealer, err = sealerConfigFromEnv(); err != nil {
		return nil, err
	}
	if cfg.ListenAddr == "" {
		// PaaS convention (Zeabur, Heroku, …): the platform announces the port
		// it routes traffic to in PORT.
		if port := os.Getenv("PORT"); port != "" {
			cfg.ListenAddr = ":" + port
		} else {
			// loopback only: the bearer token authenticates callers, it does
			// not do a LAN perimeter's duty. LISTEN_ADDR widens it deliberately.
			cfg.ListenAddr = "127.0.0.1:8082"
		}
	}
	return cfg, nil
}

// isReceiver answers whether a push session's items can be posted under raw.
func isReceiver(raw string) bool {
	at, err := url.Parse(raw)
	return err == nil && (at.Scheme == "http" || at.Scheme == "https") && at.Host != ""
}

// telegramApp reads TELEGRAM_APP_ID and TELEGRAM_APP_HASH: the application's
// number and its 32 hex digits, both required.
func telegramApp(rawID, hash string) (int, string, error) {
	if rawID == "" || hash == "" {
		return 0, "", fmt.Errorf("TELEGRAM_APP_ID and TELEGRAM_APP_HASH are required: the operator's application, from my.telegram.org")
	}
	id, err := strconv.Atoi(rawID)
	if err != nil || id < 1 {
		return 0, "", fmt.Errorf("TELEGRAM_APP_ID must be the application's number (got %q)", rawID)
	}
	if !appHashPattern.MatchString(hash) {
		return 0, "", fmt.Errorf("TELEGRAM_APP_HASH must be the application's 32 hex digits")
	}
	return id, hash, nil
}

// testDC reads TELEGRAM_TEST_DC: one of the test servers' three data centers, or
// none.
func testDC(raw string) (int, error) {
	if raw == "" {
		return 0, nil
	}
	dc, err := strconv.Atoi(raw)
	if err != nil || dc < 1 || dc > 3 {
		return 0, fmt.Errorf("TELEGRAM_TEST_DC must be 1, 2 or 3 (got %q)", raw)
	}
	return dc, nil
}

// windowHours reads WINDOW_HOURS and WINDOW_MAX_HOURS: whole numbers of hours,
// at least one, the default no longer than the most a session may ask, each its
// DEFAULT_ when unset.
func windowHours(rawDefault, rawMax string) (int, int, error) {
	read := func(name, raw string, fallback int) (int, error) {
		if raw == "" {
			return fallback, nil
		}
		hours, err := strconv.Atoi(raw)
		if err != nil || hours < 1 {
			return 0, fmt.Errorf("%s must be a whole number of hours, 1 or more (got %q)", name, raw)
		}
		return hours, nil
	}
	def, err := read("WINDOW_HOURS", rawDefault, DEFAULT_WINDOW_HOURS)
	if err != nil {
		return 0, 0, err
	}
	most, err := read("WINDOW_MAX_HOURS", rawMax, max(DEFAULT_WINDOW_MAX_HOURS, def))
	if err != nil {
		return 0, 0, err
	}
	if def > most {
		return 0, 0, fmt.Errorf("WINDOW_HOURS (%d) is longer than WINDOW_MAX_HOURS (%d)", def, most)
	}
	return def, most, nil
}
