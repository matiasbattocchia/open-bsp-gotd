package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
)

// A code is a key: whoever reads the login code Telegram sends an account signs in to it.
// Telegram sends them as ordinary messages, in chats kept for it, so a chat where Telegram
// hands out codes never leaves the bridge. No rule opens one, and no setting does (API.md,
// Chats that hand out codes).
//
// That is asked where every chat passes: as an item is judged (judge), as a consumer names a
// chat or a person (resolve) or a message to forward or to answer (leaves), as the chats and
// the contacts are listed (everyChat, contactsOf), as a gap names chats (loss.chat), and, at
// each start, of what an earlier version left in the store (dropCodes).

// codeChats are those chats, as Telegram's own clients have them:
//
//   - 777000, "Telegram", which sends the account's login codes: TDLib's
//     UserManager::get_service_notifications_user_id, the one chat its
//     MessagesManager::extract_authentication_codes reads them in; Telegram Desktop's
//     PeerData::kServiceNotificationsId; Android's UserObject.isService, whose
//     MessageObject.spoilLoginCode covers them.
//   - 333000, the same and older: Telegram Desktop's PeerData::isNotificationsUser and
//     Android's isService have it beside 777000.
//   - 42777, which Android's isService has beside both. To the others it is 777000's phone
//     number alone.
//   - 489000, "Verification Codes", where other services' codes come: TDLib's
//     UserManager::get_verification_codes_bot_user_id, Telegram Desktop's
//     PeerData::isVerifyCodes, Android's UserObject.VERIFY.
//
// "Replies" (1271266957), which they set apart as well, carries none. Android's
// UserObject.OAUTH (489001) is no chat: a login another device asks for comes as a push of
// the phone's, of which that app makes a notification under this id, and TDLib an
// updateNewOauthRequest.
var codeChats = []string{"777000", "333000", "42777", "489000"}

func handsOutCodes(chat string) bool { return slices.Contains(codeChats, chat) }

// codesKept refuses whoever names such a chat, as they wrote it, or a message of one: to a
// consumer it is one the account never met.
type codesKept string

func (named codesKept) Error() string {
	return string(named) + ": Telegram hands out codes there, and nothing of it leaves the bridge"
}

func (codesKept) Is(target error) bool { return target == errUnknownPeer }

// leaves refuses to make a message of one that is of such a chat: its forward, or an answer
// that quotes it. A message in a direct chat or a basic group is a number of the account's
// own, by which Telegram may find it whatever chat its id names, so the chat the bridge heard
// it in counts as well.
func (o *sending) leaves(ctx context.Context, at messageKey) error {
	heard := ""
	if !strings.HasPrefix(at.chat, "-100") {
		var err error
		if heard, err = o.m.store.chatOf(ctx, o.session.key().String(), at.id); err != nil {
			return err
		}
	}
	if handsOutCodes(at.chat) || handsOutCodes(heard) {
		return codesKept(o.session.messageID(at.chat, at.id))
	}
	return nil
}

// dropCodes takes such chats out of what a version that let them pass, any before v0.2.1,
// left for its consumers: their lines in the streams, and their media. Each start does, since
// such a version may have had the store again. What is held (held.go) is of groups and
// channels alone, and is judged as it is let go.
func (s *Store) dropCodes(ctx context.Context) error {
	lines := 0
	if err := s.write(ctx, func(tx *sql.Tx) error {
		for _, chat := range codeChats {
			dropped, err := dropLines(ctx, tx, chat)
			if err != nil {
				return err
			}
			lines += dropped
			if _, err := tx.ExecContext(ctx, `
				delete from bridge_stream_media where source like $1 or source like $2`,
				`%"chat":"`+chat+`"%`, `%"peer":"`+chat+`"%`); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("drop what is owed of the chats where codes are handed out: %w", err)
	}
	if lines > 0 {
		s.log.Info("what was owed of the chats where Telegram hands out codes is dropped", "lines", lines)
	}
	return nil
}

// dropLines takes a chat's lines out of the items that name it, and answers how many. An item
// left with no line goes; any other keeps its place.
func dropLines(ctx context.Context, tx *sql.Tx, chat string) (dropped int, err error) {
	type item struct {
		id            int64
		kind, payload string
	}
	rows, err := tx.QueryContext(ctx, `select id, kind, payload from bridge_stream where payload like $1`, `%"`+chat+`"%`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var naming []item
	for rows.Next() {
		var one item
		if err := rows.Scan(&one.id, &one.kind, &one.payload); err != nil {
			return 0, err
		}
		naming = append(naming, one)
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	rows.Close()
	for _, one := range naming {
		left, lines := withoutCodes(one.kind, []byte(one.payload))
		switch {
		case lines == 0:
			continue
		case left == nil:
			_, err = tx.ExecContext(ctx, `delete from bridge_stream where id = $1`, one.id)
		default:
			_, err = tx.ExecContext(ctx, `update bridge_stream set payload = $2 where id = $1`, one.id, string(left))
		}
		if err != nil {
			return 0, err
		}
		dropped += lines
	}
	return dropped, nil
}

// withoutCodes is an item of the stream without its lines of such chats, nil when it had no
// other, and how many they were. A gap goes on saying what it lost, and names them no more.
func withoutCodes(kind string, payload []byte) (left []byte, dropped int) {
	if kind == itemEvent {
		var word SessionEvent
		if json.Unmarshal(payload, &word) != nil || word.Event != "gap" {
			return payload, 0
		}
		chats, _ := word.Extra["chats"].([]any)
		named := len(chats)
		chats = slices.DeleteFunc(chats, func(chat any) bool { return handsOutCodes(stringOf(chat)) })
		if len(chats) == named {
			return payload, 0
		}
		word.Extra["chats"] = chats
		return encoded(word), named - len(chats)
	}
	// feed by feed, so that every other line stays as it was written
	var batch map[string]json.RawMessage
	if json.Unmarshal(payload, &batch) != nil {
		return payload, 0
	}
	others := 0
	for feed, raw := range batch {
		var lines []json.RawMessage
		if json.Unmarshal(raw, &lines) != nil {
			continue // what the batch says of itself
		}
		kept := slices.DeleteFunc(slices.Clone(lines), func(line json.RawMessage) bool {
			var of struct {
				Chat    string `json:"conversation_address"`
				Address string `json:"address"` // of the rooms, the contacts and the chats seen
			}
			return json.Unmarshal(line, &of) == nil && (handsOutCodes(of.Chat) || handsOutCodes(of.Address))
		})
		others += len(kept)
		dropped += len(lines) - len(kept)
		if len(kept) == 0 {
			delete(batch, feed)
		} else {
			batch[feed] = encoded(kept)
		}
	}
	if others == 0 && dropped > 0 {
		return nil, dropped
	}
	return encoded(batch), dropped
}
