package mapping

import (
	"fmt"
	"strconv"
)

// PeerKind is which of Telegram's three kinds of peer a chat is: a user (a
// person, a bot, the account itself), a basic group, or a channel, which
// numbers messages per chat; the groups Telegram moves to a new id are
// channels too.
type PeerKind int

const (
	User PeerKind = iota + 1
	Chat
	Channel
)

func (k PeerKind) String() string {
	switch k {
	case User:
		return "user"
	case Chat:
		return "chat"
	case Channel:
		return "channel"
	}
	return fmt.Sprintf("PeerKind(%d)", int(k))
}

// channelBase is what a channel's id is set below in its address: the "-100"
// that prefixes every channel's id written out, as Telegram's own clients and
// its Bot API write it.
const channelBase = 1_000_000_000_000

// ChatAddress is a chat's address on the wire (API.md, chat references): a
// user's id as it is, a basic group's negated, a channel's below -100 and
// its id. It answers "" for a kind it does not know or an id that is not
// positive.
func ChatAddress(kind PeerKind, id int64) string {
	if id <= 0 {
		return ""
	}
	switch kind {
	case User:
		return strconv.FormatInt(id, 10)
	case Chat:
		if id >= channelBase {
			return ""
		}
		return strconv.FormatInt(-id, 10)
	case Channel:
		if id >= channelBase {
			return ""
		}
		return strconv.FormatInt(-channelBase-id, 10)
	}
	return ""
}

// ParseChatAddress reads a chat's address back into its kind and Telegram's
// id. Only the spelling ChatAddress writes is read: no sign on a user, no
// padding, no spaces, so one chat has one address.
func ParseChatAddress(address string) (PeerKind, int64, error) {
	n, err := strconv.ParseInt(address, 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != address || n == 0 {
		return 0, 0, fmt.Errorf("%q is no chat address", address)
	}
	switch {
	case n > 0:
		return User, n, nil
	case n > -channelBase:
		return Chat, -n, nil
	case n < -channelBase && n > -2*channelBase:
		return Channel, -n - channelBase, nil
	}
	return 0, 0, fmt.Errorf("%q is no chat address", address)
}
