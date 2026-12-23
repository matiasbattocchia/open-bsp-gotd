package main

// Media are fetched lazily (API.md, Media): an item's file part names a row of
// bridge_stream_media, which keeps where Telegram holds the bytes, and the bridge
// downloads them when the consumer asks.

// mediumSource is where a medium's bytes are: Telegram's own reference to the
// file, and where the bridge met it, which is what a new reference is asked by
// once Telegram lets the first expire.
type mediumSource struct {
	// document, photo or profile.
	Kind string `json:"kind"`
	// The file, by Telegram's id, the hash that lets this account ask for it, and
	// its reference, which Telegram lets expire.
	ID            int64  `json:"id"`
	AccessHash    int64  `json:"access_hash,omitempty"`
	FileReference []byte `json:"file_reference,omitempty"`
	DC            int    `json:"dc,omitempty"`
	// Which of a photo's sizes.
	Size string `json:"size,omitempty"`
	// The message that carries it.
	Chat    string `json:"chat,omitempty"`
	Message int    `json:"message,omitempty"`
	// The person or the chat a profile photo is of, and whether its large size is
	// the one.
	Peer string `json:"peer,omitempty"`
	Big  bool   `json:"big,omitempty"`
}
