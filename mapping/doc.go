// Package mapping is how open-bsp-gotd names what Telegram brings: the chat
// addresses API.md and CONTRACT.md spell (ChatAddress), and the key a basic
// group's message has for every account in the group alike (GroupMessage).
//
// It is a module of its own, apart from the bridge's, so that a consumer that
// also holds Telegram sessions itself builds the same addresses and keys as one
// that reads them through the bridge, without taking the bridge's dependencies:
// it requires only what it uses, at the oldest Go it builds with.
//
// Nothing here reads the network, a clock or a store: the same input gives the
// same output in every process that imports it.
package mapping
