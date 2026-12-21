// Package mapping is how open-bsp-gotd turns Telegram into bridge contract
// items: the chat addresses API.md and CONTRACT.md spell, and, as the bridge
// grows, the items each update becomes and the keys that name them.
//
// It is a module of its own, apart from the bridge's, so that a consumer that
// also holds Telegram sessions itself can build the same addresses, items and
// keys as the bridge does without taking the bridge's dependencies: it requires
// only what it uses, at the oldest Go and gotd it builds with.
//
// Nothing here reads the network, a clock or a store: the same input gives the
// same output in every process that imports it.
package mapping
