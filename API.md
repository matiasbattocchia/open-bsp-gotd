# Bridge contract 2

The HTTP contract a messaging bridge serves to its consumers. Two bridges serve
it: open-bsp-whatsmeow (WhatsApp, from v0.4.0) and open-bsp-gotd (Telegram,
from its first release). This document is the same in both repositories; what
differs between them is declared, never forked. Each bridge's `CONTRACT.md`
maps its platform onto the items below, row by row.

Contract 1 is what open-bsp-whatsmeow v0.3.0 serves. It stays, unchanged, for a
consumer that does not ask for contract 2 ([Contract 1](#contract-1)).

This copy is contract 2.5. What 2.1 adds to 2.0, which open-bsp-whatsmeow v0.4.0
serves, is listed in [Since 2.0](#since-20), what 2.2 adds to 2.1 in
[Since 2.1](#since-21), what 2.3 adds to 2.2 in [Since 2.2](#since-22), what 2.4
adds to 2.3 in [Since 2.3](#since-23), and what 2.5 adds to 2.4 in
[Since 2.4](#since-24).

## Principles

1. **The contract is the HTTP API.** A bridge never reads a consumer's
   database, and never calls a consumer except to deliver a push session's
   traffic. The consumer drives: it pairs, writes the filter, pulls, reads and
   sends. Anything the consumer wants kept in step with its own state, it
   writes to the bridge.
2. **One contract, capabilities for the differences.** Where a platform cannot
   do something, the bridge declares it in `GET /capabilities` and answers
   `501`. A consumer branches on capabilities, never on the platform's name.
3. **A bridge that cannot do one thing does the rest.** A session whose keys do
   not open, a missing rule, an unreachable platform: each degrades that one
   path and says so. None stops the bridge.

| Word | Meaning |
|---|---|
| owner | An opaque string the consumer names at pairing. A consumer such as a CRM passes its organization's id. |
| address | The account's id on its platform: its phone number on WhatsApp (digits, E.164 without the `+`), its user id on Telegram. |
| session | One paired account of one owner: owner plus address. |
| stream | What a session owes its consumer, oldest first. The consumer pulls it, or the bridge posts it. |
| chat | A conversation, by the platform's own reference (below). |
| item | One entry of a session's stream: a batch or a word. |
| batch | Traffic: `messages`, `statuses`, `contacts`, `rooms`, `edits`, `revokes`, `typing`, `chat_seen`. |
| word | A session's lifecycle event: `connected`, `gap`, … |

Chat references are each platform's native spelling:

| | WhatsApp | Telegram |
|---|---|---|
| Direct chat | phone digits, or `<lid>@lid` when no number is known | the user's id, `777000111` |
| The account's own chat | its address: its own number | its address: its own user id (Saved Messages) |
| Group | `<id>@g.us` | basic group `-4123456789` |
| Channel | `<id>@newsletter` (one the account runs) | `-1001234567890` |
| Broadcast list | `<id>@broadcast` | none |

A reference in a path is percent-encoded as one segment.

**`+<E.164>` is the spelling of a phone number that both bridges take,** wherever a
call names a person: a dispatch's `conversation_address`, a group's `members`, a path.
It is how a consumer writes to somebody it has no chat with yet. Digits alone are
WhatsApp's own reference and name a user's id on Telegram, so a consumer that has a
number, and no address the bridge gave it, writes the `+`. The answer to a send names
the chat's own reference, and items never carry the `+`.

## Versions and capabilities

### The header

Every response carries `Bridge-Contract`, the highest contract the bridge
serves, as `<major>.<minor>`: `2.5` for this document, `2.4` for a bridge that
serves all of it but what [Since 2.4](#since-24) adds, `2.3` for one that serves
neither that nor what [Since 2.3](#since-23) adds, `2.2` for one without what
[Since 2.2](#since-22) adds either, `2.1` for one without what
[Since 2.1](#since-21) adds too, and `2.0` for one without what
[Since 2.0](#since-20) adds as well. A minor version only adds: new routes, fields,
feeds, words and capability keys. A major version breaks.

A request opts into contract 2's breaking behaviours with the request header
`Bridge-Contract: 2`:

- **JSON errors.** Every error is `application/json`, shaped as in
  [Errors](#errors). Without the header, contract 1's routes keep their
  plain-text errors.
- **429 for rate limits.** A call refused for a rate limit answers `429` with
  `Retry-After`, and nothing was sent. Without the header, contract 1's routes
  keep answering `503`, which a consumer of contract 1 retries.

Routes new in contract 2 always behave this way, header or not: no consumer of
contract 1 calls them. A request naming a major version the bridge does not
serve answers `400 {code: "contract_unsupported", supported: ["1", "2"]}`,
`supported` the majors it serves (`["2"]` from a bridge born on contract 2).

### GET /capabilities

What the bridge can do, for every session it holds. Bearer as everywhere.

- A missing key means unsupported. A consumer ignores keys it does not know.
- `GET /sessions/{session}` repeats `capabilities`, holding only what differs
  for that session (for example, `{"dispatch": {"sends": false}}` while a
  Telegram account is restricted).
- An unsupported call answers `501 {code: "unsupported", capability}`, naming
  the key that says so. Never `404`, which keeps its meaning of an unknown
  session, chat or peer.

The two declarations, open-bsp-whatsmeow's:

```json
{
  "contract": "2.2",
  "platform": "whatsapp",
  "bridge": "open-bsp-whatsmeow/0.6.0",
  "delivery": ["push", "pull"],
  "pairing": {"methods": ["qr", "phone"], "steps": []},
  "window": {"default_hours": 12, "max_hours": 168},
  "filter": {"watch_only": ["broadcast", "min_members"]},
  "chats": {"list": "seen", "join": [], "create": ["group", "channel"], "picture": true},
  "history": {"at_pairing": true, "read": null, "request": "before_message"},
  "members": {"roles": ["creator", "admin", "member"], "joined_at": false, "invited_by": false, "paged": false},
  "people": {"kinds": ["phone", "lid"], "about": true, "picture_visibility": false},
  "media": {"fetch": "eager", "until": "ack", "max_bytes": 52428800},
  "formatting": "inline",
  "dispatch": {"sends": true, "idempotency": true},
  "revokes": {"chatless": false},
  "sessions": {"import": false, "release": false},
  "feeds": ["messages", "statuses", "contacts", "rooms", "edits", "revokes", "typing",
            "chat_seen"],
  "words": ["connected", "disconnected", "logged_out", "temporary_ban", "replaced",
            "client_outdated", "profile", "gap", "history_done"]
}
```

open-bsp-gotd's:

```json
{
  "contract": "2.5",
  "platform": "telegram",
  "bridge": "open-bsp-gotd/0.4.3",
  "delivery": ["push", "pull"],
  "pairing": {"methods": ["qr", "phone"], "steps": ["code", "password"]},
  "window": {"default_hours": 12, "max_hours": 168},
  "filter": {"watch_only": ["broadcast", "min_members"], "followed_channels": "watched"},
  "chats": {"list": "all", "join": ["link", "handle"], "create": ["group", "channel"], "picture": true},
  "history": {"at_pairing": true, "read": "page", "request": "since"},
  "members": {"roles": ["creator", "admin", "member"], "joined_at": true, "invited_by": true, "paged": true},
  "people": {"kinds": ["id", "username", "phone"], "about": true, "picture_visibility": true},
  "media": {"fetch": "lazy", "until": "ack", "max_bytes": 52428800},
  "formatting": "entities",
  "dispatch": {"sends": true, "idempotency": true},
  "revokes": {"chatless": true},
  "sessions": {"import": true, "release": true},
  "feeds": ["messages", "statuses", "contacts", "rooms", "edits", "revokes", "typing",
            "chat_seen"],
  "words": ["connected", "disconnected", "logged_out", "banned", "restricted",
            "profile", "gap", "history_done"]
}
```

| Key | WhatsApp | Telegram | Why they differ |
|---|---|---|---|
| `pairing.steps` | none | `code`, `password` | Telegram's login sends a code back, then an optional password |
| `chats.list` | `seen`: every group, plus the other chats seen since pairing | `all`: the account's dialogs | WhatsApp keeps no chat list on the server |
| `chats.join` | none | by invite link or `@handle` | |
| `chats.create` | not declared at 2.1; `group`, `channel` | `group`, `channel` | What `POST …/chats` makes ([Making a channel](#making-a-channel)) |
| `chats.picture` | not declared at 2.1; yes | yes | `GET …/chats/{chat}/picture` ([Chats](#chats)) |
| `filter.followed_channels` | not declared | `watched` | A channel the account follows and does not run is delivered only when the rule's `watch` names it, whatever the mode and with no rule too ([How a rule judges](#how-a-rule-judges)). On WhatsApp the bridge drops what comes of it, and nothing of it is ever delivered |
| `history.read` | none | `page`: synchronous pages | WhatsApp history lives on the phone |
| `history.request` | `before_message`: through the phone, best effort | `since`: from the server, complete | |
| `history.at_pairing` | yes: the phone sends it | `false` at 2.2; yes: the bridge asks for it, chat by chat | WhatsApp's pairing carries a history sync, Telegram's carries nothing |
| `members` | no join date, no inviter, one page | join date, inviter, pages | WhatsApp does not say |
| `people.kinds` | phone, LID | id, `@username`, phone | |
| `people.picture_visibility` | no | yes | Telegram flags a picture as public or contacts-only |
| `media.fetch` | `eager` | `lazy` | WhatsApp's media must be fetched and decrypted before its link expires |
| `formatting` | not declared at 2.0; `inline` | `entities` | WhatsApp marks formatting inside the text, which the bridge writes as Markdown (`**bold**`); Telegram keeps it beside the text ([Formatting](#formatting)) |
| `revokes.chatless` | no | yes | Telegram names some deletes by message id alone |
| `feeds` | not declared at 2.0; all eight | all eight | The lists a batch may carry ([Items](#items)), by the names they have there. A server that leaves one out never sends it, and one that declares no `feeds` sends them all |
| `sessions.import`, `release` | no | yes | Moving a live Telegram session between holders ([below](#moving-a-session-import-start-release)) |

A server that hands over no files declares no `media`: every file it tells of
arrives as `media_placeholder` ([Media](#media)).

`members.roles` is the same on both: a WhatsApp group's super-admin is its
`creator`.

### Errors

```json
{"code": "rate_limited", "message": "flood wait on messages.getHistory", "retry_after": 41, "sent": false}
```

`code` is the stable part; `message` is for people. `retry_after` (seconds)
comes with `429`, matching `Retry-After`. `sent: false` comes on a dispatch that
sent nothing. `capability` comes with `501`.

| Status | `code` | Meaning |
|---|---|---|
| 400 | `bad_request`, `contract_unsupported` | The request cannot be read |
| 401 | `unauthorized` | Bearer missing or wrong |
| 404 | `unknown_session` (with `ended`, when the platform ended it: [A session that ended](#a-session-that-ended)), `unknown_pairing`, `unknown_chat`, `unknown_peer`, `no_picture`, `gone` | No such thing; `gone` is a medium whose item was read; `not_found`, a path that is no route of the bridge's |
| 405 | `method_not_allowed` | The path is a route's, and takes the methods `Allow` lists |
| 409 | `push_session` | A pull read of a session that pushes |
| 409 | `ambiguous_session` | A contract 1 route named an address that two owners hold |
| 409 | `in_flight` | The same idempotency key, or a history request on the same chat ([History](#history)), is running |
| 409 | `outside_filter` | A send or a history request into a chat the rule refuses; watching the chat lets it through. A forward out of a chat on `ignore` ([Watch it first](#watch-it-first)). The platform may refuse a send still: in a channel the account only follows, admins alone write |
| 409 | `revision_conflict`, `session_exists`, `not_awaiting`, `no_anchor` | See their sections |
| 413 | `too_large` | A medium over the `max_bytes` asked for; a request whose body is over 4 MB |
| 422 | `invalid` | The bridge will not do this, and never will (an empty text, an unknown kind, a window past `max_hours`) |
| 422 | `code_invalid`, `password_invalid` | A pairing step's input was wrong; the pairing waits for another |
| 422 | `refused` | The platform refused it for good (`PEER_FLOOD`, a WhatsApp error ack); nothing was sent |
| 422 | `key_reused` | An idempotency key sent again with another body |
| 429 | `rate_limited` | Wait `Retry-After` seconds; nothing was sent |
| 501 | `unsupported` | The capability named is not this bridge's |
| 503 | `not_connected` | The session has no link right now; nothing was sent |
| 503 | `upstream` | The session has its link, and the platform failed on this call or left it unanswered. It says nothing of other calls; nothing was sent. It may go through if asked again, and one that goes on failing may be let go |
| 503 | `keys_unavailable` | The session's keys do not open ([Sealing](#sealing)) |
| 503 | `filter_unavailable` | The session's rule is kept but cannot be read, so a send or a history request cannot be judged; nothing was done ([How a rule judges](#how-a-rule-judges)) |
| 503 | `standby` | The bridge is starting, or another process holds the store ([One process per store](#one-process-per-store)) |
| 503 | `unavailable` | Something else is out of reach: the bridge's store, room for a file. On a dispatch, nothing was sent |
| 504 | `unconfirmed` | A send, or a change to a room, left for the platform, which neither did it nor refused it as far as the bridge knows: its answer was lost, or says that the platform failed. It may have happened ([Idempotency](#idempotency)) |

A refusal with no code of its own carries its status's: `forbidden` (403),
`not_found` (404), `refused` (406), `conflict` (409), `internal` (500),
`upstream` (502), else `error`. A platform's refusal of a
room write passes its status through ([Rooms](#rooms)).

## Sessions

A session is one owner's pairing of one account. Two owners may pair the same
account: each gets its own session, with its own linked device on WhatsApp or
its own authorization on Telegram, its own stream, filter and window. Neither
sees the other's traffic or acknowledgements.

### Naming a session

`{session}` in a path is the session's name. A bridge's is `<address>@<owner>`,
the owner percent-encoded: `5491100000100@acme`. It is answered as `session` when
the session is opened, by pairing or by import, and carried by every batch and word.

A server may answer `session` with a name of its own that holds no number, so that
none is in a path. A consumer uses the name it was answered in every path, and builds
`<address>@<owner>` only where it was answered none.

Contract 1's routes name a session by `{address}` alone. They keep working while
one owner holds the account, and answer `409 ambiguous_session` once two do.

### Pairing

`POST /sessions`

```json
{
  "owner": "acme",
  "agent_id": "",
  "phone_number": "5491100000100",
  "delivery": "pull",
  "no_history": true,
  "window_hours": 72,
  "filter": {"revision": "9f2c41d0", "mode": "none", "watch": [], "ignore": []}
}
```

| Field | |
|---|---|
| `owner` | Required. Contract 1's name for it, `organization_id`, is taken when `owner` is absent. |
| `agent_id` | Optional, carried on every word: the member a personal session belongs to. |
| `phone_number` | Pair by phone. Absent: pair by QR. |
| `delivery` | `push` (default where the bridge has it) or `pull`: who starts the conversation ([Delivery](#delivery)). |
| `webhook_url` | Required with `push`: the `http` or `https` address the session's stream is posted to, exactly as written. Absent with `push`, or present with `pull`: `400`. |
| `limit` | With `push`, the most items in one post, as a pull's `limit` is in one answer: 20 when absent or `0`, and never more than 100, whatever is asked. With `pull`: `400`, since each pull names its own. |
| `history_since`, `no_history` | What history the pairing asks for, where `history.at_pairing`: from a time (RFC 3339), or none ([History](#history)). Neither: 60 days. Both: `400`. |
| `window_hours` | The session's delivery window ([below](#the-delivery-window)). |
| `filter` | The first rule ([The filter](#the-filter)). It applies from the pairing's first event, its history included. Absent: everything passes, but the channels `filter.followed_channels` speaks of. |

→ `200`:

```json
{"pairing": "4be0a1c39f2d7e18", "session_id": "4be0a1c39f2d7e18", "status": "pending", "qr_code": "2@…"}
```

`session_id` is contract 1's name for `pairing`. A pairing answers one of:

| `status` | With | Next |
|---|---|---|
| `pending` | `qr_code` (rotates about every 20 s), or `pairing_code` to type on the phone (WhatsApp by phone). Neither while the first is on its way, nor once the account has linked the bridge and its session is being saved | Poll |
| `needs_code` | `code: {type, next_type, length, timeout}`: `type` is `app`, `sms`, `call`, `flash_call`, `missed_call` or `fragment` | Send the code |
| `needs_password` | `password_hint` | Send the password |
| `paired` | `address`, `phone`, `session`, `replaced` (true when it replaced the owner's earlier session) | Pull, or wait for the first post |
| `error` | `reason`, `error` (text) | Start again |

`GET /sessions/pending/{pairing}` answers the current state. A pairing that has
not finished in 10 minutes, and on Telegram about a minute more, is `error`,
`reason: "timeout"`. One whose code came in time has no such limit: it is `pending` until
its session is saved, or is known not to be, which waits for the bridge's database for as
long as the bridge runs. `paired` and `error` are final: a code scanned in time counts,
and one scanned after an `error` leaves no device on the account. A bridge that ends, as
it does when its database is gone altogether, forgets its pairings, and answers `404
unknown_pairing` for them once it runs again: `GET /sessions` has the session of one that
was saved, and one that was not leaves no device either.

Where the platform sends a code (`pairing.steps` has `code`), a number has one pairing
open at a time, since a number that is sent many codes is soon sent none. A `POST
/sessions` made again for the same owner and `agent_id`, after a timeout for one, asks for
no other code: it answers the pairing that is open, which from there on is the one this
call describes (its delivery, window, filter and history). A code is sent again by the
`resend` step. Any other `POST` for the number meanwhile, another owner's or one for
another `agent_id` or none, is `error`, `reason: "flood"`: whoever types the code signs in
to the session they started, and to no other. So a consumer that asks again for the
organization what it asked for a member waits until the first pairing ends, 10 minutes at
most (`retry_after`).

### Pairing steps

`POST /sessions/pending/{pairing}`, where `pairing.steps` has them:

```json
{"code": "41532"}
{"password": "…"}
{"resend": true}
```

Each answers the new state. A wrong code or password answers
`422 {code: "code_invalid" | "password_invalid"}` and leaves the state as it was.
A step the pairing is not waiting for answers `409 not_awaiting`. A `resend`
under Telegram's flood limit answers `429`. On a bridge with no steps, the call
answers `501` (`capability: "pairing.steps"`).

The password becomes Telegram's SRP proof in memory. It is never stored or
logged.

### When pairing fails

`status: "error"` carries one `reason`:

| `reason` | Platform | |
|---|---|---|
| `timeout` | both | Its time passed, or the platform closed the pairing |
| `phone_invalid` | both | The number is not one the platform knows |
| `code_expired` | Telegram | Resend, or start again |
| `email_code_unsupported` | Telegram | Telegram sent the code to the account's login email, which the bridge does not take |
| `email_setup_required` | Telegram | Telegram asks this account to set a login email first; the bridge does not do that |
| `payment_required` | Telegram | Telegram would only send the code by paid SMS |
| `code_type_unsupported` | Telegram | A delivery a server cannot receive (Firebase SMS) |
| `flood` | Telegram | `retry_after` says when a code can be asked again. Until then another pairing of the number, or by QR when it was one by QR, answers the same, and the platform is not asked. One whose code was scanned goes on |
| `banned` | both | |
| `rejected` | both | Anything else the platform refused, its words in `error`; also a pairing the bridge could not finish, or could not save, its store or its sealer out of reach, which it unlinks: a session the account had goes on |

### Pairing an account again

A pairing by the owner that already holds the account replaces that session once
the new pairing completes:

- The old device is logged out (WhatsApp), or the old authorization is
  (Telegram), so the account lists the new one alone. Nothing the old one still
  hears is delivered.
- The session keeps its stream, its window and its filter: a consumer reads on
  from its cursor, through what the old pairing left, into the new one's. A
  pairing that names a `filter` replaces the rule; one that names none keeps it.
  History the old pairing took in and had yet to post is posted by the new one;
  messages it failed to write, which never come back, are an `intake` gap.
- The new pairing says how the stream is delivered from there on, what the old
  one left in it included: pulled, or posted to the new `webhook_url`, by the new
  `limit`.
- The consumer hears `connected` with the new device, in the same stream.

A pairing by another owner never touches the first owner's session.

### A session

`GET /sessions/{session}`

```json
{
  "session": "5491100000100@acme",
  "owner": "acme",
  "address": "5491100000100",
  "phone": "5491100000100",
  "agent_id": "",
  "paired_at": "2026-12-14T10:40:31.482Z",
  "delivery": "push",
  "webhook_url": "https://consumer.example/in",
  "limit": 20,
  "state": "connected",
  "connected": true,
  "logged_in": true,
  "window_hours": 72,
  "filter_revision": "9f2c41d0",
  "capabilities": {}
}
```

`state` is `connected`, `connecting`, `disconnected`, `locked` (its keys do not
open), `stopped` (imported, not started) or `restricted`. `address` is the account's
own chat too, as items address it. `phone` is the account's phone number, digits
without the `+`, on both platforms: a consumer reads the number there, and not in
`address` or in the session's name. `connected` and `logged_in` are contract 1's
fields. `webhook_url` and `limit`, the one in force, are there when the session's stream
is posted.

`paired_at` is when the session was made on this bridge, by a pairing or by an import
(RFC 3339, to the millisecond). Pairing the account again moves it, and nothing else does:
not a restart, a `start` or a `PATCH`. The new session has the old one's name, so this is
what tells a session its consumer left behind from one the phone has just paired. `null`
means one thing: the session is from before the bridge noted it.

- `GET /sessions?owner=acme`: `{sessions: [...]}`, every session of the owner;
  without `owner`, every session. `ended`, beside them, lists those the platform
  ended whose keys the bridge keeps ([below](#a-session-that-ended)).
- `PATCH /sessions/{session}`: changes what the session asks of the bridge, and answers
  the session ([below](#changing-a-session)).
- `DELETE /sessions/{session}`: logs the account out and forgets the session.
  What the bridge keeps for the account goes; what it owes the consumer stays, and
  is pulled or posted until nothing is owed. Then the session is `404`. Media stay
  with their items; where `media.fetch` is `lazy` they end with the session, nobody
  being left to fetch them, and answer `404 gone`. With `?logout=false` the
  session is released instead ([below](#moving-a-session-import-start-release)).

### Changing a session

`PATCH /sessions/{session}`

```json
{"window_hours": 168, "delivery": "push", "webhook_url": "https://consumer.example/in", "limit": 1}
```

→ `200`, the session. Each of the four means what it means in a [pairing](#pairing), from
here on and for what the stream owes already. The account is not paired again, so the
stream says nothing of it: its consumer hears no `logged_out` and no `connected`.

- What the body leaves out stays as it is, so `{"webhook_url": "…"}` is enough for a
  consumer that moved, and `{"limit": 1}` for one that can take less at a time.
- With `"delivery": "pull"` the session has no `webhook_url` and no `limit` any more. One
  that pulls is posted to by naming `"delivery": "push"` and its `webhook_url`.
- A body refused in any part changes nothing.
- A post under way as before is given up, and its items are owed the new way: the old
  address may have taken them already.
- The same body again changes nothing, and the answer says what is in force.

### A session that ended

A platform ends a session when the person unlinks it, or bans the account, and it
can say so by mistake. The consumer hears the word (`logged_out`, `banned`); from
then on the session is unknown to every route, and its stream is read until it owes
nothing. A bridge whose platform leaves it the choice keeps the session's keys, and
where it was, dialling with neither: nothing the platform says deletes them. A
`404 unknown_session` for one carries `ended`, and `GET /sessions` lists them:

```json
{"sessions": [], "ended": [
  {"session": "777000111@acme", "owner": "acme", "address": "777000111", "agent_id": "",
   "paired_at": "2026-12-01T09:12:07.120Z", "event": "logged_out", "cause": "revoked", "reason": "AUTH_KEY_UNREGISTERED", "at": "2026-12-14T10:40:31Z"}]}
```

Its owner settles it:

- `POST /sessions/{session}/start` tries it again on the keys it had, from where it
  was, its rule with it. It connects, or the platform ends it again.
- `DELETE /sessions/{session}` forgets it, keys and all, and logs it out in case the
  platform knows it after all. An import whose keys were
  [another account's](#moving-a-session-import-start-release) is not logged out: that
  login is not the session's.
- Pairing the account again starts over, as for one the bridge never held.

open-bsp-gotd keeps them. open-bsp-whatsmeow cannot: its library drops a device's
keys as WhatsApp unlinks it.

A session found at start with no keys in the store is over too, and says
`logged_out` with `cause: "unlinked"`. One whose keys are there and do not open is
not: it is `locked` until they do.

### The delivery window

A session's `window_hours` is how long an item stays owed while nobody
acknowledges it, pulled or posted. Past it, the item is dropped and a `gap` word
says so ([Gaps](#gaps)). It is also how long what a chat says waits for the chat to
be judged, where it has to wait ([How a rule judges](#how-a-rule-judges)): past it,
that is dropped with a `gap` too, whether or not the session is connected. Judged in
time, it becomes an item, with a window of its own.

The default is the bridge's (`default_hours`, 12 unless its operator sets
another). A session may ask up to `max_hours` (168, a week, unless its operator
sets another); more answers `422 invalid`. A longer window costs the bridge's disk:
media nobody has acknowledged are kept with their items.

## Delivery

A session's stream is the same whoever starts the conversation. A consumer that
accepts no connections asks for it (`pull`). One that does is sent it (`push`).
Either way it gets the same answer, with the same items in the same order,
acknowledges them, and fetches their files from the bridge.

**Order is strict within a session.** Items come in the order the bridge wrote
them, history and words included. One that is not acknowledged holds back all that
is behind it in its session, and nothing of any other session.

**That is the order things reached the bridge, and an item may act on a message
that has not come yet:** an edit, a reaction or a status for a message that history
brings later, for one that WhatsApp's encryption delayed, or for one the consumer
has just sent and has no answer for yet. The message may also never come, when it
is older than all the session holds. A consumer keeps such an item by the message's
id, or drops it: once acknowledged, it does not come again.

### Pull

`POST /sessions/{session}/pull`

```json
{"after": "1841", "wait": 25, "limit": 20}
```

→ `200`:

```json
{
  "session": "5491100000100@acme",
  "items": [
    {"cursor": "1842", "type": "batch", "body": {"session": "5491100000100@acme", "organization_address": "5491100000100", "messages": [ … ]}},
    {"cursor": "1843", "type": "event", "body": {"id": "5f0c2b7e91a4d368", "timestamp": "2026-12-14T10:40:33Z", "event": "gap", "session": "5491100000100@acme", "owner": "acme", "organization_id": "acme", "address": "5491100000100", "extra": { … }}}
  ],
  "cursor": "1843",
  "filter_revision": "9f2c41d0"
}
```

- `after` is the `cursor` the last read answered: everything through it is
  acknowledged and leaves the bridge, its media too. Absent or `""`, nothing
  is, and the read starts at the oldest item still owed. A cursor is opaque:
  send back what was answered. One above the highest the session was ever
  answered (the session was moved here, or the bridge's store was put back to an
  earlier day) acknowledges nothing either: the read starts at the oldest item owed,
  and a consumer goes on from the cursors of what it is answered.
- Items come oldest first, at most `limit` (default 20, at most 100) and under 16 MB
  together: what would pass that waits for the next read, and an item larger than that
  by itself comes alone. An item's `cursor` acknowledges through it; the answer's
  `cursor` is the last item's, or `after` when none came, and is the next `after`.
- With nothing owed the read waits up to `wait` seconds (default and most 30; `0`
  answers at once), and answers as soon as an item lands.
- `session` is the session's name, and `filter_revision` its rule's revision as
  stored now, `null` with no rule ([Writing the rule](#writing-the-rule)).
- Words ride among the batches, so `logged_out` comes after the last batch
  before it. A session the bridge no longer holds is read until it owes
  nothing, then answers `404 unknown_session`. One that pushes answers
  `409 push_session`.

Nothing in the reading assumes the bridge behind it: a consumer resolves `uri`
against the URL it pulled from (an absolute one stands as it is) and holds
cursors as opaque strings, so another server can answer the same reads from its
own store.

### Push

The bridge posts to the session's `webhook_url` what a pull with the session's `limit`
would answer, as soon as something is owed:

```http
POST <webhook_url>
Authorization: Bearer <token>
Bridge-Contract: 2.5
Content-Type: application/json
```

```json
{"session": "5491100000100@acme", "items": [ … ], "cursor": "1843", "filter_revision": "9f2c41d0"}
```

`<token>` is the one that calls to the bridge carry.

- **A `2xx` acknowledges all of it,** as a pull does by sending back its `cursor`:
  the items leave the bridge, their media too. The body of the answer is not read.
- **Anything else, or no answer, means later.** Nothing is acknowledged, and the
  bridge posts again from the oldest item owed, after 1 second at first and a
  minute at most. An item whose window ends first is dropped, and a `gap` says so
  ([Gaps](#gaps)). No status refuses an item for good: a consumer that cannot read
  one takes it all the same, as one that pulls must. A redirect is not followed; it
  means later too.
- **One post at a time per session,** so nothing overtakes. Each session has its
  own, and one that is not answered holds up no other.
- **Files are fetched before answering.** A `uri` is relative to the session's pull
  address, though it is not pulled: `media/<id>` is
  `GET /sessions/{session}/media/<id>` on the bridge ([Media](#media)). The `2xx`
  lets the bytes go.
- **A post is given 15 minutes to be answered,** time to fetch the files of all its
  items. A consumer with none to fetch writes the items down, answers, and does its
  work after.
- **The same items may come twice,** when the bridge heard no answer to a post that
  was taken, or gave up on one still being read. They have the same cursors, ids and
  `uri`s, and newer items may follow them. A consumer that keeps each file as it
  fetches it does not fetch it again, so the next post goes faster.
- **A post can be large.** A batch of history holds up to 200 messages, and what
  WhatsApp kept over an outage comes in batches of up to 500 lines, so a consumer, and
  any proxy before it, takes bodies of 16 MB. A post is larger only when one item is,
  by itself. A consumer that takes less at a time asks for fewer items a post
  (`limit`), down to one.

### Items

An item's `body` is a batch or a word, the same on either platform. Their content
parts are OpenBSP's,
which `CONTRACT.md` lists row by row: `text`, `file`, `media_placeholder`, and
data parts (`reaction`, `location`, `contacts`, `poll`, `poll_vote`,
`poll_tally`, `interactive`, `unsupported`, …). What the bridge cannot read is sent as
`unsupported` (content) or `unknown` (a room line), never dropped unnamed.

A batch's lists have no order among them. A consumer reads its `messages` first: the
statuses, edits and revokes beside them may be of those.

| Part | |
|---|---|
| `file` | `voice`, `round` and `animation` on its `file` tell a voice note, a round video and a GIF from a sound and a video, where the platform does |
| `reaction` | `data: {action, name, unicode}`, `re_message_id` what is reacted to. `added` is a person's reaction, `removed` one they have no more. A reaction swapped for another is one `added` where a person holds one (WhatsApp), and the `removed`, then the `added`, where they may hold several (Telegram) |
| `poll` | `data: {question, options, selectable_count}`, 0 for as many as one likes. `public: true` says it names its voters, `quiz` that one option is right, `closed` that it takes no more votes |
| `poll_vote` | One voter's choice, its sender the voter: `data: {question, selected, results}`. It replaces that voter's earlier one, and `selected: []` is the vote withdrawn. `results` is `[{option, votes, voters}]`, the poll as it stands, `voters` those the platform names |
| `poll_tally` | What a poll says when its count moved and the platform does not say whose vote it was (Telegram's anonymous polls): `data: {question, results, closed}`, and no sender. It is a count and nobody's vote |

**A status** (`statuses`) says a message was sent, delivered, read or played. In a
direct chat each is a time (`{"read": "…"}`); in a group, the time of each reader by
address (`{"read": {"5491100000200": "…"}}`), or the time alone where the platform
does not say whose it was. `by`, on both platforms, is who read or played it: the
account itself, on another of its devices, or the other side of a direct chat. A
consumer reads it there, and never in the message's id.

With `up_to: true` it speaks for every earlier message of its kind in its chat as
well, on a platform that says how far a chat is read rather than which message
(Telegram): a read by the other side reaches the account's messages up to the one it
names, a read by the account the other side's. A consumer that does not know `up_to`
marks that one message, and leaves unread what was read before it.

**A room line** (`rooms`) is a change to the chat, and the chat's name when a group
is first heard of: a line with its `name` and no change comes before its first
message since the bridge started. A change the contract has no field for is
`unknown: ["<the platform's name for it>"]`; where the platform says more, `service`
holds it, `{type, …}` in the platform's own words, and `message` the message it
speaks of. `view` is the account's own view of the chat, which nobody else in it has: a
mute, a pin in its list of chats, a mark of unread, a label. It says what moved, both
ways (`{"muted": false}`). What it leaves out, and a line with no `view`, mean that the
server has nothing to say about it: a consumer keeps what it knew.

A message is sent whole. What it answers, quotes, forwards or offers rides as
fields of its content:

| Field | |
|---|---|
| `re_message_id` | The message it answers, or acts on; in a dispatch with `forwarded`, the message it forwards ([Dispatch](#dispatch)) |
| `quote: {text, entities, offset}` | The part of that message it quotes, where the platform has quotes (Telegram) |
| `forwarded`, `forwarded_from: {address, name, date}` | It was forwarded; where from, when the platform says (Telegram) |
| `via_bot` | The bot it came through (Telegram) |
| `mentions: [{address, name, username}]` | The people its text names: `address` when the bridge knows whose the `username` is. Answering the account's message is no mention of it |
| `interactive` | The choices a bot put under a message that is not a text ([A bot's buttons](#a-bots-buttons)) |
| `rich` | The message is a document ([Documents](#documents)) |

Any part may carry `artifacts`, parts made from it by whoever serves the stream and
never written by its sender, so a consumer shows them apart from the message:

```json
{"type": "data", "kind": "media_placeholder", "text": "from this morning",
 "file": {"mime_type": "audio/ogg", "size": 20480},
 "artifacts": [{"type": "text", "kind": "transcription", "text": "We are on for five o'clock."}]}
```

`transcription` is what a recording says, and `description` what a picture or a
document shows. A consumer ignores a kind it does not know. Neither bridge sends any.

#### A bot's buttons

A bot's message that offers choices is a data part, `kind: "interactive"`: the
part's `text` is what the bot wrote, its `data` the choices.

```json
{"type": "data", "kind": "interactive", "text": "Pick a day",
 "data": {"form": "inline_keyboard",
          "options": [{"id": "day:1", "title": "Monday"}, {"id": "day:2", "title": "Tuesday"}],
          "links": [{"title": "Terms", "url": "https://example.org/terms"}]}}
```

- `form` is the platform's own shape: `buttons`, `list`, `native_flow` or
  `template` on WhatsApp, `inline_keyboard` or `reply_keyboard` on Telegram.
- `options` are what a reply can press; `links` leave the chat (a URL, a phone
  number) or need the platform's own app, which `action` then names, and cannot
  be pressed. `row` is the button's row on the keyboard, on a platform that
  lays them out (Telegram).
- Buttons under a file, a location or a poll come on that part's `interactive`,
  in the same shape.
- **A press** is a text dispatch whose `re_message_id` names the message and
  whose `text` names one of its options, by title or by id. Naming none answers
  `422 invalid`, listing them. A press the platform keeps no message of answers
  with the bot's own reply beside it, `answer: {text, alert, url}`, when the bot
  gives one (Telegram's inline buttons).

#### Formatting

Where `formatting` is `entities`, a text, a file's caption and an edit carry
their text plain, and its formatting beside it:

```json
{"type": "text", "kind": "text", "text": "Meet Ana at the usual place",
 "entities": [{"type": "bold", "offset": 0, "length": 4},
              {"type": "mention", "offset": 5, "length": 3, "address": "777000222"},
              {"type": "link", "offset": 12, "length": 15, "url": "https://example.org/map"}]}
```

- `offset` and `length` count UTF-16 code units, as Telegram does: a consumer in
  JavaScript slices the text with them as they are.
- `type` is one of `bold`, `italic`, `underline`, `strike`, `spoiler`, `code`,
  `pre` (with `language` when it says one), `link` (with `url`), `quote`, and
  `mention`: a person, with `address` when the platform names them, else the
  `@handle` the text spells. A platform's other kinds come under its own names
  (`CONTRACT.md`); a consumer keeps or ignores a type it does not know.
- The text is never rewritten into marks of any markup: the same message reads
  the same with or without its entities.
- A dispatch carries `entities` the same way. One that carries none is read as
  Markdown (`**bold**`, `*italic*`, `~~strike~~`, `` `code` ``), as on WhatsApp, and
  `entities: []` says the text is plain. `[text](url)` is a link on Telegram; WhatsApp
  has none under a text, and sends it as it is written. A bridge whose `formatting` is
  not `entities` ignores them.

Where `formatting` is `inline` (WhatsApp), the marks are in the text itself, and no
`entities` come. They are Markdown's, the same a dispatch takes, and not the
platform's own: `**bold**`, `_italic_`, `~~strike~~`, `` `code` ``. So one body says the
same on both, and a text read back may be sent as it came.

#### Documents

A platform may let a message be a document: headings, lists, tables, pictures and
buttons in one (Telegram's rich messages, which bots send). It is said twice, so
that a consumer reads it whether or not it knows this section:

- **As any message.** `text` is all of it laid out, a line for each of its lines,
  its formatting as `entities`; its first medium is the message's own `file`, the
  text its caption; its buttons are the message's choices.
- **As a document**, in `rich`: its blocks in order, each with the stretch of
  `text` that is its own, in UTF-16 units as an entity's is, and what no text says.

```json
{"type": "file", "kind": "image", "text": "March\nSales went up\nCity | Sold\nRosario | 40",
 "entities": [{"type": "bold", "offset": 0, "length": 5}],
 "file": {"uri": "media/3f9c0a2e71d4b856", "mime_type": "image/jpeg", "size": 48211},
 "rich": {"blocks": [
   {"type": "heading1", "offset": 0, "length": 5},
   {"type": "photo", "offset": 6, "length": 13, "kind": "image",
    "file": {"uri": "media/3f9c0a2e71d4b856", "mime_type": "image/jpeg", "size": 48211}},
   {"type": "table", "offset": 20, "length": 24, "blocks": [
     {"type": "row", "offset": 20, "length": 11, "blocks": [
       {"type": "cell", "offset": 20, "length": 4, "header": true},
       {"type": "cell", "offset": 27, "length": 4, "header": true}]},
     {"type": "row", "offset": 32, "length": 12, "blocks": [
       {"type": "cell", "offset": 32, "length": 7},
       {"type": "cell", "offset": 42, "length": 2}]}]}]}}
```

| On a block | |
|---|---|
| `type` | The platform's word for it (`paragraph`, `heading2`, `list`, `item`, `table`, `row`, `cell`, `photo`, `map`, `buttonRow`, …) |
| `kind`, `file` | A medium's kind and its bytes, fetched as any message's, each block its own; no `uri` when the platform has it no more |
| `location`, `url`, `language` | A map's point; where an embed or a linked picture leads; a code block's language |
| `checked` | An item with a box, ticked or not |
| `header`, `colspan`, `rowspan` | A cell of a table's heading, and one that takes more than its place |
| `blocks` | What it holds |
| `unread: true` | The bridge does not read this kind: its name stands in the text, in brackets, and nothing of what it held |

`truncated: true` on the document says the platform sent a part of it and did not
hand over the rest. An edit carries the whole document again.

Contract 2 adds to every batch and word:

| Field | On | |
|---|---|---|
| `session` | every batch and word | The session's name ([Naming a session](#naming-a-session)) |
| `owner` | every word | `organization_id` carries the same, for contract 1 |
| `chat_seen` | batches | A refused chat's announcement ([Seen chats](#seen-chats)) |
| `request` | history batches | The history request they answer ([History](#history)) |

The facts each line carries, so a consumer can judge a line without a read:

| Fact | On | WhatsApp | Telegram |
|---|---|---|---|
| `conversation_name` | messages, edits, room lines | yes | yes |
| `conversation_members` | the same | from the group's info | from the chat; a channel's count when Telegram gives it |
| `conversation_admin` | the same | yes | yes |
| `conversation_announce` (`announce` on a room line) | the same, a room line only as it moves | only a group's admins may send | a group's members may not write text, even where they may send a photo; a room line says it as any of their default rights moves |
| `conversation_broadcast` | the same | a channel | a channel |
| `conversation_community` (`community` on a room line) | the same | the name of the community a group belongs to | the same |
| `conversation_username` (`username` on a room line) | the same | none | a group's or a channel's public handle, by which anybody opens it |
| `sender_username` | messages | none | yes |
| `sender_phone` | messages | none: `sender_address` is it | when Telegram shows it to the account, digits |
| `sender_bot` | messages | none | the sender is a bot |
| `sender_picture: {id, visibility}` | messages | none | `visibility: {personal, min, contact, mutual}` |

Whether only a group's admins may send is said one way everywhere, on these lines, in a
chat's facts and in the list of chats: `true`, only they may; `false`, everyone in the
group may; absent, it says nothing, and a consumer keeps what it knew. It is absent on a
direct chat and on a channel, which have no such setting; on a group the bridge could not
read, or has not heard this of yet; and on a room line that tells of another change. It is
the group's setting, and no word on this account, which may send whichever it is where it
is an admin (`conversation_admin`, `admin`).

The account itself is named by its address wherever an item names people
(`sender_address`, `by`, `joined`, a mention), whatever other id the platform gives
it, so `sender_address` equal to `organization_address` is the account's own.

Some fields are one account's view, not the chat's: `sender_saved`, `saved` on a
contacts line and the name either speaks of, `muted`, `archived`, room `view` lines, and
message ids on a platform that numbers messages per account (Telegram's direct chats and
basic groups). A consumer that merges several accounts' items keeps these per account.

An edit carries the message as it now stands: its `text`, `entities` and
`mentions`, `file` when the medium changed, `interactive` when it offers
choices, and `rich` when it is a document. A message read from history, already
edited, says when in `edited_at`, where the platform does.

An item never carries a platform secret: no access hashes, file references or
thumbnails, and no phone number the platform does not show the account.

### Gaps

When items are lost, the stream says so with a `gap` word, at the place the
loss is found:

```json
{"id": "5f0c2b7e91a4d368", "timestamp": "2026-12-14T10:40:33Z",
 "event": "gap", "session": "5491100000100@acme", "owner": "acme", "organization_id": "acme", "address": "5491100000100",
 "extra": {"cause": "window", "from": "2026-12-14T09:12:00Z", "to": "2026-12-14T10:40:31Z", "count": 312,
           "chats": ["120363000000000001@g.us", "5491100000200"]}}
```

| `cause` | Platform | What was lost |
|---|---|---|
| `window` | both | Items nobody acknowledged within the session's window, or what waited as long for its chat to be judged ([How a rule judges](#how-a-rule-judges)) |
| `intake` | both | Traffic the bridge received and could not write, after its retries |
| `too_long` | Telegram | The server's catch-up after an outage was cut short |

- `from` and `to` bound the loss: when the lost items were queued, or began to wait
  (`window`), or when the lost traffic happened (`intake`). `count` is how many
  items (`window`) or lines (`intake`) were lost, absent when the bridge cannot tell.
  `chats` names the chats it was in, when the bridge knows; absent means any
  chat. At most 100 chats, with `chats_truncated: true` past that.
- A gap is appended when the loss is found, so it may follow items newer than
  what it names.
- Recovery is the consumer's: it re-reads the chats it admits through
  [History](#history), where the platform has it. A Telegram bridge reads back a
  channel that fell behind by itself, for admitted channels only, and says
  `too_long` only for what it could not read back.

## The filter

A session's filter decides what the bridge takes in: what it stores, downloads,
reads and delivers. The consumer writes it and remains the authority; a
consumer such as a CRM keeps judging every item itself as well. The filter
exists so that the bridge neither keeps nor fetches what the consumer would
throw away.

### The rule

`PUT /sessions/{session}/filter`

```json
{
  "revision": "9f2c41d0",
  "mode": "all",
  "watch": ["120363000000000001@g.us"],
  "ignore": ["5491100000200"],
  "watch_only": {"broadcast": true, "min_members": 50}
}
```

→ `200 {"revision": "9f2c41d0"}`

| Field | |
|---|---|
| `revision` | Required, the writer's own string, at most 128 bytes. The bridge stores it and echoes it verbatim. |
| `mode` | Required: `none` (only what is watched) or `all` (everything not refused). |
| `watch`, `ignore` | Chat references, spelled as items and `GET /chats` spell them, or `self`, the account's own chat, on both platforms. A rule is matched by address and asks the platform nothing, so what could never match is `422 invalid`, here and at pairing: what is no reference at all and, where a chat has no other name than its id (Telegram), an `@handle` or a number written `+<E.164>`. Digits alone are an id there: a phone number written so is taken, and matches nobody. |
| `watch_only` | Under mode `all`, what passes only when watched: `broadcast`, a channel (on WhatsApp, one the account runs: the only ones that arrive); `min_members`, a group of at least that many members (`0` or absent: no limit). |
| `if_revision` | Optional: write only if the stored revision is this one, else `409 revision_conflict`. |

`GET /sessions/{session}/filter` answers the stored rule, or
`{"revision": null}` when there is none.

### How a rule judges

In order, the first that applies decides:

1. **A chat where the platform hands out codes never leaves the bridge:** refused,
   whatever the rule says, and with no rule too
   ([Chats that hand out codes](#chats-that-hand-out-codes)).
2. **Always passes:** lifecycle words; `gap`; a group's upgrade (Telegram moves
   a basic group to a new id; the line arrives on both ids); a delete that names
   no chat (Telegram, `revokes.chatless`).
3. A chat on `ignore` is refused, even when it is also on `watch`.
4. A chat on `watch` is admitted.
5. Mode `none`: refused.
6. A channel the account follows and does not run, where
   `filter.followed_channels` is `watched`: refused, with no rule too. While the bridge
   cannot learn whether the account runs it, its items wait, as a group's do below.
7. Mode `all`: admitted, unless `watch_only` refuses it. A group whose member
   count the bridge does not know is read once to learn it, and admitted if
   the platform refuses that read; while it asks to wait, or is out of reach,
   the group's items wait too, in their order, and the other chats' go on. A message
   edited or deleted while it waits arrives first, and its edit or its revoke after
   it. Items wait for the session's window at most, and what is dropped then is
   named by a `gap` of cause `window`. WhatsApp's do not wait: they pass while the
   count is not known. Membership
   lines (`joined`, `left`) skip this step: they are judged by mode and lists alone.

The account's own chat (Telegram's Saved Messages, WhatsApp's chat with itself) is
judged as any other: under mode `none` it passes only when watched, as `self` or by
its address.

No rule: everything passes, but what steps 1 and 6 refuse. A rule that exists but cannot be read stops the
session's intake until it can be, as a failed write does
([Intake and delivery guarantees](#intake-and-delivery-guarantees)): nothing is
judged without it. Messages wait for it, uncounted; what the platform takes as
delivered on receipt ends in an `intake` gap if the rule does not read in time.
A send or a history request meanwhile answers `503 filter_unavailable`.

A watch on a WhatsApp direct chat matches the chat under its number and under
its LID, whichever the bridge knows it by; a consumer may list both.

After an upgrade, the new id takes the old one's verdict until the consumer
writes a rule that names it. That changes no stored rule and no revision.

### Chats that hand out codes

A code is a key: whoever reads the login code of an account can sign in to it. So a
chat where the platform hands out codes never leaves the bridge. No item says anything of
it, nor does `chat_seen`; no list has it; and to every call it is a chat, or a person,
the account never met (`404`), a dispatch that forwards a message of it included. One
that answers a message of it goes out as no answer (`left_out`). There is no setting for
it. A rule may name such a chat, which changes nothing.

| Platform | Chats |
|---|---|
| Telegram | `777000` ("Telegram", which sends the account's login codes), `333000` and `42777` (the same, older), `489000` ("Verification Codes", where other services' codes arrive) |
| WhatsApp | None. Its own code comes by SMS, by a call or by email, not in a chat. The codes other businesses send through its API as authentication messages are, by default, shown on the phone alone, and reach a linked device with no code in them |

A code that somebody writes or forwards in any other chat is a message of that chat.

### What decides for each item

| Item | Judged by |
|---|---|
| Message, edit, revoke, reaction, receipt, typing | its chat |
| Room line | its chat |
| Call | the group, or the caller's direct chat |
| A message through a broadcast list (WhatsApp) | the author's direct chat |
| Contacts feed: a name, a profile | the chat the person was met in, unless their direct chat is on `ignore`; the account's own profile always passes |
| History | each conversation, by its chat |

### At intake

The filter judges first, in each kind of event the platform hands over, before
the bridge does anything that costs: before a medium is downloaded, a profile
read, a group's or channel's info read (but the one read of a group's size
`min_members` needs), a poll or a bot's buttons stored, or a peer completed. A
refused chat yields no item, only its [`chat_seen`](#seen-chats).

What the bridge still does for a refused chat is what keeps its own state
right: decryption and its ratchets, the platform's update state, its caches of
groups, channels and labels, and its record of the chat ([Seen chats](#seen-chats)).
What it never does for one is keep content: a vote on a poll posted before the
chat was watched arrives as `unsupported`, because the poll was never kept.

A rule applies to what arrives after it is written. Items already in the
stream stay.

### Writing the rule

- **The first rule rides `POST /sessions`**, so a pairing is never unfiltered.
- **Then the consumer writes it**, and nothing else does. It writes when its
  own scope changes, when the `filter_revision` a pull echoes is not the
  revision it would write, at its own start, on `connected`, on a group's
  upgrade, and before it asks for history.
- **`revision` is opaque to the bridge**: a hash of the rule's canonical form
  works, and needs no counter. "Stale" means "different". A writer that may race
  another uses `if_revision`.
- **Several owners, one account**: each session has its own rule.

## Seen chats

A refused chat yields one content-free entry in the batch's `chat_seen` feed,
so that a consumer can offer it to be watched:

```json
{"session": "5491100000100@acme", "organization_address": "5491100000100",
 "chat_seen": [{"address": "-4123456789", "kind": "group", "name": "Suppliers",
                "members": 14, "last_activity": "2026-12-17T10:02:11Z",
                "ignored": false, "reason": "first"}]}
```

| Field | |
|---|---|
| `address` | The chat. |
| `kind` | `direct`, `group`, `channel` or `list`. |
| `name` | When the bridge knows it without a read. |
| `members` | When the bridge knows it without a read. |
| `last_activity` | The time of the newest traffic seen in the chat. |
| `ignored` | The chat is on `ignore`. |
| `reason` | `first`, `renamed` or `daily`. |

When it is sent:

- The first time the chat is refused, and when its name changes.
- Then at most once a day while the chat has traffic (`daily`), so
  `last_activity` stays current. A silent chat is not announced again.
- A chat on `ignore`: on first sight and on a rename only, never daily, so the
  bridge keeps no trace of its activity.

It never carries a message, a sender or a count of messages. The bridge fills
it from what it already holds (the event, its caches, a WhatsApp pairing's chat
list) and never reads the platform for it. With no rule nothing is refused but
the channels the account only follows, where a rule can watch them
(`filter.followed_channels`): each is announced as any refused chat is, to a
consumer with no rule too, which could not know of it otherwise. On WhatsApp, with
no rule, `chat_seen` never comes.

The bridge keeps its record of each chat it has seen until the session ends:
the kind, name, members and last activity, and, on WhatsApp, an anchor (the
newest message's key and time, no content), which [History](#history) builds
on. A chat on `ignore` keeps only its kind, name and members: no last activity
and no anchor while it is ignored, and a rule that puts it on `ignore` clears
those recorded before, so a history request after it is unignored answers
`409 no_anchor` until its next message.

## The read family

Reads the consumer drives, under `/sessions/{session}`:

| Route | | Capability |
|---|---|---|
| `GET /people/{peer}` | A person: resolve and profile | `people` |
| `GET /people/{peer}/picture` | Their picture's bytes | `people` |
| `GET /chats` | The chat list | `chats.list` |
| `GET /chats/{chat}` | One chat's facts | |
| `GET /chats/{chat}/picture` | A group's or a channel's picture's bytes | `chats.picture` |
| `GET /chats/{chat}/members` | Its members | `members` |
| `GET /chats/{chat}/messages` | History, a page at a time | `history.read` |
| `POST /chats/{chat}/history` | History, through the stream | `history.request` |
| `GET /contacts?q=` | The address book | |

Conventions:

- **Pages.** A list answers `next_cursor`, `null` at the end; send it back as
  `cursor`. `limit` defaults to 100, at most 200.
- **Rate limits.** A platform's flood limit, or the bridge's own limiter,
  answers `429` with `Retry-After`, on every read, the first page of a chat list
  included. The bridge waits out anything of 5 seconds or less on a read itself. It keeps one flood record per account and call
  family, and while one lasts, every caller gets `429` at once, so a burst never
  reaches the platform.
- **Unknown things.** An unknown chat is `404 unknown_chat`; a person the bridge
  cannot address is `404 unknown_peer` (on Telegram, one it has never met, so it
  holds no access hash). Neither is `unknown_session`.
- **A session with no link** answers `503 not_connected` to what needs the
  platform. One whose keys do not open answers `503 keys_unavailable` to every
  read, those the bridge could answer from what it keeps too.
- **A call the platform fails on**, or leaves unanswered, while the session has its link
  is `503 upstream`. A link that dropped unnoticed gives a few of them before
  `not_connected`, so give a thing time before letting it go.
- **Reads keep nothing.** A read answers what the consumer asked for, filter or
  not (but for [chats that hand out codes](#chats-that-hand-out-codes)), and
  stores nothing in the stream but the profile a person's read posts
  on the contacts feed ([People](#people)). Only a history *request* is intake,
  and answers `409 outside_filter` for a chat the rule refuses.

### People

`GET /sessions/{session}/people/{peer}`, the peer being `+<E.164>`, `@handle`,
a native id (`people.kinds`), or `self` for the account itself:

```json
{
  "address": "5491100000200",
  "on_platform": true,
  "name": "Ana Pérez",
  "username": null,
  "profile": {"about": "…", "picture_id": "1734411283", "picture": "media/3f9c0a2e71d4b856",
              "read_at": "2026-12-17T10:05:00Z"}
}
```

`name` and `username` are `null` for one the person has none of, and on WhatsApp, which has
no handles, `username` always is. `profile` is the shape the contacts feed carries as
`extra.profile`, read afresh, and posted on the contacts feed too. `self`'s posts nothing:
it is the `profile` word's ([Lifecycle words](#lifecycle-words)). `on_platform: false`
answers a number with no account behind it.

The `profile` word carries the account's `name`, `username` and `profile` as `self` is
answered here, `name` and `username` always, `null` for none. A word without them says
nothing of them, so what was known stays: its bridge serves less than 2.4.

A profile's fields are the platform's. WhatsApp adds `verified_name`, `verified_level`,
`lid` and `devices`, and sends every field, empty when WhatsApp says nothing. Telegram adds
`visibility: {personal, min, contact, mutual}`, absent with no picture, and `birthday`,
absent when it shows the account none: `YYYY-MM-DD`, or `--MM-DD` when the person gives no
year. A read replaces the one before it whole, so a field that is absent now is gone.

A line of the contacts feed is `{address, extra}`, and its `extra` holds a person's
`profile`, or their `name` and `username`. `saved: true` beside the name says that it is
the account's own for them, from its address book, as `sender_saved` says of a message's
`sender_name`; without it, it is the name they go by. A line carries `saved` where the
platform names somebody as the account saved them (Telegram). WhatsApp's carries the name
they go by, whoever saved them, and never `saved`.

`GET /sessions/{session}/people/{peer}/picture?size=small|large` answers the
picture's bytes, with `Picture-Id`, or `404 {code: "no_picture"}`.

### Chats

`GET /sessions/{session}/chats`:

```json
{"chats": [{"address": "-4123456789", "kind": "group", "name": "Suppliers", "username": "suppliers",
            "picture_id": "1734411283", "members": 14, "admin": false, "announce": false, "muted": false,
            "archived": false, "last_activity": "2026-12-17T10:02:11Z"}],
 "next_cursor": null}
```

`chats.list` says what it covers: `all`, every chat the account has; `seen`,
every group the account is in plus each other chat the bridge has seen since
pairing (a WhatsApp channel the account only follows is no chat, and is left
out). The list is ordered by address, which no traffic moves, so a chat
active between two pages' reads is neither skipped nor answered twice.

`GET /sessions/{session}/chats/{chat}` answers one chat's facts: `address`,
`kind`, `name`, `members`, `admin`, a group's `announce` ([Items](#items)), and
`username`, `picture_id`, `broadcast` or `community` where the platform has them.

In the list and in these facts, `picture_id` is the picture of a group or a channel as
the bridge last heard: another id is another picture, and `""` is none. Absent, it says
nothing: the bridge has not heard yet, or, on WhatsApp, the id comes with the picture
alone. That it changed is said by a room line, `picture: "set"` or `"removed"`.

`GET /sessions/{session}/chats/{chat}/picture?size=small|large` (`chats.picture`)
answers the picture of a group or a channel as a person's is answered: its bytes, with
`Picture-Id`, or `404 {code: "no_picture"}`. A direct chat's is the person's
([People](#people)), and asked for here is `422 invalid`.

### Members

`GET /sessions/{session}/chats/{chat}/members`:

```json
{"members": [{"address": "5491100000200", "name": "Ana Pérez", "bot": false, "role": "admin",
              "joined_at": "2026-03-02T14:11:09Z", "invited_by": "5491100000300"}],
 "next_cursor": null, "complete": true, "hidden": false}
```

`role` is `creator`, `admin` or `member`. `joined_at` and `invited_by` come
where `members` says so. `complete: false` says the platform answered part of
the list; `hidden: true` says it hides the list from this account.

`bot` says whether the member is a bot, and absent it says nothing. Telegram tells it of
everybody it names. WhatsApp tells it of its own assistant alone, `true`: a business
that answers by itself looks there like anybody else.

### History

Three ways, by capability.

**With the pairing** (`history.at_pairing`): every chat's messages from `history_since`
on, or of the last 60 days, unless the pairing says `no_history`, which brings nothing
from before it ([Pairing](#pairing)). They arrive on the stream as batches with
`history: true`, each message with its `status`, and each file as a `media_placeholder`
([Media](#media)): what it was, and no bytes.

- On WhatsApp the phone sends it, in its own order and as much as it keeps. No word says
  that it is over.
- On Telegram the bridge asks for it, once it has read the account's chat list: a request
  of its own, as below, for each chat with traffic since then, one chat after another and
  the latest first. So its batches carry a `request`, which the consumer did not make, and
  each chat ends in its `history_done`.
  - With `no_history` it still asks for what is said between the pairing and the session's
    first connection, seconds as a rule, which Telegram tells no other way.
  - It leaves out what the bridge remembers having told: each message of the last 30 days
    that it put on this session's stream, live or by a request. That counts one dropped
    past the window too, which a request of the consumer's own brings. A message whose page
    comes before Telegram tells of it, just after the list is read, is told twice: as read,
    and then live.
  - What the consumer asks for itself comes before it. A chat that such a request is
    running on when the list is read is left to that request, as far as that goes back.
  - It goes as fast as the consumer reads, so that a live message never waits behind the
    import. Past [the window](#the-delivery-window) what waits is dropped like anything
    else, a [`gap`](#gaps) says so, and the import goes on once that is read. A
    `history_done` counts the messages put on the stream, not the ones read.
  - Pairing again asks for it anew, by what the new pairing says. A session the bridge still
    holds is told, of the last 30 days, only what is missing, by the same rule; what is
    older comes again, as read. One that had ended, or was logged out, is told everything,
    as read.
  - Moving the session elsewhere ([below](#moving-a-session-import-start-release)) leaves
    behind whatever was not brought yet.

**A page** (`history.read: "page"`):

`GET /sessions/{session}/chats/{chat}/messages?since=2026-12-01T00:00:00Z&cursor=&limit=100`

```json
{"batch": {"session": "…", "organization_address": "…", "history": true, "messages": [ … ]},
 "next_cursor": "…"}
```

Pages run from the newest message back to `since`; a page's messages are oldest
first. `next_cursor` is `null` once `since` or the chat's start is reached. The
batch is shaped like a stream batch, so one ingest serves both.

**A request** (`history.request`):

`POST /sessions/{session}/chats/{chat}/history`

```json
{"since": "2026-12-01T00:00:00Z", "count": 500}
```

→ `202 {"request": "a1b2c3d4e5f60718"}`

The messages arrive on the stream as batches with `history: true` and
`request`, then a `history_done` word:

```json
{"event": "history_done", "id": "9e4c1f20a7b35d68", "timestamp": "2026-12-23T18:07:12Z",
 "session": "…", "owner": "acme", "organization_id": "acme", "address": "…",
 "extra": {"request": "a1b2c3d4e5f60718", "chat": "120363000000000001@g.us", "messages": 143, "reason": "since"}}
```

`reason` is `since` (reached), `start` (the chat's first message), `count`
(reached), `no_answer` or `refused`.

| `history.request` | How it is served |
|---|---|
| `since` | From the server, complete, in pages the bridge paces itself. |
| `before_message` | Through the account's phone, best effort. The bridge asks for the messages before the chat's anchor (the newest message it has seen there), then before the oldest that came, until `since` or `count`. The phone must be online; one that does not answer in 2 minutes ends the request with `no_answer`. The anchor message itself is not among them: asked after the chat's next message, it is. |

A bridge that serves pages may serve requests too (Telegram's does), so a
consumer can take history from both bridges one way.

One request per chat runs at a time; another answers `409 in_flight`, on Telegram with
the running one's id as `request`: it may be one the pairing asked for, and its
`history_done` says when the chat can be asked again. A chat
the bridge has never seen answers `409 no_anchor` where the request needs one.
History messages overlap live ones; a consumer deduplicates them by external
id.

### Contacts

`GET /sessions/{session}/contacts?q=ana`: `{contacts: [{address, name, username}]}`,
the address book's entries that match `q` (required; at most 25): names folded for
case and accents, every word found, digits matched against the address. Where people
have handles (Telegram), `q` matches those too, and `q=@ana` those alone.

### Rooms

Writes on chats, where the platform allows:

| Route | Body | |
|---|---|---|
| `POST /sessions/{session}/chats` | `{kind, name, members}` | Make a group, or a channel ([Making a channel](#making-a-channel)); answers it, with `not_added` ([Seats](#seats)) |
| `POST /sessions/{session}/chats/join` | `{link}` or `{handle}` | Join (`chats.join`); answers the chat |
| `PATCH /sessions/{session}/chats/{chat}` | `{name}` | Rename |
| `DELETE /sessions/{session}/chats/{chat}` | | Leave |
| `POST /sessions/{session}/chats/{chat}/members` | `{members}` | Add |
| `DELETE /sessions/{session}/chats/{chat}/members` | `{members}` | Remove |

#### Seats

Whoever cannot be seated costs nobody else their seat. `not_added` and
`not_removed` are lists of `{address, message}`, `address` as it was asked for.

- **Making a group** always answers `not_added`, `[]` when everybody is in. Where
  the platform makes no group of one (Telegram), one with nobody the bridge can
  address is not made: `422`, with `not_added`.
- **Adding** answers `200` when everybody was, and `422 refused` with `not_added`
  when somebody was not: the rest were, and only the ones named are asked for again.
- **Removing** does the same with `not_removed`; but somebody who is not in the chat
  is said first, `422 invalid`, and nobody is removed.
- A call cut short halfway (a flood, a dropped line) names whoever was left in the
  same list, beside its own code.

A chat whose admins let people in one by one answers a join with `202
{"asked": true}`: the request is made, and the chat's own room line says when
the account is in.

The platform's refusals pass through: `403` when the account is no admin, `404`
for a chat it is not in. What the
consumer sees of a change afterwards is the chat's own room line. A change whose
answer was lost is `504 unconfirmed`: read the chat before making it again. A chat
that was being made has no address to read: look for its `created` line, or for its
name in `GET /chats`, before making another. So it is with one the platform made and
did not name.

`invite_link` on a room line is the chat's link as it now stands, by which whoever holds
it joins, or asks to where an admin lets people in. It is said when it changes, and never
for the chat as the bridge first finds it. On WhatsApp a group has one, and a line gives
the new one when an admin resets it. On Telegram each admin has one of their own: a line
gives the account's, and `""` says that it has none any more.

#### Making a channel

`kind` is `group`, which a body without it means, or `channel`, where `chats.create`
lists it. Ask no other bridge for one: a bridge of 2.1 reads no `kind`, and makes a group.

A channel is made with its `name` alone, and with nobody in it but the account, whose
channel it is. People come into one by themselves, so `members` beside `channel` is
`422 invalid`, and `not_added` is `[]`. Afterwards, Telegram lets the account add people
(`POST …/chats/{chat}/members`), and WhatsApp lets nobody be added.

It is a chat like any from then on: read and written to by its `address`, and judged by
the rule as a channel the account runs, not as one it follows
([How a rule judges](#how-a-rule-judges)). Where the rule lets it through, the stream says
that it was made, with a room line `created: true`, and carries whatever is posted in it,
the account's own posts among them.

### What the bridge reads by itself

Both bridges read these with no call from the consumer, for admitted chats
only, except the list of the account's groups (its chats, on Telegram), which the
filter judges every group's size by:

| Read | When | WhatsApp | Telegram |
|---|---|---|---|
| A person's profile, onto the contacts feed | First meeting (their message, or the account's own to them); when the platform says their picture or about changed | yes, 20 people every 10 s | yes, spaced per account |
| The account's own profile, as the `profile` word | On its first connect in a process, daily, on change | yes | yes |
| A group's facts, stamped on its lines | First line in a process; after a change | yes | yes; a channel's count at most daily |
| Every group the account is in, with its member count, so the filter knows group sizes from the start | On connect, at most daily | yes | with the chat list, whose marks (muted, archived, pinned) and peers it needs too |
| Channel roles | A channel's first post | yes | yes |
| Names of peers an update cites by id alone | On the update | none | yes |
| A reaction's full list of reactors | When the platform sends counts only | none | yes |
| The chat of a delete that names none | From the bridge's index of admitted messages, 30 days | none | yes |
| A channel that fell behind | On catch-up | none | yes |

## Dispatch

Sending keeps contract 1's body. Contract 2 names the session in the path:

`POST /sessions/{session}/dispatch`

```http
Bridge-Contract: 2
Idempotency-Key: 7f3a9c2e-6b1d-4e8a-9c0f-2d5b8e1a4c60
```

```json
{"type": "message",
 "record": {"id": "msg_81", "organization_address": "5491100000100", "conversation_address": "5491100000200",
            "content": {"type": "text", "text": "See you at 5"}}}
```

→ `200 {"external_id": "…", "status": "sent", "timestamp": "2026-12-28T14:03:12Z"}`

- `type` is `message` (text, a file with `media_url`, a reaction, an edit, a
  revoke, a location, contact cards, a press on a bot's button), `status` (read,
  typing) or `contact` (save or remove an address book entry), as in contract 1.
- A chat written another way than the platform files it (a respelled number, a
  first message to `@handle`) is answered with `conversation_address`, the chat
  the platform filed it under; what comes back from that person comes from it.
- **`timestamp`** is the platform's own time for what was sent or done. It is absent
  where the platform gives none: from a `status` and a `contact`, and on Telegram from a
  revoke, a press on a bot's button, a reaction taken back or that it does not date, and
  an edit or a reaction that changed nothing. An answer a version before this one kept for its
  key has none either.
- **`left_out`** lists what of the content the platform would not take, the rest
  sent without it: `re_message_id` (the message it answers is gone), `quote` (its
  words are not the message's), `forwarded` (words of one's own cannot be marked as
  forwarded there), `text` (what was sent has no place for words: on WhatsApp a sound, a
  sticker, a place or contact cards, on Telegram whatever it made without them), and
  `text`, `file` or `data` where the message named was forwarded in their place. Absent,
  all of it went.
- **To forward a message on either platform,** send its content with `forwarded: true`
  and `re_message_id` set to the forwarded message's own `external_id`, in place of any
  its content came with: that one names the message it answered, and Telegram would
  forward that instead. To send on the message `tgd.777000111.777000222.41`, which
  answered `….40`:

  ```json
  {"type": "text", "text": "See you at nine", "forwarded": true,
   "re_message_id": "tgd.777000111.777000222.41"}
  ```

  WhatsApp sends the content, marked as forwarded. Telegram marks only what it forwards
  itself, so the message `re_message_id` names is forwarded, from whatever chat it is
  in but one on `ignore` ([Watch it first](#watch-it-first)), and the content is put
  aside, named in `left_out`. There a forward needs no content; and one that names no
  message goes out as its content, `left_out: ["forwarded"]`.
- `POST /dispatch` (contract 1) takes the same body, finding the session by
  `record.organization_address`.

What a platform takes in one message, past which the dispatch is a `422` and nothing
is cut:

| | WhatsApp | Telegram |
|---|---|---|
| A text | no limit the bridge knows | 4096 characters |
| A caption under a file | the same | 1024 characters |
| Contact cards | several in one | one: two in a dispatch are `422 invalid` |
| A file | an image 5 MB, a sound or a video 16 MB, a sticker 500 kB, a document 100 MB | 100 MB of any kind; an image over 10 MB goes as a file |

### Watch it first

A `message` or `status` dispatch into a chat the session's rule refuses answers
`409 outside_filter`, and nothing is sent: the consumer watches the chat (writes
a rule that admits it), then sends. Starting a new direct chat is the same two
steps. A `contact` dispatch writes the address book, not a chat, and passes.
With no rule, nothing is refused but what is refused there with none (a channel the
account only follows).

The rule judges the chat as written, or as the platform resolves it (a
respelled number, an `@handle`); either admitted is enough, unless the chat it
resolves to is on `ignore`.

Ignoring a chat keeps its words in: where the platform does the forwarding (Telegram), a
message of a chat on `ignore` is not forwarded into another, and the dispatch answers
the same `409 outside_filter`, with nothing sent. One of a chat that is only not watched
is forwarded.

### Idempotency

`Idempotency-Key`, at most 128 bytes, is kept per session for 24 hours:

| A call with a key that | Answers |
|---|---|
| has not been seen | Sends, and keeps the answer |
| is still running | `409 in_flight`, `Retry-After: 1` |
| was answered `2xx` | The same answer, with `Idempotent-Replayed: true`; nothing is sent |
| was answered `422` | The same answer, with `Idempotent-Replayed: true`: the same send fails the same way |
| was answered `504 unconfirmed` | Sends again under the same id, which settles it (below). A press on a bot's button has no id: the same answer, and nothing is pressed again |
| was answered anything else (`409 outside_filter`, `429`, `503`, …) | Sends again: nothing went out the first time |
| comes with another body | `422 key_reused` |

Another `media_url` is not another body: a link signed anew for each try names
the same file. Nor is another `engaged_until`.

The platform's own send id is derived from the key: Telegram's `random_id`,
WhatsApp's message id. A resend after a crash between the send and its answer, or
after an answer that was lost, carries the same id, so the platform keeps one
message, and the answer, and the echo where one comes, carry one external id. Telegram
does not say which message had the id: the bridge finds it in the chat, and one it does
not find is `504 unconfirmed` again, never `sent`. WhatsApp's `timestamp` for one sent
again may be that of the last try.

**`504 unconfirmed`** is a send whose outcome nobody knows. Sent with a key, send it
again with that key. Sent with none, it may be said twice: the chat tells whether it
went out, and on Telegram its echo on the stream does too. A consumer of 2.0 takes a
`504` for a bridge out of reach, which leaves it as unsure.

### Errors

`400 bad_request` (a body or a key that cannot be read); `404
unknown_session`, or `unknown_peer` for a chat the bridge cannot address (on
Telegram, one the account never met); `409 outside_filter`, `in_flight` or, for a session named by
its address alone, `ambiguous_session`; `422 invalid`, `refused` or
`key_reused`; `429 rate_limited`; `503 not_connected`, `upstream`, `keys_unavailable`,
`filter_unavailable` or `unavailable` (a medium that could not be fetched or
uploaded, or that found no room among those being sent); `501 unsupported`
(`dispatch.sends`) while the platform lets the account read and not write. Every
one of them means this call sent nothing. `504 unconfirmed` alone means it may
have ([Idempotency](#idempotency)). What is wrong with a `media_url` is said
without the link, which may be signed.
Without `Bridge-Contract: 2`, a rate limit is `503`, as in contract 1.

## Media

A file part's `uri`, and a profile's `picture`, is `media/<id>`, `<id>` 16
lowercase hex digits: a URL relative to the session's pull address, whether the
session pulls or pushes. It resolves to `GET /sessions/{session}/media/{id}`, with
the same bearer.

- The bytes are there until the item naming them is acknowledged; then
  `404 gone`. A consumer fetches what it wants before it acknowledges.
- `media.fetch: "eager"`: the bridge downloads at intake (admitted chats only)
  and keeps the bytes with the item. A medium over `max_bytes` arrives as
  `media_placeholder`, the reason in `status`.
- `media.fetch: "lazy"`: the bridge downloads on the `GET`. An expired platform
  reference is renewed by the bridge. A flood answers `429`.
- `?max_bytes=N` answers `413 too_large` with `{size}` for anything larger, on both: no
  byte of it is sent, nor downloaded where the bridge does not hold it yet.
- `Content-Type` is the file's type and `Content-Disposition` its name. The sender writes
  both, and one header that a client cannot read can cost it the whole answer. So a type
  that is no media type, or is not all printable ASCII, or is over 255 characters, is
  answered as `application/octet-stream`; and a name with a control character, or over 255
  bytes, is left out. The item's `mime_type` and `name` are still the sender's own words:
  check them before putting them in a header, a path or a page.
- No `media` among the capabilities: the server hands over no files. Each arrives as
  `media_placeholder` (`type: "data"`), its `file` with `mime_type`, `name` and `size`
  as far as they are known and no `uri`, its caption in `text`, and what the server
  knows of its content in `artifacts` ([Items](#items)).
- History media: a bridge that cannot fetch them (WhatsApp's are often gone from
  its CDN) sends `media_placeholder`.
- A `GET` may wait. Where `media.fetch` is `lazy` it waits for the platform. Where
  the bridge holds a file in memory as it answers it (WhatsApp) it waits for other
  reads: a file up to 4 MB for others as small, a larger one for the larger ones
  asked before it. A reader that takes nothing of its file for 10 seconds is cut
  off, and on WhatsApp so is one that takes 10 minutes over it. So give the `GET` of
  a large file minutes, and ask again for one that failed before acknowledging its
  item: the file is there until then, and gone after.

## Intake and delivery guarantees

**At least once, from intake to acknowledgement, for messages and history.**
Intake is the moment the platform hands the bridge an event. The bridge tells
the platform it has the event only after the item is written; until the
consumer acknowledges it, or the window evicts it with a `gap`, it is owed.

What the platform takes as delivered on receipt, before the bridge has written
it, is not owed again: WhatsApp's receipts, a group's notifications (its
change, the account joining it, its picture), calls, the account's own view of
its chats (app state) and its blocklist. A write of one that fails is
tried again in the bridge, briefly; one still not written is reported by an
`intake` gap naming its chat and how many lines were lost, never lost in
silence.

| | WhatsApp (whatsmeow) | Telegram (gotd) |
|---|---|---|
| Where intake is | A message decrypted | An update applied |
| What holds it until it is written | whatsmeow's decrypted-event buffer: the plaintext waits in the store, for seconds, until the bridge's handler reports it written. A failed write leaves it there, and the platform's redelivery replays it: the session reconnects once the store takes writes again, so it comes then. | The update state (pts, qts, seq, a channel's pts), stored only after the handler. The handler retries its write until it lands, and never fails. |
| Acknowledged on receipt | Receipts, a group's notifications, calls, app state, the blocklist: retried, then an `intake` gap | Nothing |
| Held in memory only | Nothing: a reconnect's offline queue is held in the store | Nothing |
| Plaintext at rest | Seconds, in the buffer, on the bridge's disk | None outside the stream, but for what waits until its chat can be judged ([How a rule judges](#how-a-rule-judges)), for the session's window at most |

One event that can never be written (its conversion fails every time) is
dropped after five tries, with an `intake` gap naming its chat, so it never
holds up the events behind it. A history sync let go the same way names the
chats it held and how many messages when it was fetched; one never fetched
names only when, in any chat.

A consumer deduplicates:

- **Messages, edits, revokes, statuses** by external id. A crash between a
  consumer's read and its next `after` delivers them again, as does a post whose
  answer was lost, and a history read that overlaps live traffic.
- **Room lines, `chat_seen`, words**: they state a fact, so applying one twice
  changes nothing.
- **Its own sends**: on Telegram the echo arrives on the stream, under the external id
  the dispatch answered and with its `timestamp`, if it answered one. WhatsApp returns
  nothing to the device that sent it, so what the bridge sends there does not come on the
  stream, only its statuses do; what the phone sends does. That is certain of a direct
  chat, where the bridge's library encrypts nothing for its own device; of a group it is
  how WhatsApp is known to behave, and neither was tried with a real number. A server
  that serves this contract in front of a bridge may hand a send back on either platform.
  So a consumer merges its own send by its `external_id` if it comes, before or after the
  dispatch is answered, and never waits for it.

## Driving a session

What a consumer such as a CRM runs per session, and the call each loop makes:

| Loop | When | Call |
|---|---|---|
| Stream | Long poll, `wait` about 25 s. With `push`, none: the bridge posts | `POST …/pull` |
| Rule | When its scope changes or the echoed `filter_revision` differs; at its start; on `connected`; on a group's upgrade; before a history request | `PUT …/filter` |
| Candidates | Each `chat_seen` entry; the full list on the user's command | none (the feed); `GET …/chats` |
| Members | Periodically, per group | `GET …/chats/{chat}/members` |
| Chats' pictures | A chat newly watched; another `picture_id`; a room line's `picture` | `GET …/chats/{chat}/picture` |
| People | A new person, a changed picture | `GET …/people/{peer}`, `…/picture` |
| Own profile | On the `profile` word | `GET …/people/self` |
| History | A chat newly watched; a `gap` | `GET …/messages` or `POST …/history` |
| Health | Hourly | `GET /sessions/{session}` |
| Sends | Its outbox | `POST …/dispatch` with `Idempotency-Key` |

A `429` tells a periodic pass to skip and a send or a history read to wait.

## Operations a consumer sees

### Sealing

A bridge seals each session's long-term keys with a pluggable sealer. The
operator chooses it:

| Env | |
|---|---|
| `SEALER` | `kms`, `file`, or unset for none |
| `SEALER_KMS_KEY` | `kms`: the key's resource name, `projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>`. The process needs an identity allowed to encrypt and decrypt with it. |
| `SEALER_KEY_FILE` | `file`: a file holding a 32-byte key |

- **What is sealed.** WhatsApp: the device's noise key, identity key, signed
  pre-key and its secret. Telegram: the session gotd keeps as a whole, which
  holds the auth key of each data center the account has reached. Each is
  bound to its session, `<owner>/<address>`.
- **What is not.** Signal sessions, pre-keys, app-state keys, update state and
  the stream's content. These rely on the disk's own encryption.
- **Configured on an existing store**, the bridge seals the keys it finds on
  its next start. Before a sealer is removed, `bridge unseal` writes them back
  in the clear.
- **Keys that do not open are never used.** A session whose keys the sealer
  cannot open (a key file missing, the KMS refusing), or the database cannot
  read, is not connected: its state is `locked`, its consumer hears
  `disconnected` with `cause: "keys_unavailable"` once, its calls that need the
  keys (sends, reads, a logout) answer `503 keys_unavailable`, and the bridge
  tries again every 5 minutes. Its stream, rule and window are read and written as ever. It is
  never logged out, its keys never replaced: connecting without them would
  cost the session. Only its owner pairing the account again ends it, as any
  pairing again does. Its device cannot be logged out without its keys: open-bsp-gotd
  does it at the first start that opens them, and open-bsp-whatsmeow forgets it.

### One process per store

A session used by two processes at once is revoked for good on Telegram
(`AUTH_KEY_DUPLICATED`), and on WhatsApp each of the two takes the other's place. So a
bridge takes an exclusive lock on its store before it opens any session, and holds it
for its life: a Postgres advisory lock, or a lock file beside SQLite. A second process
waits until it holds the lock: on SQLite it listens on nothing meanwhile, and on
Postgres it answers `503 standby` to everything. A deploy therefore stops the old
process before the new one serves; the consumer's calls fail for a few seconds, then it
hears the `disconnected` the old one wrote as it stopped, and `connected`. On Postgres a
process that ended without letting the store go (it was killed, or its connection
dropped) is given 10 seconds more, since it may be running still: it takes at most 9 to
notice, and stops. One that was frozen for longer than that (its machine paused, its
container stopped) stops the moment it wakes, without asking. A connection may be cut
with Postgres hearing nothing of it: the bridge has it end the session, and the lock with
it, after 30 seconds of silence. A Postgres older than 14 cannot, and there the lock lasts
as long as the server's TCP does, two hours unless somebody set less.

On Postgres the lock belongs to one server session. A pooler in transaction mode gives
each statement whichever session is free, so there the lock keeps nobody out, and can
stay with the pooler after the bridge ends. A bridge does not start behind one: it says
why, and ends with exit code 1. `DATABASE_URL` names Postgres itself, or a pooler in
session mode.

The lock keeps out no copy of the store that runs elsewhere. WhatsApp's `replaced` says
that there is one, if the other connection outlives a two-minute grace.

Sessions start with a few seconds of jitter each, so a restart does not burst
the platform.

### Moving a session: import, start, release

Where `sessions.import` and `sessions.release` are declared, a live session
moves between holders without pairing again.

`POST /sessions/import`:

```json
{
  "owner": "acme",
  "address": "777000111",
  "agent_id": "",
  "delivery": "pull",
  "window_hours": 72,
  "filter": {"revision": "9f2c41d0", "mode": "none", "watch": ["-4123456789"], "ignore": []},
  "auth": {"dc": 2, "auth_key_sealed": "<base64>"},
  "state": {"pts": 18231, "qts": 0, "date": 1765965000, "seq": 412,
            "channels": [{"id": 1234567890, "pts": 99120, "access_hash": "-6417323312212361234"}]}
}
```

→ `201 {"session": "777000111@acme", "state": "stopped"}`

- `auth` is one of two: `auth_key_sealed`, the account's key on its data center
  `dc`; or `session_sealed`, its last holder's gotd session as a whole. Either is
  encrypted to the bridge's own sealer, bound to `<owner>/<address>`, so the key
  never crosses the network in the clear. A bridge with no sealer takes `auth_key`
  or `session` instead, and each bridge refuses the other's (`422 invalid`).
- `state` is where the last holder was in the platform's updates. Without it the
  session starts from the moment it is started, and what was said between the two
  is not delivered.
- An import brings no history: `history_since` and `no_history` are ignored, and what a
  pairing's history had yet to bring where the session was is not asked for here. A chat's
  is asked for by itself ([History](#history)).
- `address` is the account's, as its pairing would answer it; `delivery`,
  `webhook_url`, `limit`, `window_hours`, `filter` and `agent_id` are a pairing's.
  Whose the keys are, the platform says when the session first connects, since its last
  holder may be on them until then. Another account's end the session there, with
  nothing of that account read: `logged_out`, `cause: "unlinked"`. Delete it and import
  it under its own address. Until the platform has said that the keys are the account's,
  the bridge logs nothing out with them, whether the session is deleted or the account
  is paired over it.
- An imported session starts `stopped`, and stays so across the bridge's own
  restarts. The consumer stops its own copy first, then calls `POST
  /sessions/{session}/start`, which answers the session; `connected` follows, and
  the platform's catch-up runs from `state`. A session already started is answered
  as it is.
- A session that exists answers `409 session_exists`, and so does a key another
  session of the bridge has, whoever its owner: two clients on one key cost the
  account its authorization. Keys that are not this
  bridge's, or not this session's, are `422 invalid`; a sealer out of reach, `503
  keys_unavailable`.

`DELETE /sessions/{session}?logout=false` releases the session: the bridge
closes its client, waits until it is closed, and forgets the session without
logging it out. It answers `200` only then, so another holder may open it. What
the session owes stays readable, as at a logout. Where `sessions.release` is
not declared, it answers `501`.

## Lifecycle words

Each word is a stream item of `type: "event"`, in its place among the batches.
Besides whose it is, it carries `id`, its own and the same however often it is
delivered, and `timestamp`, when it was said.

| Word | `extra` | WhatsApp | Telegram |
|---|---|---|---|
| `connected` | `device` on a pairing, none on a reconnect | yes (`device_jid` too, contract 1) | yes |
| `disconnected` | `cause` when it is not a dropped link: `keys_unavailable` | The socket dropped, and whatsmeow redials; or the bridge stopped, heard once it is back | The connection dropped, and gotd redials; or the bridge stopped, heard once it is back |
| `logged_out` | `cause`; `reason`, the platform's own code, if it said one | `unlinked` (from the phone, or its device is gone from the store), `replaced` (the owner paired the account again, delivered elsewhere, from or to contract 1's push: the new pairing speaks for it) | `revoked` (`AUTH_KEY_UNREGISTERED`, `SESSION_REVOKED`), `expired` (`SESSION_EXPIRED`), `duplicated` (`AUTH_KEY_DUPLICATED`), `deleted` (`USER_DEACTIVATED`), `unlinked` (its keys are gone from the store, or are another account's than its import said) |
| `temporary_ban` | `code`, `expire` (seconds) | yes | none |
| `banned` | | none | `USER_DEACTIVATED_BAN` |
| `restricted` | | none | `FROZEN_METHOD_INVALID`: reads work, sends do not |
| `replaced` | | Another connection took the session over, said after a two-minute grace | none: [one process per store](#one-process-per-store) |
| `client_outdated` | | WhatsApp refuses this client, once a process | none |
| `profile` | `name`, `username` and `profile`, the account's own, as `GET …/people/self` answers them ([People](#people)) | yes | yes |
| `gap` | `cause`, `from`, `to`, `count`, `chats` | yes | yes |
| `history_done` | `request`, `chat`, `messages`, `reason` | yes | yes |

A consumer ignores a word it does not know. Telegram pushes nothing when a
session is ended elsewhere: the bridge says `logged_out` when its next call is
refused.

## Contract 1

A bridge that served contract 1 keeps serving it, so a consumer moves to
contract 2 when it chooses:

- **Its routes stay:** `POST /sessions`, `GET /sessions/pending/{id}`,
  `POST /dispatch`, `GET /sessions/{address}`, `DELETE /sessions/{address}`,
  `POST /sessions/{address}/pull`, `GET /sessions/{address}/media/{id}`,
  `GET /contacts/{address}`, `GET /profiles/{address}/{peer}`, and
  `/groups/{address}`. They name a session by address while one owner holds it
  ([Naming a session](#naming-a-session)).
- **Without `Bridge-Contract: 2`** their errors are plain text, and a rate limit
  is `503`; `/groups` passes WhatsApp's own refusal through, as v0.3.0 did.
- **Its push stays.** A number paired without `Bridge-Contract: 2` is delivered as
  v0.4.1 does. There `webhook_url`, or the bridge's own `OPENBSP_URL`, is a base: a
  batch is posted to `/whatsapp-web-webhook` under it, a medium before its batch to
  `/whatsapp-web-webhook/media`, and a word to
  `/whatsapp-web-management/sessions/events`. Pairing the number again with
  `Bridge-Contract: 2` moves it to the stream, and so does a
  [`PATCH`](#changing-a-session) that names its `webhook_url`, with nothing scanned.
  Either way, what it was still owed as before goes to the address it had. Until then
  the session answers `delivery: "push"` with no `webhook_url` and no `limit`, which is
  how a consumer tells it from one on the stream.
- **Its fields stay:** `organization_id` beside `owner`, `session_id` beside
  `pairing`, `device_jid` on `connected`, `connected` and `logged_in` on a
  session.
- **What contract 2 adds rides along unasked.** `chat_seen`, `gap`,
  `history_done`, `filter_revision` and `session` reach a contract 1 consumer,
  which ignores what it does not know.

A bridge born on contract 2 serves only contract 2.

## Since 2.4

What contract 2.5 adds to 2.4, which open-bsp-gotd v0.4.0 serves. A consumer of 2.4 goes
on working, and is wrong about nothing for not knowing it.

| | WhatsApp | Telegram |
|---|---|---|
| `conversation_announce` on a message and an edit, and `announce` in a chat's facts and in the list of chats: whether only a group's admins may send ([Items](#items)) | yes. At 2.4 a room line alone says it, as it moves | the same |

## Since 2.3

What contract 2.4 adds to 2.3, which open-bsp-gotd v0.3.0 serves. A consumer of 2.3 goes
on working, and is wrong about nothing for not knowing them.

| | WhatsApp | Telegram |
|---|---|---|
| `name` and `username` beside `profile` on the `profile` word ([People](#people)) | yes. At 2.3 `GET …/people/self` alone says them | the same |
| `birthday` in a profile ([People](#people)) | never | when it shows the account one |
| A `reaction` that the platform tells of with an edit of its message, with a message that was missed, or, in a direct chat, without naming who left it ([Items](#items)) | as at 2.3 | yes, the account's own from its other devices among them. At 2.3 these go unsaid |
| An edit that leaves its message as it was delivered ([Items](#items)) | as at 2.3 | not said. At 2.3 a reaction to a message that was edited before says that edit again |

## Since 2.2

What contract 2.3 adds to 2.2, which open-bsp-whatsmeow v0.6.0 and open-bsp-gotd v0.2.1
serve.

| | WhatsApp | Telegram |
|---|---|---|
| `history.at_pairing`, and with it `history_since` and `no_history` ([History](#history)) | as at 2.2 | yes. At 2.2 it is `false`, both fields are ignored and a pairing brings nothing. **A pairing that names neither now brings 60 days** |
| `request` on a history request's `409 in_flight` ([History](#history)) | no | yes |

## Since 2.1

What contract 2.2 adds to 2.1, which open-bsp-whatsmeow v0.5.0 serves. A consumer of
2.1 goes on working, and is wrong about nothing for not knowing them.

| | WhatsApp | Telegram |
|---|---|---|
| `GET …/chats/{chat}/picture`, and the key `chats.picture` ([Chats](#chats)) | yes | yes |
| `picture_id` on a chat ([Chats](#chats)) | absent: the id comes with the picture alone | on every group and channel the bridge has heard of |
| `bot` on a member ([Members](#members)) | `true` on its own assistant, else absent | on everybody Telegram names |
| `saved` on a contacts line ([People](#people)) | never: the name is always the person's own | when the name is the account's for them. At 2.1 the line does not say which of the two it is |
| `kind` where a chat is made, and the key `chats.create` ([Making a channel](#making-a-channel)) | yes | yes |
| `limit` of a session that is posted to ([Pairing](#pairing)), and `webhook_url` and `limit` in its answer ([A session](#a-session)) | yes | yes. At 2.1 a pairing's `limit` is ignored, and a post has 20 items at most |
| `delivery`, `webhook_url` and `limit` in a `PATCH` ([Changing a session](#changing-a-session)) | yes | yes. At 2.1 they are ignored: it answers `200`, and the answer has no `limit` |
| `paired_at` on a session ([A session](#a-session)) | yes | yes |
| The headers of a file, whatever its sender wrote as its type and name ([Media](#media)) | always readable. At 2.1 they are the sender's words, which a client may refuse with the whole answer | the same |
| `503 upstream` ([Errors](#errors)) | yes. At 2.1 it is `503 not_connected` too, and `connected` in `GET /sessions/{session}` tells the two apart | the same |
| `timestamp` on a dispatch's answer ([Dispatch](#dispatch)) | yes. At 2.1 nothing says it | yes. At 2.1 only its line on the stream has it |
| `text` in `left_out`, for words that had no place in what was sent ([Dispatch](#dispatch)) | yes. At 2.1 they are dropped and nothing says so | the same |
| `sessions.import` with nothing to enable, and no `403 import_disabled` ([Moving a session](#moving-a-session-import-start-release)) | never declared | yes. At 2.1 the operator sets `ALLOW_IMPORT=1`, or it is declared `false` and answers `403 import_disabled` |
| A start refused behind a pooler in transaction mode ([One process per store](#one-process-per-store)) | yes, with the lock on Postgres itself. At 2.1 there is none: stop the old process before the new one starts | yes. At 2.1 the bridge starts there, with a lock that holds nothing |

## Since 2.0

What contract 2.1 adds to 2.0. Each is a field, a word's reason, an answer or a
capability key beside what 2.0 has, so a consumer of 2.0 goes on working and this is
a minor version. It does not go on understanding everything, though. Four of these
say something a 2.0 consumer misses, and is wrong about without:

- **`up_to`**: it marks one message read, and leaves unread every one before it.
- **`address`**: it takes a Telegram session's address for the account's phone number,
  which `phone` says.
- **`file` on an edit**: it keeps the old picture under the new words.
- **`202 {"asked": true}`**: it takes a join that was asked for as one that was made.

All four come only from a platform that has them, so a consumer meets them on
Telegram and not on WhatsApp. It should know them before it reads a Telegram
session.

**Served by both.** open-bsp-whatsmeow v0.4 serves 2.0, and v0.5.0 is its first
that serves these:

| | |
|---|---|
| `formatting` ([Formatting](#formatting)) | The capability key alone: `inline` |
| `feeds` ([GET /capabilities](#get-capabilities)) | The capability key alone: all eight |
| `phone` on a session and in the `paired` answer ([A session](#a-session)) | |
| `session` beside the items of a pull ([Pull](#pull)) | At 2.0 in each item alone |
| `self` in a rule's `watch` and `ignore` ([The rule](#the-rule)) | |
| `interactive` under a file, and `action` on a button that needs the platform's app ([A bot's buttons](#a-bots-buttons)) | |
| `conversation_name` on an edit | 2.0 promised it |
| Push ([Push](#push)) | The session's stream, posted. At 2.0 it is delivered contract 1's way ([Contract 1](#contract-1)); a number paired so stays so until it is paired again |
| `webhook_url` is required with `push`, and is an `http` or `https` address ([Pairing](#pairing)) | At 2.0 a base, any absolute URL, with the bridge's own when absent |
| `id` and `timestamp` on every word ([Lifecycle words](#lifecycle-words)) | |
| What is said of a message while WhatsApp empties its queue comes after it ([Delivery](#delivery)) | At 2.0 an edit, a revoke or a status could come first |
| A cursor the session was never answered ([Pull](#pull)) | It acknowledges nothing. At 2.0 it deletes all that is below it. In v0.4.1 |
| Who waits for a file and who is cut off, and what becomes of one over 100 MB or that stops moving ([Media](#media)) | In v0.4.1 |
| `logged_out` of a session whose device or keys are gone from the store ([A session that ended](#a-session-that-ended)) | In v0.4.1 |
| `504 unconfirmed`, with no `sent` ([Idempotency](#idempotency)), on a room change too ([Rooms](#rooms)) | At 2.0 a send whose answer was lost is a `503` with `sent: false`, though it may have gone out, and a room change a `503` that invites a second group |
| Another `media_url` or `engaged_until` under a key is the same send ([Idempotency](#idempotency)) | `media_url` in v0.4.1 |
| `left_out` on a dispatch's answer ([Dispatch](#dispatch)) | |
| `413 too_large` on a body over 4 MB, and `404 not_found` and `405 method_not_allowed` as JSON on what is no route ([Errors](#errors)) | |
| `by` on a status ([Items](#items)) | At 2.0 only the message's id tells who read it |
| `voice`, `round` and `animation` on a file ([Items](#items)) | WhatsApp says all three |
| `+<E.164>` for a person, in a dispatch and among a group's members ([Principles](#principles)) | At 2.0 in paths alone; `422` elsewhere |
| `address` as it was asked for, in `not_added` and `not_removed` ([Seats](#seats)) | At 2.0 the number as WhatsApp files it |
| `422 invalid` for a rule that names what nothing can match ([The rule](#the-rule)) | What is neither a number, a JID nor `self` |
| A send into a chat written another way than the platform files it, on `ignore` there, is refused ([Watch it first](#watch-it-first)) | At 2.0 the first spelling admitted is enough |
| `max_bytes` on a media `GET` ([Media](#media)) | At 2.0 on a bridge that downloads on demand |

**Served by neither**, for a server that needs them: `artifacts` on a part
([Items](#items)), what one that hands over no files sends ([Media](#media)), and a
session name of the server's own ([Naming a session](#naming-a-session)). A consumer
that builds the name, as 2.0 has it, gets `404 unknown_session` from such a server.

**Served by Telegram alone**, whose platform has them; open-bsp-whatsmeow sends none
and answers none:

| | |
|---|---|
| `entities` on a text, a caption, an edit and a dispatch ([Formatting](#formatting)) | WhatsApp's are in the text |
| `up_to` on a status ([Items](#items)) | WhatsApp says each message |
| `quote`, `forwarded_from`, `via_bot`, and `file` on an edit ([Items](#items)) | |
| A dispatch that forwards the message itself, and is refused out of a chat on `ignore` ([Dispatch](#dispatch), [Watch it first](#watch-it-first)) | WhatsApp sends the content it is given, marked as forwarded |
| `rich` ([Documents](#documents)) | |
| `row` on a button, the forms `inline_keyboard` and `reply_keyboard`, a press's `answer` ([A bot's buttons](#a-bots-buttons)) | |
| `poll_tally`, and `public` and `closed` on a poll ([Items](#items)) | WhatsApp's votes each name their voter |
| `service` on a room line ([Items](#items)) | |
| `username` on a chat, a room line, a mention and a contact, `conversation_username`, `sender_phone`, `sender_bot`, `edited_at` | |
| `filter.followed_channels`, and `chat_seen` with no rule ([How a rule judges](#how-a-rule-judges)) | |
| A group whose size cannot be read yet waits, where the rule asks for it, for the session's window at most ([How a rule judges](#how-a-rule-judges)) | On WhatsApp it passes meanwhile, whatever its size, as at 2.0 |
| `email_code_unsupported`, a pairing's reason ([When pairing fails](#when-pairing-fails)) | |
| `202 {"asked": true}` on a join ([Rooms](#rooms)); a dispatch's `404 unknown_peer`, and `501` while the account is restricted ([its errors](#errors-1)) | |
| `session_sealed` and `session` in an import's `auth`, and what its refusals and `start` answer ([Moving a session](#moving-a-session-import-start-release)) | |
| `ended`, and `start` and `DELETE` on a session the platform ended ([A session that ended](#a-session-that-ended)) | WhatsApp's keys are gone with the device |
| gotd's session sealed as a whole ([Sealing](#sealing)) | |
