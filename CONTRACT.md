# Contract

What the bridge delivers to its consumers, and what each Telegram update
becomes on the way. What the bridge takes from them (`/sessions`, the filter,
`/pull`, the reads, `/dispatch`) is [API.md](API.md), bridge contract 2.1,
shared with open-bsp-whatsmeow; this document is Telegram's own part of it.

The tables below are the reference. A change to what the bridge sends changes
its row in the same commit. A cell marked **gap** breaks one of the rules
below.

This document comes before the code: it says what the bridge is to do, and the
code is written to it. Until then the bridge serves `GET /capabilities` alone
(README). The choices it makes that no decision settled are listed at the end
([Provisional choices](#provisional-choices)).

open-bsp-whatsmeow's `CONTRACT.md` keeps a column for each consumer. None reads
this bridge yet: the first, a CRM's Telegram sensor, keeps its table beside its
own code, and liquen's Telegram connector would keep one beside its own. This
document holds the bridge's column alone.

## The wire

- **Pull, in this release.** A session's stream is read with
  `POST /sessions/{session}/pull` (API.md, Pull): batches and lifecycle words,
  in the order they happened. Push, posting to OpenBSP's receivers, comes in a
  later release, and `delivery` says so when it does.
- **A batch** carries `messages`, `statuses`, `contacts`, `rooms`, `edits`,
  `revokes`, `typing` and `chat_seen`; `history: true` and `request` mark a
  history request's batches.
- **Media are fetched lazily.** A file part's `uri` is `media/<id>`; the bridge
  downloads from Telegram when the consumer asks for it, renews a file
  reference Telegram let expire, and keeps nothing once the item naming it is
  acknowledged (API.md, Media).
- Every batch carries `session`, `<address>@<owner>`, and every word `session`,
  `owner`, `organization_id` and `address`.

## Telegram's numbers

**Chats** are Telegram's marked ids, the spelling Telegram's own clients and
Bot API use:

| Chat | Address | `kind` |
|---|---|---|
| A person, a bot, the account's own chat (Saved Messages) | the user's id, `777000111` | `direct` |
| A basic group | `-` and its id, `-4123456789` | `group` |
| A group Telegram has moved to a new id ([upgrades](#room-lines)) | `-100` and its id | `group` |
| A broadcast channel | `-100` and its id, `-1001234567890` | `channel` |

Telegram has no broadcast lists, so no chat is of kind `list`.

**People** are their user id. A person's `@handle` rides as `sender_username`
and `username`; their phone number only where the chat itself shows it (a
contact card). An item never carries an access hash, a file reference, a
thumbnail, or the phone numbers Telegram hands the account for its contacts.

**Messages** are numbered by Telegram per account in direct chats and basic
groups, and per chat in `-100` chats. A message's `external_id` is
`tgd.<address>.<chat>.<id>`: one per message per session. Two accounts that see
one message in a `-100` chat agree on its chat and id; in a basic group they
agree on neither, and a consumer that merges accounts there keys the message
by what every account sees alike (the [`mapping`](mapping) package).

**Times** are RFC 3339, in UTC, from Telegram's seconds.

## Two kinds: content and room lines

**Content** is something someone says in the chat: a message (`messages`), or
an action on one (`edits`, `revokes`, `statuses`, a reaction). **A room line**
is a change to the chat itself: who is in it, its name, its settings, a call, a
pin, how the account's own app shows it. On Telegram, a service message
(`messageService`) is a room line; so is every update that changes a chat
rather than saying something in it.

The meaning decides the kind, not the way it arrives: a pin arrives as a
service message and is a room line. What the bridge cannot read has no known
meaning, so there the way it arrives decides: an unread medium is content
(`unsupported`), an unread service action is a room line (`unknown`).

## The bridge: sends or drops

- **Sends** includes what the bridge cannot read: `unsupported` with a `type`
  for content, `unknown` with the action's name for a room line. Nothing it
  receives passes unnamed.
- **Drops** only for one of three reasons, named in the row: **no content** (a
  counter, a client setting, a duplicate of what another update says),
  **not a conversation** (a story, a secret chat the bridge never opened), or
  **refused**: the session's rule refuses the item's chat (API.md, The filter),
  which then yields nothing but its `chat_seen`. Every drop but a refusal is
  logged.

## Messages (content)

`updateNewMessage`, `updateNewChannelMessage` and the short updates
(`updateShortMessage`, `updateShortChatMessage`), live and in history.

| Item | Bridge |
|---|---|
| Text (`message` with no media) | sends `text`, its formatting as `entities` ([Formatting](#formatting-entities)) |
| Photo (`messageMediaPhoto`) | sends `file`, kind `image`, `image/jpeg`, the largest size; the caption as its text, with `entities` |
| Document (`messageMediaDocument`), by its attributes: a voice note (`documentAttributeAudio`, `voice`) | sends `file`, kind `audio`, `voice: true` |
| … music (`documentAttributeAudio`) | sends `file`, kind `audio` |
| … a video, a round video (`round_message`), an animation (`documentAttributeAnimated`, a GIF) | sends `file`, kind `video` (`round: true`, `animation: true`) |
| … a sticker (`documentAttributeSticker`; animated or video stickers too) | sends `file`, kind `sticker` |
| … any other document | sends `file`, kind `document`, named by `documentAttributeFilename` |
| A medium Telegram no longer holds (`photoEmpty`, `documentEmpty`) | sends `media_placeholder`, the reason in `status` |
| A self-destructing photo or video (`ttl_seconds`) | sends `unsupported` `viewOnce`, as WhatsApp's view-once |
| Location (`messageMediaGeo`) | sends `location` |
| Live location (`messageMediaGeoLive`) | sends `location`, `live: true`, `period`; its later points are hidden edits, and drop: no content of their own |
| Venue (`messageMediaVenue`) | sends `location`, with `name` and `address` |
| Contact (`messageMediaContact`) | sends `contacts`: its vCard, else its name and number |
| Poll (`messageMediaPoll`) | sends `poll`: `question`, `options`, `selectable_count` (1, or 0 for multiple answers), `quiz` |
| A poll's tally (`updateMessagePoll`) | sends `poll_vote`: `results`, votes per option with no voters, and `selected`, the account's own answer when it has one; no sender, since Telegram counts votes without saying whose |
| Dice (`messageMediaDice`) | sends `unsupported` `dice`, its emoji and value |
| A link preview (`messageMediaWebPage`) | sends the text alone: the link is in it, and the preview drops: no content of its own |
| Game, invoice, giveaway and its results, a story shared (`messageMediaStory`), paid media, a checklist, any other medium | sends `unsupported`, `type` its kind (`game`, `invoice`, `giveaway`, `story`, `paidMedia`, …) |
| An album (`grouped_id`) | each photo or video is a message of its own, the caption on the one that carries it; the album itself is no message, as on WhatsApp |
| A post in a channel (`post`) | sends, `conversation_broadcast: true`; the channel is its sender, its signature (`post_author`) the `sender_name`; a post in a channel the account runs is the account's own |
| A message sent as a channel, or as the group by an anonymous admin (`from_id` a channel, or none) | sends, its sender that channel or the group |
| A bot's message with buttons (`reply_markup`) | sends the message; the buttons are not sent yet, **gap** (WhatsApp's `interactive`) |
| A reply to a story (`messageReplyStoryHeader`) | sends it, **gap**: `re_message_id` is absent, a story being no message |
| `messageEmpty` | drops: no content |
| A message in a secret chat (`updateNewEncryptedMessage`) | drops: not a conversation: a secret chat lives on the device that opened it, and the bridge opens none |
| A story (`updateStory`) | drops: not a conversation |
| History: everything above | as live, `history: true`; the reactions a message carries come as `reaction` rows, each `added`; media fetched on demand as live |

## Message fields

The bridge sends each field when it knows it.

| Field | From |
|---|---|
| `sender_address` | the author's user id (`from_id`); absent when the account wrote it (`out`) |
| `sender_name` | the author's first and last name as the update carries them; a post's signature |
| `sender_username` | the author's `@handle`, without `@` |
| `sender_picture` | `{id, visibility: {personal, min, contact, mutual}}`, from the author's photo as the update carries it |
| `sender_saved` | the author is in the account's contacts (`contact`) |
| `conversation_name` | the chat's title; a direct chat's peer's name |
| `conversation_members` | a basic group's `participants_count`, always on the update; a `-100` chat's when the update carries it, else one read of the chat (`channels.getFullChannel`) at most daily |
| `conversation_admin` | the account is the chat's creator or one of its admins |
| `conversation_broadcast` | a broadcast channel |
| `conversation_community` | never: Telegram has no communities |
| `muted`, `archived` | the account's view of the chat: its notification settings (`mute_until` in the future), and its folder (1, the archive) |
| `status` | absent live; explicit on the account's own sends' echoes and in history |
| `content.entities` | [Formatting](#formatting-entities) |
| `content.mentions` | each person the text names: a `mention` entity with `address`, by address; an `@handle`, by `username`; the account itself when Telegram flags the message `mentioned` |
| `content.forwarded`, `content.forwarded_from` | `fwd_from`: `forwarded: true`, and `forwarded_from: {address?, name?, date}`, the person or channel it came from when Telegram says, else only the name its author hides behind |
| `content.re_message_id` | `reply_to_msg_id`, as the external id of the message replied to, in another chat's numbering when `reply_to_peer_id` names one |
| `content.via_bot` | `via_bot_id`: the bot an inline message came through |
| The quote of a reply (`quote_text`) | not sent, **gap** |
| A message's topic (`reply_to_top_id`, `forum_topic`) | not sent, **gap**: the contract has no topics |
| `ttl_period`, a message's own expiry | not sent: the chat's timer is a room line |
| Views, forwards and replies counters | drops: no content, counts frozen at arrival |
| Batch `history`, `request` | as API.md |

### Formatting entities

| Telegram | `type` |
|---|---|
| `messageEntityBold`, `Italic`, `Underline`, `Strike`, `Spoiler`, `Code` | `bold`, `italic`, `underline`, `strike`, `spoiler`, `code` |
| `messageEntityPre` | `pre`, with `language` |
| `messageEntityTextUrl` | `link`, with `url` |
| `messageEntityBlockquote` | `quote`, `collapsed: true` when folded |
| `messageEntityMentionName` | `mention`, with `address` |
| `messageEntityMention` (`@handle` in the text) | `mention`, no `address` |
| `messageEntityUrl`, `Email`, `Phone`, `Hashtag`, `Cashtag`, `BotCommand`, `BankCard` | `url`, `email`, `phone`, `hashtag`, `cashtag`, `bot_command`, `bank_card` |
| `messageEntityCustomEmoji` | `custom_emoji`, with `id` |
| `messageEntityUnknown` | drops: no content |

A dispatch takes the same types. A `mention` with `address` goes out as the
person named, which needs the bridge to have met them; one it has not met goes
out as plain text. The kinds Telegram finds in text by itself (`url`, `email`,
`hashtag`, …) need not be sent.

## Actions on messages (content)

| Item | Bridge |
|---|---|
| Edit (`updateEditMessage`, `updateEditChannelMessage`, with `edit_date`) | sends `edits`: the new text and its `entities`, `original_message_id` the original's external id; a changed medium is not sent, **gap** |
| An edit with no `edit_date`, or `edit_hide` (a live location's next point, a tally or a count Telegram sends as an edit) | drops: no content of its own |
| Delete in a direct chat or a basic group (`updateDeleteMessages`, ids alone) | sends `revokes`, the chat found in the bridge's index of the messages it admitted (kept 30 days); `conversation_address: null` when the index has no such id (`revokes.chatless`) |
| Delete in a `-100` chat (`updateDeleteChannelMessages`) | sends `revokes`, with the chat |
| Reactions (`updateMessageReactions`): the message's whole set | sends a `reaction` per change against the set the bridge last saw on that message: `action: "added"` for a person's new emoji, `"removed"` for one they took back, dated from `recent_reactions` |
| … a set Telegram gives as counts (`min`, or fewer people named than counted) | the bridge reads it whole (`messages.getMessageReactionsList`, at most 3 pages of 100) where `can_see_list`; a set still not whole is not sent, since a person missing from it would read as a reaction taken back |
| … a custom emoji (`reactionCustomEmoji`) | `name: "custom:<document id>"`, no `unicode` |
| … a paid reaction (`reactionPaid`) | drops: no content, a payment, not a person's glyph |
| … in the account's own chat, where Telegram keeps reactions as tags (`reactions_as_tags`) | sends them as reactions, `tag: true` |
| Read: the other side read the account's messages (`updateReadHistoryOutbox`, `updateReadChannelOutbox`) | sends `statuses`, `read`, `up_to: true`, on the newest message read |
| Read: the account read on another device (`updateReadHistoryInbox`, `updateReadChannelInbox`) | sends `statuses`, `read`, `up_to: true`, on the other side's newest message read |
| A voice note listened to, a round video watched (`updateReadMessagesContents`, ids alone) | sends `statuses`, `played`, for each id the index knows |
| A channel post's comments read (`updateReadChannelDiscussionInbox`, `…Outbox`) | drops, **gap**: comments are a thread, and the contract has none |
| The account's own send answered (`updateMessageID`, `updateShortSentMessage`) | used: the dispatch's answer. The message comes back through catch-up as the account's own, under the external id the dispatch answered |

## Room lines

The bridge sends these on `rooms`, in WhatsApp's fields where the meaning is
the same.

| Telegram | Field |
|---|---|
| `messageActionChatCreate` | `created`, `name`, `joined` the founding members, `by` the creator |
| `messageActionChannelCreate` | `created`, `name` |
| `messageActionChatAddUser` | `joined`, `by` who added them (absent when they came by themselves) |
| `messageActionChatJoinedByLink` | `joined`, `reason: "invite"` |
| `messageActionChatJoinedByRequest` | `joined`, `reason: "approved"` |
| `messageActionChatDeleteUser` | `left`, `by` who removed them (absent when they left) |
| An admin made or unmade (`updateChatParticipantAdmin`, `updateChannelParticipant`) | `promoted`, `demoted`, `by` |
| `messageActionChatEditTitle` | `renamed`, `name`, `was` |
| `messageActionChatEditPhoto`, `messageActionChatDeletePhoto` | `picture: "set"`, `"removed"` |
| `messageActionPinMessage` | `pinned: true`, `message`, `by` |
| A pin lifted (`updatePinnedMessages`, `updatePinnedChannelMessages`, not `pinned`) | `pinned: false`, `message`; the pin itself drops here: no content, its service message says it |
| `messageActionSetMessagesTTL` | `disappearing`, seconds, 0 off |
| The chat's default rights (`updateChatDefaultBannedRights`) | `announce` (members may not send), `locked` (members may not change its info) |
| `messageActionPhoneCall` | `call: {state, kind, seconds}`: `ended`, `missed` or `rejected`; `audio` or `video` |
| `messageActionGroupCall`, `messageActionGroupCallScheduled` | `call: {state}`: `started`, `scheduled`, `ended` with `seconds` |
| `messageActionChatMigrateTo`, on the old id; `messageActionChannelMigrateFrom`, on the new | `moved: {to}`, `moved: {from}`: the group's upgrade. Both always pass the filter, and the new id takes the old one's verdict (API.md) |
| `messageActionHistoryClear` | `view.cleared` |
| `messageActionContactSignUp` | drops: no content, a person joining Telegram changes no chat |
| `messageActionTopicCreate`, `messageActionTopicEdit` | `unknown`, the action's name: the contract has no topics |
| Every other action (a screenshot, a payment, a gift, a boost, a theme, a bot allowed, …) | `unknown`, the action's name |
| A chat's other changes (`updateChat`, `updateChannel`: its description, its link) | used: the bridge reads the chat's facts again with its next line; nothing says what changed, **gap** |
| `updateChannelAvailableMessages` (history hidden before an id) | drops, **gap** |

The account's own view of a chat, as `view`:

| Telegram | Field |
|---|---|
| `updateNotifySettings`, for one chat | `view.muted`, `view.until` |
| `updateFolderPeers` | `view.archived` (folder 1, the archive) |
| `updateDialogPinned` | `view.pinned` |
| `updateDialogUnreadMark` | `view.read` |
| `updatePeerBlocked` | `view.blocked`, in the person's direct chat |
| The account's chat folders (`updateDialogFilter`) | drops, **gap** (WhatsApp's `labels`) |

Every line carries its chat's `muted` and `archived` marks, as a message does,
and a chat's line its `members`, `admin` and `broadcast`.

## Other feeds

| Item | Bridge |
|---|---|
| `contacts`: a person's name and `@handle`, from the people an update carries, on first meeting in a process and when Telegram says they changed (`updateUserName`) | sends `{address, extra: {name, username}}` |
| `contacts`: a person's profile, `extra.profile` (`about`, `picture_id`, `picture`, `visibility`, `read_at`), read the first time the account meets them in an admitted chat (`users.getFullUser`), again when an update carries a new photo id for them, and whenever `GET /people` asks | sends, the picture's small size through `media/` |
| `typing` (`updateUserTyping`, `updateChatUserTyping`, `updateChannelUserTyping`) | sends: `composing` while typing or choosing; `media: "audio"` while recording a voice note; `paused` on `sendMessageCancelAction`. Other actions (playing a game, watching an emoji) drop: no content |
| `chat_seen`: a refused chat, from the update's own chat (kind, title, `participants_count`, the message's date); never a read (API.md, Seen chats) | sends, only under a rule |
| Presence (`updateUserStatus`): online, last seen | drops, **gap**, as WhatsApp's |

## Session events

| Word | Bridge |
|---|---|
| `connected` | when the session's connection is up and its catch-up started; on a pairing, `extra.device` names the authorization (its `hash`, as the account's sessions list it) |
| `disconnected` | the connection dropped, and gotd redials; `cause: "keys_unavailable"` once, for a session whose keys do not open (API.md, Sealing) |
| `logged_out` | `cause`: `revoked` (`AUTH_KEY_UNREGISTERED`, `SESSION_REVOKED`), `expired` (`SESSION_EXPIRED`), `duplicated` (`AUTH_KEY_DUPLICATED`), `deleted` (`USER_DEACTIVATED`), `replaced` (its owner paired the number again, to deliver elsewhere); `reason`, Telegram's own word. Telegram pushes none of these: the bridge says it when its next call is refused |
| `banned` | `USER_DEACTIVATED_BAN` |
| `restricted` | `FROZEN_METHOD_INVALID`: reads work, and a send answers `501` (`dispatch.sends`, false on the session) |
| `profile` | the account's own, in a person's profile's shape: on its first connect in a process, daily since, and when `updateUser` names the account |
| `gap` | `window` and `intake`, as API.md; `too_long` when Telegram's catch-up was cut short: `differenceTooLong` (any chat), or a `-100` chat too far behind that the bridge could not read back |
| `history_done` | API.md |
| `temporary_ban`, `replaced`, `client_outdated` | never: WhatsApp's words |

## Pairing

By phone:

- `auth.sendCode` answers `needs_code`, `code.type` from Telegram's
  `auth.sentCode`: `app`, `sms`, `call`, `flash_call`, `missed_call`,
  `fragment`, or `email`, a code sent to the account's existing login email
  (API.md's provisional choice 3). `next_type` and `timeout` come with it;
  `{"resend": true}` is `auth.resendCode`.
- The code is `auth.signIn`. `SESSION_PASSWORD_NEEDED` answers
  `needs_password`, with `password_hint`; the password becomes the SRP proof
  `auth.checkPassword` takes, in memory.
- `PHONE_MIGRATE_X` moves the pending client to that data center: the code's
  hash is bound to it.

By QR: `auth.exportLoginToken` answers `pending`, `qr_code` a
`tg://login?token=…` link, renewed before it expires. Scanned, the token is
exported again for its result, imported on another data center when Telegram
says so (`loginTokenMigrateTo`), and a password, when the account has one,
answers `needs_password`.

| Telegram says | `status` |
|---|---|
| `sentCodeTypeSetUpEmailRequired` | `error`, `reason: "email_setup_required"` |
| `auth.sentCodePaymentRequired` | `error`, `reason: "payment_required"` |
| `sentCodeTypeFirebaseSms`, with no other way offered | `error`, `reason: "code_type_unsupported"` |
| `PHONE_NUMBER_INVALID` | `error`, `reason: "phone_invalid"` |
| `PHONE_CODE_EXPIRED` | `error`, `reason: "code_expired"` |
| `FLOOD_WAIT_X` on asking for a code | `error`, `reason: "flood"`, `retry_after` |
| `PHONE_NUMBER_BANNED` | `error`, `reason: "banned"` |
| `auth.authorizationSignUpRequired` (no account behind the number) | `error`, `reason: "rejected"`: the bridge signs no one up |
| `PHONE_CODE_INVALID`, `PASSWORD_HASH_INVALID` | `422 code_invalid`, `password_invalid`; the pairing waits for another |
| Anything else | `error`, `reason: "rejected"`, Telegram's words in `error` |

A pairing's client lives in the bridge's memory: a bridge that restarts
mid-pairing forgets it, and the consumer starts again. A pairing again by the
owner that holds the number logs the old authorization out once the new one
completes (API.md, Pairing a number again).

## Catch-up, floods and what the bridge keeps

- **Update state** (pts, qts, date, seq, each `-100` chat's pts and access
  hash) is stored by gotd's update manager after the bridge's handler returns.
  The handler writes every item durably before it returns, retrying until the
  write lands, and never fails: an error would let the state move past an
  update never written (API.md, Intake and delivery guarantees).
- **Catch-up.** On connect, gotd asks Telegram for the difference since the
  stored state. A `-100` chat too far behind (`updateChannelTooLong`) is read
  back from its history, for admitted chats only, waiting out floods; what
  cannot be read back is a `gap`, `too_long`. `differenceTooLong`, which gotd
  jumps past without a word, is watched for and said as a `gap` too.
- **Floods.** One record per account and call family: while Telegram's
  `FLOOD_WAIT_X` or `SLOWMODE_WAIT_X` lasts, every caller of that family gets
  `429` with `Retry-After`, at once. The bridge waits out 5 seconds or less on
  a read itself, and waits out every flood on intake's own reads (catch-up,
  reading a chat back), which must not fail. `PEER_FLOOD` is `422 refused`.
- **Peers.** Telegram needs an access hash to address anybody. The bridge keeps
  each person's and chat's, from every update, chat list and history page it
  sees, for the session's life. A peer it has never met answers
  `404 unknown_peer`.
- **Names an update leaves out.** A short update names its sender by id alone;
  the bridge fills the name from what it holds, else one
  `messages.getMessages` for the message, admitted chats only.
- **One process per store.** Before it opens any session the bridge takes an
  exclusive lock on its store and holds it for its life (API.md, One process
  per store): two clients on one auth key revoke it for good. Sessions start a
  few seconds apart.

## Capabilities

`GET /capabilities` declares, as API.md shows:

| Key | Telegram | Why |
|---|---|---|
| `delivery` | `pull` | Push for OpenBSP comes later |
| `pairing` | `qr`, `phone`; steps `code`, `password` | Telegram's login sends a code back, then an optional password |
| `window` | 12 hours by default, 168 at most | the operator's `WINDOW_HOURS`, `WINDOW_MAX_HOURS` |
| `filter.watch_only` | `broadcast`, `min_members` | a channel is known by its flag; a group's size rides its update |
| `chats` | list `all`; join by `link`, `handle` | Telegram keeps every chat on its servers |
| `history` | `read: page`, `request: since`; none at pairing | Telegram serves history at any time |
| `members` | roles `creator`, `admin`, `member`; `joined_at`, `invited_by`; paged | Telegram says when and by whom a member joined |
| `people` | kinds `id`, `username`, `phone`; `about`; `picture_visibility` | Telegram flags a picture as the account's own, or as one shown to contacts |
| `media` | `lazy`, until acknowledged, 50 MB at most | Telegram keeps files on its servers |
| `formatting` | `entities` | Telegram keeps formatting beside the text |
| `dispatch` | sends, idempotent | `random_id` is derived from `Idempotency-Key` |
| `revokes.chatless` | yes | a delete in a direct chat or a basic group names ids alone |
| `sessions` | `import`, `release`, while the operator sets `ALLOW_IMPORT` | moving a live session between holders |
| `words` | `connected`, `disconnected`, `logged_out`, `banned`, `restricted`, `profile`, `gap`, `history_done` | |

## Provisional choices

Choices this mapping makes that no decision settled, each with why. API.md's
own are at its end.

1. **External ids are `tgd.<address>.<chat>.<id>`**: the session's number, the
   chat and Telegram's id, which together name one message in one session
   whatever Telegram's numbering. No sender, unlike WhatsApp's: Telegram needs
   none to address a message.
2. **A reaction is one emoji added or taken back** (`action: "added"` or
   `"removed"`), not one reaction per person that replaces the last, as
   WhatsApp's: a Telegram user may hold several at once, which one replacing
   reaction cannot say.
3. **Reactions in the account's own chat are sent as reactions, `tag: true`**,
   though Telegram keeps them as tags: an agent that mirrors into Saved
   Messages reads a reaction there as an answer, and a consumer that wants no
   tags drops them by the mark.
4. **Reactions by a channel are sent**, the channel their sender: the bridge
   sends what it receives, and a consumer that wants people alone drops them.
5. **A poll's tally is a `poll_vote` with no voter**, since Telegram counts
   votes without naming whose; the account's own answer is `selected`.
6. **A self-destructing medium is `unsupported` `viewOnce`**, as on WhatsApp,
   though Telegram would serve it once: the sender meant it seen once, by a
   person.
7. **A bot's buttons are not sent in this release**; WhatsApp's `interactive`
   is their shape when they are.
8. **A forward says where it came from** (`forwarded_from`), where WhatsApp says
   only that it was forwarded: Telegram tells, and who forwards what is worth
   keeping.
9. **The Active sessions list shows the bridge as `DEVICE_NAME`** (default
   `OpenBSP`), as open-bsp-whatsmeow's linked device does, for imported
   sessions too from their next connection.
10. **`TELEGRAM_TEST_DC` pairs on Telegram's test servers**, where numbers
    `99966XYYYY` sign in with the data center's digit five times as the code:
    pairing, two-step passwords and traffic can be tested end to end with no
    phone.
11. **The [`mapping`](mapping) package is a Go module of its own**, requiring
    only what it uses, at the oldest Go and gotd it builds with, so a consumer
    that imports it is not moved onto the bridge's newer dependencies. The
    bridge itself runs the newest gotd.
12. **An import may carry gotd's whole session, sealed** (`session_sealed`),
    beside API.md's `auth_key_sealed` and `dc`: it keeps the data center's
    address and salt, so the first connection needs no new handshake.
13. **A basic group's cross-account key is not stamped on items**: the
    `mapping` package derives it from what every account sees alike (the
    sender, the second, the text and each file's name and type), so an item
    stays the message as it arrived.
14. **Marks and chat facts are seeded by one read of the chat list per
    session at connect, at most daily**, paced and waiting out floods: it also
    fills the peer store, so a send to a chat quiet since the last restart
    finds its access hash.
