# Contract

What the bridge delivers to its consumers, and what each Telegram update
becomes on the way. What the bridge takes from them (`/sessions`, the filter,
`/pull`, the reads, `/dispatch`) is [API.md](API.md), bridge contract 2.5,
shared with open-bsp-whatsmeow; this document is Telegram's own part of it.

The tables below are the reference. A change to what the bridge sends changes
its row in the same commit. A cell marked **gap** breaks one of the rules
below.

The bridge is open-bsp-whatsmeow's twin: what that bridge does, this one does
the same way. Where a row differs, Telegram has no equivalent or gives
something WhatsApp does not, and the row says which.

open-bsp-whatsmeow's `CONTRACT.md` keeps a column for each consumer. OpenBSP reads
this bridge too, a CRM's Telegram sensor keeps its table beside its own code, and
liquen's Telegram connector would keep one beside its own. This document holds the
bridge's column alone.

## The wire

- **One stream a session**: batches and lifecycle words, in the order they
  happened, which its consumer pulls or the bridge posts to it (API.md, Delivery).
- **A batch** carries `messages`, `statuses`, `contacts`, `rooms`, `edits`,
  `revokes`, `typing` and `chat_seen`; `history: true` and `request` mark a
  history request's batches.
- **Media are fetched lazily.** A file part's `uri` is `media/<id>`; the bridge
  downloads from Telegram when the consumer asks for it, renews a file
  reference Telegram let expire, and keeps nothing once the item naming it is
  acknowledged (API.md, Media). A file is never held whole: it crosses a part at a
  time. So this bridge counts no tries at a file across restarts, and has no room for
  a `GET` to wait for, as open-bsp-whatsmeow does, whose files are decrypted whole in
  memory.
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

Telegram hands out codes in the direct chats `777000`, `333000`, `42777` and `489000`, by
the ids its own clients have for them, and nothing of those is sent or answered (API.md,
Chats that hand out codes). Of a message there the bridge's index keeps the number alone,
so that its deletion, which names no chat, is known for theirs and is not sent either.

**People** are their user id, the account itself among them: that id is the
session's address, and its own chat's. An account keeps it for its life, and may
change its phone number: a session's `phone` is what Telegram last said it is, and is
absent until the bridge has connected it. A person's `@handle` rides as `sender_username`
and `username`; their phone number only where the chat itself shows it (a
contact card), and as `sender_phone` on a message when Telegram shows it to the
account, which is what the account's own app would show. An item never carries an
access hash, a file reference or a thumbnail, nor a number Telegram does not show.

**Messages** are numbered by Telegram per account in direct chats and basic
groups, and per chat in `-100` chats. A message's `external_id` is
`tgd.<address>.<chat>.<id>`: one per message per session. Two accounts that see
one message in a `-100` chat agree on its chat and id; in a basic group they
agree on neither, and a consumer that merges accounts there keys the message
by what every account sees alike (`GroupMessage.GroupKey` in the
[`mapping`](mapping) package). The id
names no sender, unlike WhatsApp's: Telegram needs none to address a message.

**Actions** on a message have no id of their own on Telegram, so the bridge
derives one from the message's and what was done:
`<message>/edit/<unix second>/<hash of what it now says>`, `<message>/deleted`,
`<message>/reaction/<who>/<emoji>/<unix second>` (`/removed` after it for one
taken back), `<message>/vote/<who>/<hash of the options>/<time>`,
`<message>/tally/<hash of the tally>` and `<message>/press/<hash of
the option>`. The same action read twice has one id.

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
  for content, `unknown` with the action's name for a room line, a block with
  `unread` for a part of a document. Nothing it receives passes unnamed.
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
| Text (`message` with no media) | sends `text`, its formatting as `entities` ([Formatting](#formatting-entities)), never written into the text as WhatsApp's is: a consumer that matches text reads the same with or without it |
| Photo (`messageMediaPhoto`) | sends `file`, kind `image`, `image/jpeg`, the largest size; the caption as its text, with `entities` |
| Document (`messageMediaDocument`), by its attributes: a voice note (`documentAttributeAudio`, `voice`) | sends `file`, kind `audio`, `voice: true` |
| … music (`documentAttributeAudio`) | sends `file`, kind `audio` |
| … a video, a round video (`round_message`), an animation (`documentAttributeAnimated`, a GIF) | sends `file`, kind `video` (`round: true`, `animation: true`) |
| … a sticker (`documentAttributeSticker`; animated or video stickers too) | sends `file`, kind `sticker` |
| … any other document | sends `file`, kind `document`, named by `documentAttributeFilename` |
| A medium Telegram no longer holds (`photoEmpty`, `documentEmpty`) | sends `media_placeholder`, a data part whose `file` has no `uri`, the reason in `status.errors` |
| A self-destructing photo or video (`ttl_seconds`) | sends `unsupported` `viewOnce`, its caption as text: Telegram would serve it once, and the sender meant that for a person |
| Location (`messageMediaGeo`) | sends `location` |
| Live location (`messageMediaGeoLive`) | sends `location`, `live: true`, `period`; its later points are hidden edits, and drop: no content of their own |
| Venue (`messageMediaVenue`) | sends `location`, with `name` and `address` |
| Contact (`messageMediaContact`) | sends `contacts`: its vCard, else its name and number |
| Poll (`messageMediaPoll`) | sends `poll`: `question`, `options`, `selectable_count` (1, or 0 for multiple answers), `quiz`, `public` (it names its voters), `closed` |
| A vote (`updateMessagePoll`, which says the count and not whose vote moved it) | sends a `poll_vote` for each voter whose choice is not what it was: the account's own, which the count of any poll carries, and everybody's on a poll that names them, read with `messages.getPollVotes` (5 pages of 100; Telegram lets only who voted read it, and then `recent_voters` stand in). `re_message_id` is the poll, the sender the voter, `selected: []` a vote withdrawn, as on WhatsApp |
| … that nobody is named for (an anonymous poll) | sends `poll_tally`, `re_message_id` the poll, no sender: `results`, votes per option. It has a kind of its own, since a `poll_vote` with nothing selected is a vote withdrawn. WhatsApp names every voter |
| Dice (`messageMediaDice`) | sends `dice`: `emoji`, `value` |
| Checklist (`messageMediaToDo`) | sends `checklist`: `title`, `items` (`id`, `title`, `done`, `by`); a tick comes as an edit |
| Invoice (`messageMediaInvoice`) | sends `invoice`: `title`, `description`, `currency`, `total` in the currency's smallest unit, `paid` |
| Game (`messageMediaGame`) | sends `game`: `title`, `description`, `short_name` |
| A link preview (`messageMediaWebPage`) | sends the text alone: the link is in it, and the preview drops: no content of its own |
| Giveaway and its results, a story shared (`messageMediaStory`), paid media, any other medium | sends `unsupported`, `type` its kind (`giveaway`, `story`, `paidMedia`, …), the message's words as its text; `unsupported` itself for one newer than the bridge |
| An album (`grouped_id`) | each photo or video is a message of its own, the caption on the one that carries it; the album itself is no message, as on WhatsApp |
| A post in a channel (`post`) | sends, `conversation_broadcast: true`; the channel is its sender, its signature (`post_author`) the `sender_name`; a post in a channel the account runs is the account's own |
| A message sent as a channel, or as the group by an anonymous admin (`from_id` a channel, or none) | sends, its sender that channel or the group |
| A bot's text with buttons (`reply_markup`) | sends `interactive`, WhatsApp's shape: the text (with `entities`) and its choices ([Buttons](#buttons)) |
| A bot's file, location, poll with buttons | sends what it is, the choices on `content.interactive` |
| A document sent as a message (`rich_message`: headings, lists, tables, pictures, buttons) | sends it as any message, and whole beside that ([Documents](#documents)) |
| What a bot shows the account alone inside a chat (`updateNewEphemeralMessage`) | sends `unsupported` `ephemeral`, its words as text, under an id of its own, `tgd.<address>.<chat>.e<id>`: it is no message of the chat's |
| A reply to a story (`messageReplyStoryHeader`) | sends it, **gap**, WhatsApp's own: `re_message_id` is absent, a story being no message |
| `messageEmpty` | drops: no content |
| A message in a secret chat (`updateNewEncryptedMessage`) | drops: not a conversation: a secret chat lives on the device that opened it, and the bridge opens none |
| A story (`updateStory`) | drops: not a conversation |
| History: everything above, service messages too | as live, `history: true`; the reactions a message carries come as `reaction` rows, each `added`; media fetched on demand as live, but for a pairing's, whose files are each a `media_placeholder`; a service message as its room line. WhatsApp's history drops its system lines and most media: its phone names neither, and Telegram's server serves both |

## Message fields

The bridge sends each field when it knows it.

| Field | From |
|---|---|
| `sender_address` | the author's user id (`from_id`); the account's own when the account wrote it (`out`) |
| `sender_name` | the author's first and last name as the update carries them; a post's signature; the account's own on its own |
| `sender_username` | the author's `@handle`, without `@` |
| `sender_picture` | `{id, visibility: {personal, min, contact, mutual}}`, from the author's photo as the update carries it |
| `sender_saved` | the author is in the account's contacts (`contact`) |
| `conversation_name` | the chat's title; a direct chat's peer's name |
| `conversation_members` | a basic group's `participants_count`, always on the update; a `-100` chat's when the update carries it, else one read of the chat (`channels.getFullChannel`) at most daily |
| `conversation_admin` | the account is the chat's creator or one of its admins |
| `conversation_announce` | whether a group's default rights (`default_banned_rights`) keep its members from writing text, with `send_messages` or with `send_plain`, as Telegram last named the group whole or said that they changed; a ban of photos, files or links alone is `false`. Absent on a channel, and while nothing said it |
| `conversation_broadcast` | a broadcast channel |
| `conversation_community` | the title of the community a group belongs to (`linked_community_id`), as an update names it; one no update names is read from the account's own (`communities.getJoinedCommunities`), and a community the account is not in stays unnamed |
| `conversation_username` | a group's or a channel's public `@handle`, without `@`; a direct chat's peer has `sender_username` |
| `sender_phone` | the author's number, digits, when the update carries it: their own privacy decides |
| `sender_bot` | the author is a bot |
| `edited_at` | in history and in a read-back, `edit_date`, unless Telegram hides it (`edit_hide`) |
| `muted`, `archived` | the account's view of the chat: its notification settings (`mute_until` in the future), and its folder (1, the archive) |
| `status` | absent live; explicit on the account's own sends' echoes and in history |
| `content.entities` | [Formatting](#formatting-entities) |
| `content.mentions` | each person the text names: a `mention` entity with `address`, by address; an `@handle`, by `username`, with `address` when the bridge has met them. Telegram flags an answer to the account's message `mentioned` too; here, as on WhatsApp, it is a reply and no mention |
| `content.forwarded`, `content.forwarded_from` | `fwd_from`: `forwarded: true`, and `forwarded_from: {address?, name?, date}`, the person or channel it came from when Telegram says, else only the name its author hides behind. WhatsApp says only that it was forwarded |
| `content.re_message_id` | `reply_to_msg_id`, as the external id of the message replied to, in another chat's numbering when `reply_to_peer_id` names one |
| `content.via_bot` | `via_bot_id`: the bot an inline message came through |
| `content.quote` | the part of a message a reply quotes (`quote_text`, `quote_entities`, `quote_offset`): `{text, entities, offset}`. WhatsApp quotes whole messages |
| `content.interactive` | the choices under a message that is not a text ([Buttons](#buttons)) |
| A message's topic (`reply_to_top_id`, `forum_topic`) | not sent: the contract has no topics; a message that only stands in one answers none |
| `ttl_period`, a message's own expiry | not sent: the chat's timer is a room line |
| Views, forwards and replies counters | drops: no content, counts frozen at arrival |
| Batch `history`, `request` | as API.md |

### Buttons

A bot's message reads as WhatsApp's `interactive` part (API.md, A bot's
buttons): `data: {form, options, links}`.

| Telegram | |
|---|---|
| An inline keyboard (`replyInlineMarkup`) | `form: "inline_keyboard"` |
| A reply keyboard (`replyKeyboardMarkup`) | `form: "reply_keyboard"` |
| `inlineButtonTypeCallback` | an option; its `id` is the button's data (as text, or `hex:<digits>` when it is no text) |
| `buttonTypeDefault` (the reply keyboard's text) | an option whose `id` is its text |
| `inlineButtonTypeUrl`, `inlineButtonTypeUrlAuth`, `inlineButtonTypeWebView`, `buttonTypeSimpleWebView` | a link with its `url` |
| Any other button (share a phone or a place, pick a chat, pay, play, copy) | a link with an `action`, the button's kind (`requestPhone`, `buy`, `switchInline`, …): it needs Telegram's own app |
| `replyKeyboardHide`, `replyKeyboardForceReply` | nothing: no choice in them |

A text dispatch that answers such a message (`re_message_id`) and names one of
its options is the press, as on WhatsApp. What differs on Telegram:

- **An inline button's press is a call to the bot** (`messages.getBotCallbackAnswer`),
  not a message: nothing is left in the chat, so no echo follows it, and the
  dispatch answers an `external_id` that names the press. What the bot answers
  on the spot, a notice or a link, comes back on the dispatch as
  `answer: {text, alert, url}`; a bot that says nothing in time was pressed all
  the same. A button that asks for the account's password is refused, `422`.
- **The bot often answers by editing its own message**, text and buttons: that
  is an `edits` line, with the new `interactive`. An edit that moves the buttons
  alone, which Telegram marks as hidden, is sent too.
- **A reply keyboard's press is its text**, sent as an answer to the message:
  an ordinary message, echoed as any other.

### Documents

A bot's message may be a document. Its text is laid out as the message's own, a line
for each of its lines (a table's cells parted by ` | `), with its marks as
`entities`; its first medium is the message's file; and `rich` has it block by block
(API.md, Documents), `type` Telegram's word for each.

| Telegram | In the text | In `rich` |
|---|---|---|
| `pageBlockHeading1` … `6`, `Title`, `Subtitle`, `Header`, `Subheader`, `Kicker` | the line, `bold` | |
| `Paragraph`, `Footer`, `Thinking` | the line | |
| `Math` | its source, as `code` | |
| `AuthorDate` | the author, and the day as a `date` | |
| `Preformatted` | `pre`, with `language` | `language` |
| `Blockquote`, `Pullquote` | `quote`, its caption after it | |
| `Divider`, `Anchor` | `---`; nothing | |
| `List`, `OrderedList` | `- `, or its number, `[x]` or `[ ]` where the item has a box | `item`, with `checked` |
| `Table` | a line for each row | `row`, `cell`, with `header`, `colspan`, `rowspan` |
| `Photo`, `Video`, `Audio`, `Document` | its caption | `kind`, `file`: each fetched as any medium |
| `Collage`, `Slideshow`, `Cover`, `Details` | what they hold, a title `bold` | `blocks` |
| `Map` | `<latitude>, <longitude>` | `location` |
| `Embed`, `EmbedPost`, `Channel`, `RelatedArticles` | a link; `[embed]` for a page of its own | `url`; `article` for each |
| A row of buttons | their titles, on a line; they are the message's choices too ([Buttons](#buttons)) | `buttonRow` |
| Any other | its name in brackets, `[inputMap]` | `unread: true` |

A document that comes in part (`part`) is read whole (`messages.getRichMessage`), and
says `truncated` when Telegram does not hand it over.

### Formatting entities

| Telegram | `type` |
|---|---|
| `messageEntityBold`, `Italic`, `Underline`, `Strike`, `Spoiler`, `Code` | `bold`, `italic`, `underline`, `strike`, `spoiler`, `code` |
| `messageEntityPre` | `pre`, with `language` |
| `messageEntityTextUrl` | `link`, with `url` |
| `messageEntityBlockquote` | `quote`, `collapsed: true` when folded |
| `messageEntityMentionName` | `mention`, with `address` |
| `messageEntityMention` (`@handle` in the text) | `mention`, with `address` when the bridge has met them |
| `messageEntityUrl`, `Email`, `Phone`, `Hashtag`, `Cashtag`, `BotCommand`, `BankCard` | `url`, `email`, `phone`, `hashtag`, `cashtag`, `bot_command`, `bank_card` |
| `messageEntityCustomEmoji` | `custom_emoji`, with `id` |
| `messageEntityFormattedDate` | `date`, with `date` |
| `messageEntityTonAddress` | `ton_address` |
| `textSubscript`, `textSuperscript`, `textMarked`, which only a document has | `subscript`, `superscript`, `marked` |
| `messageEntityUnknown`, the marks of a compared text (`messageEntityDiff…`) | drops: no content, the text says it |

A dispatch takes the same types. A `mention` with `address` goes out as the
person named, which needs the bridge to have met them; one it has not met goes
out as plain text. A dispatch with no `entities` is read as markdown, the marks
WhatsApp's bridge takes turned into entities. The kinds Telegram finds in text by itself (`url`, `email`,
`hashtag`, …) need not be sent.

## Actions on messages (content)

| Item | Bridge |
|---|---|
| Edit (`updateEditMessage`, `updateEditChannelMessage`, with `edit_date`) | sends `edits`: the new text and its `entities`, `original_message_id` the original's external id; `file` when the medium changed, or when the message is older than the bridge remembers, fetched as any; `interactive` when it offers choices |
| An edit of anything else a message holds (a checklist ticked, an invoice paid) | sends a data part of its kind, `re_message_id` the original, as WhatsApp's `unsupported` `edit` stands for an edit it cannot read |
| An edit nobody made: one with no `edit_date`, or `edit_hide` (a live location's next point, a tally, a count or a reaction Telegram sends as an edit), or one that leaves the message as the bridge delivered it | drops: no content of its own; but the reactions it brings, outside the `-100` chats (below), the buttons of a bot's message, when they moved, and its words, when they are not the ones the bridge delivered (it keeps a hash of them) |
| Delete in a direct chat or a basic group (`updateDeleteMessages`, ids alone) | sends `revokes`, the chat found in the bridge's index of the messages it admitted (kept 30 days), or among those that wait for their chat to be judged, behind which the delete waits; when neither has such an id, `conversation_address: null` (`revokes.chatless`), and the id names no chat, `tgd.<address>..<id>` |
| Delete in a `-100` chat (`updateDeleteChannelMessages`) | sends `revokes`, with the chat |
| Reactions: the message's whole set (`updateMessageReactions`; `reactions` on an edit in a direct chat or a basic group, where one without it is a message with none; `reactions` on a message the bridge missed) | sends a `reaction` per change against the set the bridge last saw on that message: `action: "added"` for a person's new emoji, `"removed"` for one they took back, with `unicode` naming it, dated from `recent_reactions`, or else from the edit that brings it when Telegram hides that (`edit_hide`), whose `edit_date` is the reaction's: on a message its author edited it is not hidden and may have the date of that edit, so there the bridge's clock dates it. A WhatsApp reaction replaces the person's last; a Telegram person may hold several at once, so each comes and goes by itself, one changed for another as the `removed` and then the `added`: a consumer that keeps one a person has ends with the new one. The bridge keeps the set 30 days, and the second each reaction was said with, so that history says one under the same id, and one put again within a second has the next. On a message whose reactions it does not remember, the next change says all of them as `added`, dated then where Telegram dates none |
| … in a direct chat, whose set need name nobody | sends them all the same: what the account chose (`chosen_order`) is its own, made on whatever device, and what is counted beyond that is the other side's. Saved Messages, where Telegram keeps reactions as tags, is the same chat with the account on both sides. In history, one the bridge never heard live and the set does not date has its message's date, and another id if it is then heard live |
| … in the answer to one the account sent | the same, taken in once, in its turn among the session's updates, which is what the dispatch waits for. It may come behind a set somebody else's reaction made since, so it says nobody but the account to have taken one back. The other way round, a group's set older than the answer and heard after it says the account took its own back, until the next one: such sets have no place in the sequence that would tell |
| … by a channel | sends them, the channel their sender |
| … a set Telegram gives as counts (`min`, or fewer people named than counted) | the bridge reads it whole (`messages.getMessageReactionsList`, at most 3 pages of 100, at each edit that brings one, a live location's next point too) where `can_see_list`; of a set still not whole, those it names are sent as `added`, and nobody is said to have taken one back: a person missing from it may only not be named. Those nobody can tell whose they are, the account's own in a group among them, drop with a line in the log, one a chat since the bridge started, with their number and the kind of chat; in a channel they are counted by design, and drop with none |
| … a custom emoji (`reactionCustomEmoji`) | `name: "custom:<document id>"`, no `unicode` |
| … a paid reaction (`reactionPaid`) | drops: no content, a payment, not a person's glyph |
| Read: the other side read the account's messages (`updateReadHistoryOutbox`, `updateReadChannelOutbox`) | sends `statuses`, `read`, `up_to: true`, on the newest message read; `by` the peer of a direct chat, and nobody in a group, whose reader Telegram does not name |
| Read: the account read on another device (`updateReadHistoryInbox`, `updateReadChannelInbox`) | sends `statuses`, `read`, `up_to: true`, on the other side's newest message read; `by` the account, by address in a group as on WhatsApp |
| A voice note listened to, a round video watched (`updateReadMessagesContents`, ids alone; `updateChannelReadMessagesContents`) | sends `statuses`, `played`, for each id the index knows as one, `by` whoever did not send it; the same update for a mention or a reaction looked at drops: no content |
| A channel post's comments read (`updateReadChannelDiscussionInbox`, `…Outbox`) | drops: comments are a thread, and the contract has none |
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
| `messageActionChatJoinedViaCommunity` | `joined` |
| `messageActionChatDeleteUser` | `left`, `by` who removed them (absent when they left) |
| An admin made or unmade (`updateChatParticipantAdmin`, `updateChannelParticipant`), the account itself in any chat (`updateChannel`) | `promoted`, `demoted`, `by` |
| `messageActionChatEditTitle` | `renamed`, `name`, `was` |
| `messageActionChatEditPhoto`, `messageActionChatDeletePhoto` | `picture: "set"`, `"removed"` |
| `messageActionPinMessage` | `pinned: true`, `message`, `by` |
| A pin lifted (`updatePinnedMessages`, `updatePinnedChannelMessages`, not `pinned`) | `pinned: false`, `message`; the pin itself drops here: no content, its service message says it |
| `messageActionSetMessagesTTL` | `disappearing`, seconds, 0 off |
| The chat's default rights (`updateChatDefaultBannedRights`) | `announce` (members may not write text: `send_messages` or `send_plain`), `locked` (members may not change its info), both as they now are, whichever right moved |
| `messageActionPhoneCall`, `messageActionConferenceCall` | `call: {state, kind, seconds}`: `ended`, `missed` or `rejected` (`started` for a conference still on); `audio` or `video` |
| `messageActionGroupCall`, `messageActionGroupCallScheduled` | `call: {state}`: `started`, `scheduled`, `ended` with `seconds` |
| `messageActionChatMigrateTo`, on the old id; `messageActionChannelMigrateFrom`, on the new | `moved: {to}`, `moved: {from}`: the group's upgrade. Both always pass the filter, and the new id takes the old one's verdict (API.md) |
| `messageActionChangeCommunity` | `linked`, `unlinked`, `type: "parent_group"`, WhatsApp's word for a community: the one the group came into, the one it left |
| `messageActionHistoryClear` | `view.cleared` |
| `messageActionContactSignUp` | drops: no content, a person joining Telegram changes no chat |
| `messageActionTopicCreate`, `messageActionTopicEdit` | `unknown`, the action's name: the contract has no topics |
| Every other action (a screenshot, a payment, a gift, a boost, a theme, a bot allowed, …) | `unknown`, the action's name, and what it says in `service`: `{type, …}`, Telegram's own fields (a payment's `currency` and `total_amount`, a game's `score`, the `message` of one an application wrote), people by address; `message`, the message it speaks of. What opens something is never in it: codes, a payment's own ids, documents |
| A group's first message since the bridge started | a line with its `name` and no change before it, as on WhatsApp |
| A chat's other changes (`updateChat`, `updateChannel`, which say only that something changed) | the bridge reads the chat whole and says what moved since it last read it: `description`, `invite_link`, `approval` (joining asks an admin), `linked`, `unlinked` (a channel's discussion group). The first read of a chat, made with its first line, is what the next is told from, and says nothing |
| The account no longer in the chat (`chatForbidden`, `channelForbidden`, a chat `left` or `deactivated`) | `left` the account itself, where no service message said it |
| The account back in a broadcast channel, or new to it (`updateChannel`), which no service message says | `joined` the account itself |
| `updateChannelAvailableMessages` (history hidden before an id) | `view.cleared` |

The account's own view of a chat, as `view`:

| Telegram | Field |
|---|---|
| `updateNotifySettings`, for one chat | `view.muted`, `view.until` |
| `updateFolderPeers` | `view.archived` (folder 1, the archive) |
| `updateDialogPinned` | `view.pinned` |
| `updateDialogUnreadMark` | `view.read` |
| `updatePeerBlocked` | `view.blocked`, in the person's direct chat |
| The account's chat folders (`updateDialogFilter`, `updateDialogFilters`), the chats each names | `view.labels: {added, removed}`, the folder's title, as WhatsApp's labels. A folder's rules (all groups, all unread) name no chat, and say nothing |
| The mute of a whole kind of chats (`updateNotifySettings` for users, groups or channels) | drops: no content of any one chat's; it moves the `muted` of the lines of those with no setting of their own |
| `updatePinnedDialogs`, `updateDialogFilterOrder` | drops: no content, an order |

Every live line carries its chat's `muted` and `archived` marks, as a message does,
and a chat's line its `members`, `admin`, `broadcast` and `username`; who may send, a
room line says only as above. One read from history carries no marks: they are today's,
and not of when it was said.

## Other feeds

| Item | Bridge |
|---|---|
| `contacts`: a person's name and `@handle`, from the people an update carries, on first meeting in a process and when Telegram says they changed (`updateUserName`) | sends `{address, extra: {name, username, saved}}`. Whoever the account saved is named as it saved them, `saved: true`, and `updateUserName`, which says what they call themselves, moves their handle alone |
| `contacts`: a person's profile, `extra.profile` (`about`, `picture_id`, `picture`, `visibility`, `birthday`, `read_at`), read the first time the account meets them in an admitted chat (`users.getFullUser`), again when an update carries a new photo id for them, and whenever `GET /people` asks | sends, the picture's small size through `media/`; `birthday` where Telegram shows it to the account: the person chooses who sees it, and may leave the year out |
| `typing` (`updateUserTyping`, `updateChatUserTyping`, `updateChannelUserTyping`) | sends: `composing` while typing or choosing; `media: "audio"` while recording a voice note; `paused` on `sendMessageCancelAction`. Other actions (playing a game, watching an emoji) drop: no content |
| `chat_seen`: a refused chat, from the update's own chat (kind, title, `participants_count`, the message's date); never a read (API.md, Seen chats) | sends, under a rule; with none, a channel the account only follows, as on its first post: a rule could watch it, and nothing else would tell of it. WhatsApp's bridge is silent of those, which nothing can watch there |
| Presence (`updateUserStatus`): online, last seen | drops, **gap**, WhatsApp's own |
| Every other update (a draft, a scheduled message not sent yet, a counter, a setting of the app's, what only a bot is told, stars and gifts) | drops: no content |

## Channels the account follows

A broadcast channel the account runs (its creator, or one of its admins) is a chat of
its own, and judged as any. One it only follows is somebody else's paper: open-bsp-whatsmeow
drops those wherever they appear, and so an account on either platform starts out
hearing none. Here a rule may name one in `watch`, and it is delivered then and not
otherwise (`filter.followed_channels: "watched"`): Telegram's channels are where much
is said that a consumer may want, and its catch-up and history serve them like any
chat. What an account is in a channel comes with the channel (`creator`,
`admin_rights`); an update that names one by id alone is judged by what the bridge
keeps, or by one read of it.

## Session events

| Word | Bridge |
|---|---|
| `connected` | when the session's connection is up and its catch-up started; on a pairing, `extra.device` names the authorization by its key's id, in hex: Telegram tells a session its own `hash` as 0 |
| `disconnected` | the connection dropped, and gotd redials; `cause: "keys_unavailable"` once, for a session whose keys do not open (API.md, Sealing) |
| `logged_out` | `cause`: `revoked` (`AUTH_KEY_UNREGISTERED`, `SESSION_REVOKED`), `expired` (`SESSION_EXPIRED`), `duplicated` (`AUTH_KEY_DUPLICATED`), `deleted` (`USER_DEACTIVATED`); `reason`, Telegram's own word. Telegram pushes none of these: the bridge says it when its next call is refused. `unlinked`, with no `reason`, is a session the store was found to hold no keys for. Any other's keys stay in the store, dialled by nobody ([below](#when-telegram-ends-a-session)) |
| `banned` | `USER_DEACTIVATED_BAN` |
| `restricted` | Telegram froze the account (`FROZEN_METHOD_INVALID`, or the freeze its configuration names on connect): reads work, and a send answers `501` (`dispatch.sends`, false on the session). `connected` says it is over |
| `profile` | the account's own, in a person's profile's shape, beside its `name` and `username`, each `null` for none: on its first connect in a process, daily since, and when `updateUserName` (its name, its `@handle`) or `updateUser` (its about text, its birthday, its picture) names the account |
| `gap` | `window` and `intake`, as API.md; `too_long` when Telegram's catch-up was cut short: `differenceTooLong` (any chat), or a `-100` chat too far behind that the bridge could not read back |
| `history_done` | API.md |
| `temporary_ban`, `replaced`, `client_outdated` | never: WhatsApp's words |

## Pairing

By phone:

- `auth.sendCode` answers `needs_code`, `code.type` from Telegram's
  `auth.sentCode`: `app`, `sms`, `call`, `flash_call`, `missed_call` or
  `fragment`. `next_type` and `timeout` come with it; `{"resend": true}` is
  `auth.resendCode`.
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

Telegram signs in whoever scans a link there and then, before the bridge hears of it. So
once a pairing's 10 minutes are over its last link is waited out, half a minute at most,
and Telegram is asked whether anybody scanned it: that decides between `paired` and
`error`, once. A pairing that fails logs its key out all the same, in case somebody did.
A bridge that stops with a link on show logs it out too, and does not wait for it to
lapse: whoever scans it in those seconds is logged out by the next start, as is whoever
scanned one of a bridge that was killed.

| Telegram says | `status` |
|---|---|
| `sentCodeTypeEmailCode` | `error`, `reason: "email_code_unsupported"`: the code went to the account's login email, which the bridge does not take |
| `sentCodeTypeSetUpEmailRequired` | `error`, `reason: "email_setup_required"` |
| `auth.sentCodePaymentRequired` | `error`, `reason: "payment_required"` |
| `sentCodeTypeFirebaseSms`, with no other way offered | `error`, `reason: "code_type_unsupported"` |
| `PHONE_NUMBER_INVALID` | `error`, `reason: "phone_invalid"` |
| `PHONE_CODE_EXPIRED` | `error`, `reason: "code_expired"` |
| `FLOOD_WAIT_X` on asking for a code | `error`, `reason: "flood"`, `retry_after`. The wait is the number's, and is remembered: no code is asked for until it ends, nor while a wait on the codes or passwords brought lasts. By QR it is that of every pairing whose code nobody has scanned; a scanned one waits out its own, when it ends in the pairing's time |
| `PHONE_NUMBER_BANNED` | `error`, `reason: "banned"` |
| `auth.authorizationSignUpRequired` (no account behind the number) | `error`, `reason: "rejected"`: the bridge signs no one up |
| `PHONE_CODE_INVALID`, `PASSWORD_HASH_INVALID` | `422 code_invalid`, `password_invalid`; the pairing waits for another |
| Anything else | `error`, `reason: "rejected"`, Telegram's words in `error` |

A pairing's client lives in the bridge's memory: a bridge that restarts
mid-pairing forgets it, and the consumer starts again. A pairing again by the
owner that holds the account logs the old authorization out once the new one
completes (API.md, Pairing an account again).

The account's active sessions list the bridge as `DEVICE_NAME` (default
`OpenBSP`), as WhatsApp's linked devices do.

## When Telegram ends a session

On WhatsApp the library drops a device's keys as WhatsApp unlinks it. gotd leaves
that to the bridge, which drops none on Telegram's word: the same refusal comes of a
session ended from the phone and of a data center that lost track of a key, and a
key dropped by mistake is an account signed in again by hand.

- **A key Telegram does not know** (its transport's 404, or `USER_MIGRATE` and
  `NETWORK_MIGRATE`, which send the account to another data center) makes gotd make
  another, which nobody signed in. It is never written over the session's own, and
  the session is dialled again with its own up to three times, 20 seconds apart,
  before `logged_out` is said. A connection in between starts the count over.
- **Every other refusal** (`SESSION_REVOKED`, `USER_DEACTIVATED`, …) is said at once.
- **Either way the keys are kept**, and what becomes of them is the owner's to say
  (API.md, A session that ended).

## Moving a session

A Telegram authorization is one key per data center, the same for its life, so a
session moves by handing it over (API.md, Moving a session).

- **`session_sealed`** is gotd's session as its storage writes it: the home key,
  its salt, whose account it is, and the keys of the other data centers. It is the
  one to send when the last holder ran gotd. `auth_key_sealed` and `dc` are enough
  from any other client: the rest is asked for again. Keys of another account than
  `address` says are refused where they say whose they are; where only Telegram does,
  the session ends as it first connects (`logged_out`, `unlinked`), and nothing of that
  account is read. The log does not name an address until then: it is the caller's word,
  and could be somebody's number.
- **Two clients on one key** earn `AUTH_KEY_DUPLICATED`, which revokes it for
  good. So an import of a key another session here has is refused, an imported
  session does nothing until it is started, and a release is
  answered once the bridge's client is closed. If its store does not take the
  release, the session stays, connected again, and the call answers `500`.
- **The application** the key signed in under is the one it goes on under: both
  holders run with one `TELEGRAM_APP_ID`.
- **`state`** is Telegram's own: the account's `pts`, `qts`, `date` and `seq`, and
  each `-100` chat's `pts`, by its bare id, with the account's access hash for it.
  A chat left out is caught up on from its next message.

## Catch-up, floods and what the bridge keeps

- **Update state** (pts, qts, date, seq, each `-100` chat's pts and access
  hash) is stored by gotd's update manager after the bridge's handler returns.
  The handler writes every item durably before it returns, retrying until the
  write lands, and never fails: an error would let the state move past an
  update never written (API.md, Intake and delivery guarantees).
- **What the bridge does itself** Telegram tells it only in the answer to the
  call, so an answer goes through the update state as any update does, and the
  echo comes by it. A send in a direct chat is answered with a bare id and its
  pts, and taking that pts would step over the message itself: the bridge asks
  for the difference after it instead.
- **The chat list** is read on connect, at most daily, paced and waiting out
  floods: each chat's marks (muted, archived, pinned), its size, and the peers a
  send needs, for chats quiet since the bridge first heard them.
- **Catch-up.** On connect, gotd asks Telegram for the difference since the
  stored state. A `-100` chat too far behind (`updateChannelTooLong`) is read
  back from its history, for admitted chats only, waiting out floods; what
  cannot be read back is a `gap`, `too_long`. A read-back is owed in the store
  from before gotd moves past the hole, so a bridge that stops halfway takes it
  up again. It brings messages, as they now stand: the edits, deletes and
  reactions of older messages inside the hole are not recovered.
  `differenceTooLong` is said as a `gap` too.
- **Floods.** One record per account and call family: while Telegram's
  `FLOOD_WAIT_X` lasts, every caller of that family gets `429` with
  `Retry-After`, at once; a `SLOWMODE_WAIT_X` holds back sends to its group
  alone. The bridge waits out 5 seconds or less on
  a consumer's call itself, and waits out every flood on intake's own reads (catch-up,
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
- **A key Telegram says it does not know** is believed only the fourth time. gotd
  answers a data center's "no such key" by making another, which belongs to
  nobody; the bridge keeps the session's own and dials with it again, so a data
  center's hiccup never ends a session.

## Reads and history

- **Who is asked for.** A read takes a person's id, `@handle` or `+<E.164>`, and
  a chat's address or its `@handle`. A handle or a number is asked of Telegram
  once an hour at most.
- **The address book** (`GET /contacts`) is read whole at most every 5 minutes
  and matched in the bridge. On WhatsApp an address is a number, so digits match
  it; here they match the number Telegram gives the account for its contact, or
  the id, and the answer never carries the number. Words match handles too, and
  `@ana` handles alone.
- **Members** of a large group come in Telegram's own order, the newest first.
  Telegram lists at most some thousands of a group's, and may hide them from all
  but its admins: `complete` compares what was listed with the group's size, and
  `hidden` says Telegram refused the list.
- **A page of history** is Telegram's own, any chat, whatever the rule. What came
  in is `read`; what the account sent is `read` as far as the other side has
  read, else `sent`. Its media are served like any, for the session's window.
- **A history request** is served from the same pages, one of the session's
  requests after another, a page each, waiting out every flood. A page that failed is
  asked for again after a minute. It goes on where
  it was after a restart. The rule judges the chat again with each page: a chat
  let go meanwhile ends it, `refused`.
- **A pairing's history** is requests of the bridge's own, made once the chat list is
  read: one for each chat with traffic since `history_since` that the rule admits, or
  cannot judge yet. They are served one after another, the latest chat first, when none
  of the consumer's has a page to read. Each begins at the chat's newest on the list, and
  leaves out the messages the index holds as delivered, live or by a request: it keeps
  those of the last 30 days, until the session ends. A message whose page comes before
  Telegram tells of it comes twice, as read and then live. A file is said and not offered,
  as open-bsp-whatsmeow does: old files
  are many, and few are looked at again. A consumer that wants one reads its page. The
  next page waits while the stream owes more than 4 items, so the import goes as fast
  as its consumer reads, and a live message waits for no more than those and a page. It
  waits too while a `gap` is unread: the consumer is away, and more would be lost.

## Dispatch

What a dispatch becomes. Its shape is open-bsp-whatsmeow's, so is what it means;
a cell says what is Telegram's own.

| Dispatch | On Telegram |
|---|---|
| A text | a message: its markdown, or the `entities` it brings, never both. `content.mentions` names somebody the text calls `@Name`. Telegram's limit is 4096 characters (1024 under a file): a longer one is `422 refused`, never cut |
| … answering a message (`re_message_id`), `quote` | a reply, quoting the part given; to a message of another chat too. One gone meanwhile leaves a message that answers none, and a part that is not its words one that quotes none: `left_out` names what was |
| … naming an option of a bot's message | the option's press ([Buttons](#buttons)) |
| … `forwarded`, `re_message_id` naming the message to forward (its own id, not the one it answered) | that message, forwarded as Telegram marks it, from any chat of the account's but one on `ignore`, which answers `409 outside_filter`. Content sent along is put aside, and `left_out` names it (`text`, `file`, `data`): WhatsApp marks what a sender says is forwarded, and Telegram only what it forwards itself, so the one body forwards on both. An original that is gone, or that may not be forwarded, is `422 refused` |
| … `forwarded`, naming no message of this account's | the content as it is, `left_out: ["forwarded"]`, and `re_message_id` with it when there was one |
| A file, kind `image` | a photo; as a file above 10 MB, or when Telegram does not take it for one (its shape, its format) |
| … `audio` | a voice note when it is Opus in an Ogg file, its length read from it, whatever its name says; else a song |
| … `video` | a video, its shape and length read from an MP4's headers; `round`, `animation` |
| … `sticker`, `document` | a sticker, a file. Up to 100 MB each |
| `media_url` | an `http` or `https` address, whole: a session has none to resolve a relative one against, whether it pulls or pushes |
| `location` | a point, or a venue when it has a name or an address |
| `contacts` | a card. Telegram's holds one person, so a dispatch carries one: two are `422 invalid` |
| `reaction` | the account's emoji, in the place of whatever it had on the message, as on WhatsApp; Telegram lets a person hold several, and only its own app adds a second. `removed` takes back the one named, or all of them. `name: "custom:<id>"` sends a custom emoji, where the account may |
| `edit`, `revoke` | the message's new text or caption; the message taken back for everyone |
| `status` `read`, `typing` | the chat read up to the message; the account shown typing. Each only when the row says it happened within the last minute, as on WhatsApp |
| `contact` | the address book. A name's first word is Telegram's first name; none is the name they go by. The account's number is not shared with them |
| `engaged_until` | the account shows online until then, as on WhatsApp: said again every 2 minutes, since Telegram forgets it |

- **A chat the account never met** cannot be written to: Telegram takes nobody's
  id without the access hash that comes with meeting them. It answers `404
  unknown_peer`, and may be sent again: a handle or a number (`@ana`,
  `+5491100000200`) meets them.
- **`timestamp`** is the message's own `date`, the edit's `edit_date`, or the date
  Telegram lists the account's reaction with, or that of the hidden edit that brings it,
  which are what the echo has. Telegram dates no revoke and no press on a button, nor a
  reaction it only counts and brings with no hidden edit: those are answered with none, as
  is a reaction taken back, and a line the stream has of one Telegram does not date is
  dated by the bridge's clock.
- **Words under what takes none.** The bridge has no list of the media that carry a
  caption: it sends the words with any, and where the message Telegram answers has none,
  `left_out` names `text`.
- **A resend that Telegram refuses** (`RANDOM_ID_DUPLICATE`, after a crash between
  a send and its answer, or an answer that was lost) went out the first time.
  Telegram does not say as which message, so the bridge looks for it among the
  account's own in the chat: what says the same, was no other dispatch's answer,
  and is the nearest to the first try. Not found, it is `504 unconfirmed`. The
  `random_id` comes from the session, the key and its first try, so a key used
  again after its 24 hours is a new message.
- **A press** has no `random_id`: one that may have been made is `504 unconfirmed`,
  and its key goes on answering so.
- **A line that drops before Telegram acknowledged a call** has gotd make the call
  again on the next line, whether or not Telegram had taken it. A message is let
  through, its `random_id` being the same. Every other call that changes something (a
  press, a reaction, a group made, somebody added) is kept to the line it left on, and
  is `504 unconfirmed`. So is any of them that Telegram answers with an error of its own
  making (a `500`, a timeout), which says nothing of whether it was done.
- **Files on their way out** are held whole, for what Telegram shows them by is read
  out of them: 256 MB of them at once over every session, those under 8 MB apart
  from the rest, and one large file per session. One that finds no room in 30
  seconds is `503 unavailable`.

## Capabilities

`GET /capabilities` declares, as API.md shows:

| Key | Telegram | Why |
|---|---|---|
| `delivery` | `push`, `pull` | as on WhatsApp |
| `pairing` | `qr`, `phone`; steps `code`, `password` | Telegram's login sends a code back, then an optional password |
| `window` | 12 hours by default, 168 at most | the operator's `WINDOW_HOURS`, `WINDOW_MAX_HOURS` |
| `filter.watch_only` | `broadcast`, `min_members` | a channel is known by its flag; a group's size rides its update |
| `filter.followed_channels` | `watched` | [Channels the account follows](#channels-the-account-follows) |
| `chats` | list `all`; join by `link`, `handle`; create a `group` (`messages.createChat`) or a `channel` (`channels.createChannel`, a broadcast one); `picture` | Telegram keeps every chat on its servers, and names its picture whenever it names the chat |
| `history` | `at_pairing`, `read: page`, `request: since` | Telegram serves history at any time, so a pairing's is asked for as any |
| `members` | roles `creator`, `admin`, `member`; `joined_at`, `invited_by`; paged | Telegram says when and by whom a member joined |
| `people` | kinds `id`, `username`, `phone`; `about`; `picture_visibility` | Telegram flags a picture as the account's own, or as one shown to contacts |
| `media` | `lazy`, until acknowledged, 50 MB at most | Telegram keeps files on its servers |
| `formatting` | `entities` | Telegram keeps formatting beside the text, and counts it in UTF-16 units, passed through untouched |
| `dispatch` | sends, idempotent | `random_id` is derived from `Idempotency-Key` |
| `revokes.chatless` | yes | a delete in a direct chat or a basic group names ids alone |
| `sessions` | `import`, `release` | moving a live session between holders ([Moving a session](#moving-a-session)); WhatsApp's keys change with every message, and no copy of them holds |
| `feeds` | `messages`, `statuses`, `contacts`, `rooms`, `edits`, `revokes`, `typing`, `chat_seen` | every list a batch has, as on WhatsApp |
| `words` | `connected`, `disconnected`, `logged_out`, `banned`, `restricted`, `profile`, `gap`, `history_done` | |
