# open-bsp-gotd

Self-hosted Telegram bridge, the Telegram twin of
[open-bsp-whatsmeow](https://github.com/matiasbattocchia/open-bsp-whatsmeow). A
wrapper around [gotd](https://github.com/gotd/td) that holds Telegram accounts
and serves them to its consumers over HTTP, in the same contract as its
WhatsApp twin: [bridge contract 2](API.md), where what the two platforms do
differently is declared, never forked.

> **A user account, not a bot.** The bridge signs in as the person, through
> MTProto, the API Telegram's own apps use, under an application the operator
> registers at my.telegram.org. Telegram's terms for third-party clients apply,
> and an account that writes to many strangers gets restricted.

## Status

The contract comes first, then the code. What is here:

- [API.md](API.md): bridge contract 2.5, the HTTP API both bridges serve.
- [CONTRACT.md](CONTRACT.md): what each Telegram update becomes on the wire,
  row by row.
- The bridge's frame: `GET /capabilities`, the hold on its store (below), the
  sealer, and the sealed storage gotd keeps each session in.
- What a session keeps, whatever the platform: its stream, which its consumer pulls
  or the bridge posts to it; its window and the gaps past it, its filter, and the
  chats it has seen.
- The Telegram session itself: paired by phone or by QR, connected and kept so,
  resumed from its place in Telegram's updates, and its end said in words.
- What its updates say: messages and their media's names, edits, deletes,
  reactions, reads, room lines, typing, names and profiles, as CONTRACT.md has
  them, written before Telegram is told they were heard; and a chat Telegram
  would not catch up on, read back.
- What a consumer asks: people, pictures, contacts, chats and their members,
  history with the pairing, in pages or through the stream, a medium's bytes, and
  changes to a chat.
- What it sends: texts, files, places, cards, reactions, edits, revokes,
  forwards, presses on a bot's buttons, reads and typing, each once per
  `Idempotency-Key`.
- A live session moved in from another holder and out to one, without its account
  signing in again.

That is API.md's Telegram declaration whole. Before v0.1.0, its first release, it was
tried with one real account, in that account's Saved Messages, on Linux with a sealed
SQLite store:

- a pairing by QR, with the two-step password;
- messages, an edit and a deletion made on the phone, read by pull, and a message and a
  photo by push;
- messages sent, edited, deleted and answered, a formatted text and a file each way,
  and one send asked twice, which went out once;
- a stop of a minute, with two messages and an edit made meanwhile: nothing was lost, and
  nothing came twice;
- a sign-out, which left nothing on the phone's list of devices.

Since v0.3.0 it runs in production, on a sealed Postgres store, with two real accounts in
chats with other people. One of them tried:

- a pairing;
- messages, photos, voice notes and a formatted text;
- edits and deletions;
- reactions, made and taken back, on v0.4.0;
- a sign-out, and a pairing by QR that brought a month of history, of direct chats and
  groups: 3,603 messages in three and a half minutes;
- history asked for a chat, on v0.4.0: two direct chats, two weeks of each.

What v0.4.1 mends happened there, and what v0.4.2 mends did not: both are tried against a
Postgres whose answers get lost.

Everything else was tried only against gotd's own test server and fakes: pairing by phone
number, polls, changes to a chat and moving a session.

## Architecture

- **One process holds every account**, each a gotd client with its own auth
  key and update state, in the store `DATABASE_URL` names: an embedded SQLite
  file, or the `gotd` schema of a Postgres.
- **One process per store.** Two clients on one auth key earn Telegram's
  `AUTH_KEY_DUPLICATED`, which revokes the session for good. So before it opens
  any session the bridge takes an exclusive hold on its store and keeps it for
  its life: a lock file beside SQLite, a session advisory lock on Postgres. A
  second process waits until the first lets go, which it does on `SIGTERM`: on SQLite
  it listens on nothing meanwhile, and on Postgres it answers `503 standby`, for 10
  seconds more if the first was killed or lost its connection. A deploy stops the old
  process before the new one serves. A bridge that loses its hold, as when Postgres
  fails over, ends at once with exit code 1, so on Postgres its container has to restart
  by itself. And there a health check over HTTP that the new container has to pass before
  the old one is stopped blocks the deploy, since the one that waits answers `503`: check
  that its port takes a TCP connection. On SQLite it takes none, so there the old one is
  stopped first.
- **It never waits without limit for its database.** What the bridge asked of Postgres
  has failed once nothing has come back for 5 minutes. The answer may be lost for good,
  behind a pooler most of all, while every connection looks in order. At the start that
  ends the bridge with exit code 1 and says why, and whatever runs it has to start it
  again; later it is an error like any other of the store's. An answer that keeps coming
  is never cut, however long it is, nor a connection nobody uses. But **a single
  statement that takes over 5 minutes is cut**, and at a start each time: a migration that
  may take as long goes in smaller steps.
- **One stream per session, pulled or posted.** Each item is written to the store
  first, and stays until the consumer acknowledges it or the session's window ends,
  so a restart loses none. The pairing says who starts the conversation: the consumer
  asks for the stream, or a lane of the session's own posts it to the `webhook_url`
  named there, in order, one post at a time.
- **A stop takes 10 seconds at most.** On `SIGTERM` the bridge closes every session at
  once and writes `disconnected` in its stream, which its consumer hears once the
  bridge is back; meanwhile the calls it has finish, a session whose code was just
  scanned is saved, and a login that is to end is logged out. Give it 30 seconds
  before killing it (Docker gives 10 unless told otherwise). One that is killed loses
  nothing it had written; a send under way is left unsure, and a code scanned at that
  very moment pairs nothing: the next start logs its device out, as it does any whose
  logout did not end.
- **Files do not fill the memory.** A file received crosses to whoever reads it, a
  part of 512 KB at a time. One being sent is held whole, 100 MB at most, and all of
  them at once 256 MB, the small apart from the large, so none waits for a large one.
  Under a memory limit, give the bridge 1 GB.
- **Sealed sessions.** With `SEALER` set, each session's keys are sealed at
  rest, and keys that do not open are never taken for a missing session: a
  session whose keys do not open is locked, never logged out, its keys never
  replaced. Sealed or not, no word of Telegram's deletes a session's keys: its owner
  does.

## Configuration

| Env | Required | Description |
| --- | --- | --- |
| `DATABASE_URL` | yes | The store; the engine follows the scheme. `file:…` / `sqlite:…`: embedded SQLite, no server to run; put the file on a persistent volume, it holds the sessions. The bridge makes it, and what SQLite keeps beside it, readable by its own user only, whatever the umask. `postgres://…`: the `gotd` schema (`search_path` appended if absent), and 30 seconds for each address it names to open a connection (`connect_timeout`, in seconds, says another time); the hold is a session's advisory lock, so connect directly or through a pooler in session mode. Behind one in transaction mode the bridge does not start, and says why. A lock that an earlier version took there may stay with the pooler: until it closes that connection, the bridge answers `503 standby` |
| `BRIDGE_TOKEN` | yes | Shared bearer token, both ways: every call to the bridge carries it, and so do the bridge's posts |
| `TELEGRAM_APP_ID`, `TELEGRAM_APP_HASH` | yes | The operator's Telegram application (my.telegram.org): its number and its 32 hex digits. Every session runs under it |
| `LISTEN_ADDR` | no | Default `:$PORT` (PaaS convention) or `127.0.0.1:8082`, one port above open-bsp-whatsmeow's so both run on one machine. `unix:<path>` listens on a Unix socket only the bridge's own user may open |
| `EXIT_WITH_STDIN` | no | Set: the bridge exits when its stdin closes, so a parent holding the other end takes it along |
| `LOG_LEVEL` | no | `DEBUG`, `INFO` (default), `WARN` or `ERROR` |
| `WINDOW_HOURS` | no | How long an item nobody acknowledges stays owed, for a session that asks no `window_hours` of its own. Default `12` |
| `WINDOW_MAX_HOURS` | no | The longest window a session may ask. Default `168` |
| `DEVICE_NAME` | no | What the account's list of active sessions calls the bridge. Default `OpenBSP` |
| `SEALER` | no | What seals each session's keys: `kms`, `file`, or unset for none |
| `SEALER_KMS_KEY` | with `kms` | The Cloud KMS key's resource name, `projects/<p>/locations/<l>/keyRings/<r>/cryptoKeys/<k>`, called with the process's application default credentials |
| `SEALER_KEY_FILE` | with `file` | A file holding a 32-byte key: raw, 64 hex digits or base64 (`openssl rand -base64 32`). Keep it off the store's disk |

### Sealing

A Telegram session is its auth keys: whoever holds them is the account. With
`SEALER` set, the bridge seals the session gotd keeps as a whole (the auth key
of each data center the account has reached), bound to its session,
`<owner>/<address>`. Update state, peers and the stream are not sealed; they
rely on the disk's own encryption.

- `kms`: Cloud KMS encrypts and decrypts, the session as additional
  authenticated data. On GKE the pod needs a workload identity allowed to use
  the key.
- `file`: AES-256-GCM under the key in `SEALER_KEY_FILE`.
- **Set on a store that has sessions,** the next start seals them. Those the
  sealer fails to seal stay in the clear, working, until the start after. A
  database that fails meanwhile ends the start, and the next one goes on from
  what it finds.
- **Keys that do not open** (the key file missing, the KMS refusing, `SEALER`
  removed while keys are sealed), or that the database cannot read, lock their
  session, and no other. It is never logged out, and gotd is never told it has no
  session, which would make it mint a new key over the real one.
- **To remove a sealer,** stop the bridge and run `bridge unseal` with the same
  `DATABASE_URL` and `SEALER*`: it writes the keys back in the clear, then
  start without `SEALER`. It exits 1, keeping them sealed, for any session whose
  keys do not open.

## Deployment

Run exactly one process per store:

- **Kubernetes:** a StatefulSet of one replica on a `ReadWriteOncePod` volume,
  updated `OnDelete` or by recreating the pod, so the old pod is gone before
  the new one mounts the store.
- **docker compose, a PaaS:** one service, one instance, the SQLite file on a
  volume; or Postgres, as above.

A store put back from a backup logs out, at its start, the logins the backup had as
nobody's. One taken in the middle of a pairing has that login so: if its session has moved
to another bridge since, it is logged out there too, and is to be paired again.

A release carries a static binary per platform, `bridge-<os>-<arch>` for
`linux` and `darwin` on `amd64` and `arm64`, with `SHA256SUMS`, and an image,
`ghcr.io/matiasbattocchia/open-bsp-gotd:<tag>`, for `linux/amd64` and
`linux/arm64`.

A store made by a build from before the first release does not open. Sign its accounts
out with that build (`DELETE /sessions/{session}`), and start with a new store.

## Upgrading to v0.5.0

**A group's messages and edits say whether only its admins may send**, in
`conversation_announce`, and so do a chat's facts and the list of chats, in `announce`: `true`,
`false`, or nothing while the bridge has not heard it, which leaves a consumer with what it
knew. A group the bridge already knew says nothing until Telegram names it whole: with its next
message as a rule, and within a day at most.

**The `announce` of a group's own line is `true` in more cases**: also when the members' right to
write text is what is taken away, as Telegram's own apps do it, even where they may still send
something else.

v0.5.0 opens the store of any version as it is, with no account paired again and no
setting to add, and serves contract 2.5. v0.4.3, gone back to, takes the store up again.

## Upgrading to v0.4.3

**A pairing with `no_history` may bring a little history**: what was said between the pairing
and the session's first connection, which v0.4.2 lost. It comes as any pairing's does, in
batches with `history: true` and a `history_done` for each of those chats, and nothing in it is
older than the second of the pairing. A message can come twice, read back and then live, with
the same id.

v0.4.3 opens the store of any version as it is, with no account paired again and no
setting to add, and serves contract 2.4 as v0.4.2 does. v0.4.2, gone back to, takes the
store up again.

## Upgrading to v0.4.2

**A pairing is `pending` for a moment after the code or the password**, while its session is
saved, where v0.4.1 still said `needs_code` or `needs_password`. If the database is away then,
it stays `pending` until the bridge knows whether the session was saved.

v0.4.2 opens the store of any version as it is, with no account paired again and no
setting to add, and serves contract 2.4 as v0.4.1 does. v0.4.1, gone back to, takes the
store up again.

## Upgrading to v0.4.1

**The bridge ends, with exit code 1, when Postgres leaves a question of its start
unanswered for 5 minutes**, where v0.4.0 waited for ever. Whatever runs it has to start it
again. Behind a pooler that is all there is to see to.

v0.4.1 opens the store of any version as it is, with no account paired again and no
setting to add, and serves contract 2.4 as v0.4.0 does. v0.4.0, gone back to, takes the
store up again.

## Upgrading to v0.4.0

**The reactions of a direct chat arrive.** Telegram says them with an edit of the message
and need not say whose they are, and v0.3.0 passes on none as they are made. Now the other
side's are said, and the account's own from any of its devices, and so are those Telegram
says with an edit in a basic group, those on a service message, and those on a message the
bridge missed ([API.md](API.md#items)). **Earlier ones do not come by themselves**: on a
message whose reactions the bridge does not remember, because it never heard them or they
last changed over 30 days ago, the next change says every one it has as `added`, dated at
that moment where Telegram gives no date. A chat's history has them too, when it is asked
for.

**An edit that changes nothing is no longer said.** On v0.3.0 a reaction to a message that
was edited before says that edit again, with the same words.

**The `profile` word says the account's `name` and `username`** beside its `profile`, both
always there, `null` for none. A `profile` may have a `birthday` now, the account's and
other people's ([API.md](API.md#people)). Each one that comes replaces the one before it
whole: a field that is absent is gone.

v0.4.0 opens the store of any version as it is, with no account paired again and no
setting to add, and serves contract 2.4 ([Since 2.3](API.md#since-23)). v0.3.0, gone back
to, takes the store up again, and delivers what v0.4.0 left owed as it was written. It says
as little of a direct chat's reactions as before, and v0.4.0 after it treats those of that
time as earlier ones.

## Upgrading to v0.3.0

**A pairing brings the account's history.** `history_since` and `no_history`, which v0.2.1
ignored, say how much of it, and **a pairing that names neither brings 60 days**, as
open-bsp-whatsmeow's does: a consumer that wants none says `"no_history": true`
([API.md](API.md#history)). An account paired before brings nothing by itself: its chats
are asked for one by one, or it is paired again.

v0.3.0 opens the store of any version as it is, with no account paired again, and serves
contract 2.3 ([Since 2.2](API.md#since-22)). An earlier version, gone back to, takes the
store up again: a pairing's history not all brought by then goes on there with its files,
and as fast as Telegram answers it. One gone back to before the account's chat list was
read, seconds after the pairing, brings none of it, and neither does v0.3.0 after it.

## Upgrading to v0.2.1

Telegram sends an account's login codes as messages of a chat, and v0.1.0 and v0.2.0 pass
them on as any other chat's: whoever reads what a consumer stores can sign in to its
accounts. v0.2.1 lets nothing out of the chats where codes are handed out
([API.md](API.md#chats-that-hand-out-codes)). It opens the store of either version as it
is, and takes out of it what was still owed of those chats. **What a consumer has already
stored of them stays there**, to be deleted there. An earlier version, gone back to, passes
the codes on again.

## Upgrading to v0.2.0

v0.2.0 opens a v0.1.0 store as it is, sealed or not, and every session goes on from
where it was, with no account paired again. It serves contract 2.2, whose additions
API.md lists ([Since 2.1](API.md#since-21)). Both versions hold the store with the same
lock, so one started beside the other waits for it to stop, as two of either do.

**On Postgres, look at `DATABASE_URL` first.** Behind a pooler in transaction mode
v0.1.0 ran with a lock that kept nobody out, and v0.2.0 does not start: it says why and
ends with exit code 1. Name the database itself, or a pooler in session mode, which on
hosted Supabase is port 5432 of its pooler and not 6543. v0.1.0 runs on either address,
so change it before you upgrade. The lock v0.1.0 took in transaction mode may stay with
the pooler after it stops: until the pooler closes that connection, whichever version
starts at the new address answers `503 standby`.

**What v0.1.0 ignored is now heeded**: `delivery`, `webhook_url` and `limit` in a
`PATCH`, and `limit` in a pairing or an import, which beside `"delivery": "pull"` is now
`400`. A session v0.1.0 made is posted 20 items at a time until a `PATCH` says otherwise.

**A session says when it was paired**, in `paired_at`, and `null` when v0.1.0 paired it.

**`ALLOW_IMPORT` and `TELEGRAM_TEST_DC` are read no more**, and do no harm where they are
still set. `POST /sessions/import` is always served. Every session is Telegram's own, so
a store of accounts of its test servers stays on v0.1.0.

## Going back from v0.2.0 to v0.1.0

Stop one and start the other: v0.1.0 opens the store as it is, sealed or not, no account
is paired again, and v0.2.0 takes the store up again later. Meanwhile:

- **A session whose delivery was changed stays changed**: it is pulled, or posted to the
  address it named last.
- **A post holds 20 items** whatever the session's `limit` says, which v0.2.0 finds as it
  was. A consumer that asked for fewer because it can take no more is better off pulling
  meanwhile.
- **An account paired again there** has a `limit` of 20 and `paired_at: null`, in v0.2.0
  too.
- **`POST /sessions/import` answers `403`** unless `ALLOW_IMPORT=1` is set.
- **Leave `DATABASE_URL` as v0.2.0 has it**: v0.1.0 starts behind a pooler in transaction
  mode too, and nothing there keeps two processes apart.

## HTTP API

[API.md](API.md), bridge contract 2.5, shared with open-bsp-whatsmeow:
sessions keyed by owner and account, the stream filter and `chat_seen`, pull
with acknowledgement, the read family, idempotent sends, gaps, sealing, moving
a session between holders, and the capabilities (`GET /capabilities`) that say
where the two platforms differ. [CONTRACT.md](CONTRACT.md) maps Telegram onto
it. Every call carries `Authorization: Bearer <BRIDGE_TOKEN>`.

## The mapping package

`github.com/matiasbattocchia/open-bsp-gotd/mapping` is how the bridge names what
Telegram brings, as a Go module of its own: a consumer that holds Telegram
sessions itself imports it to build the same addresses and keys as one that
reads the bridge, without the bridge's dependencies. It spells chat addresses, and
names a basic group's message the same for every account in the group
(`GroupMessage.GroupKey`), which Telegram's own number does not.

## Development

```bash
go build ./...                  # or: docker build .
go test ./...                   # TEST_POSTGRES_URL=postgres://… runs the suite on Postgres instead
(cd mapping && go test ./...)   # the mapping module builds apart
./dist.sh                       # a release's binaries and SHA256SUMS, in dist/
```

A release is a tag: pushing `v<version>` runs the tests, publishes `dist.sh`'s
files as the GitHub release of that tag, then pushes the Dockerfile's image of
that tag to GHCR. The version a build says it is (`GET /capabilities`'
`bridge`) is `bridgeVersion` in `contract.go`: set it before tagging, and a tag
that names another version publishes nothing.

## Credits

Built on [gotd](https://github.com/gotd/td).

**Supported by Turtle.** open-bsp-gotd is developed with the support of
[Turtle](https://turtle.xyz), which builds the Telegram sensor of its Sonar
product on it.
