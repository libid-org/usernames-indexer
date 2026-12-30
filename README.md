# usernames-indexer

Indexes [`IdentityRegistry`](https://github.com/libid-org/libid-contracts/blob/main/solidity/contracts/identity/IdentityRegistry.sol)
and [`HandleEscrow`](https://github.com/libid-org/libid-contracts/blob/main/solidity/contracts/escrow/HandleEscrow.sol)
events into Postgres and serves resolution and search over the claimed
handles, the history of every address and handle, and what the escrow holds.
**Two binaries over one read model**: `usernames-indexer`, a loop that
polls the chain for the contracts' events, on a timer or when a log
subscription tells of one, and indexes their storage from those events alone, and `usernames-api`,
which serves what the loop wrote. They are separate because
they scale and fail differently — one writer per chain holds a Postgres
advisory lease, and its writes stop landing once another instance takes the
chain, while readers are stateless and horizontal — and because a
stalled indexer must not hide behind a healthy-looking endpoint.

Neither binary contains logic: both stand on the `usernames-core` library,
where the read model, the event decoding and the loop itself live.

The chain keys every binding by node: `SHA256(tag || id)` and
`SHA256(tag || folded handle)`, the nodes the circuits output. Anyone who has
an id or a handle hashes it to the same node, so a binding without handle
text is unlisted: it resolves for whoever has the id or the handle
([libID spec §12](https://github.com/libid-org/libID/blob/main/specs/ceremony-common.md#12-security-considerations)).
Handle text reaches the chain wherever an account names it: a disclosing
bind, `publish` or `reveal` by its holder on the registry, or a
`depositToHandle` on the escrow by any payer. Each logs the text in the one
`HandleRevealed` event both contracts share. The read model holds exactly
that much. It keys bindings by node, keeps one map from node to revealed
text, and checks that each text hashes to its node before it stores it.

## Running

```sh
docker compose up -d postgres          # listens on 127.0.0.1:55432
cp .env.example .env                   # fill in RPC_URL and IDENTITY_REGISTRY_ADDRESS
cargo run -p usernames-indexer         # indexes the chain into the database
cargo run -p usernames-api             # serves the API, in another shell
```

Start the indexer first on an empty database: it owns the schema and runs
the migrations. The API only connects; started before the schema exists,
its queries fail until the indexer has migrated it.

The compose database's DSN is
`postgres://usernames:usernames_dev@127.0.0.1:55432/usernames` (already in
`.env.example`). The schema runs `CREATE EXTENSION IF NOT EXISTS pg_trgm`,
which needs a role allowed to create extensions — true for the compose
database; on a managed instance with a least-privilege role, have an
administrator run `CREATE EXTENSION pg_trgm` once beforehand.

Configuration is flags or environment (a `.env` file is read first);
durations are written the way humantime reads them: `5s`, `1500ms`, `2m`. Each
binary accepts only what it uses: the API takes no `RPC_URL` and none of the
indexer's settings.

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `DATABASE_URL` | both | — | Postgres 14 or later. A session-level connection: the indexer's writer lease is a session advisory lock, which a transaction- or statement-mode pooler (PgBouncer) does not hold |
| `DATABASE_MAX_CONNECTIONS` | api | `10` | The most connections the API holds to the database, at least 1. A request runs up to two queries at once and a `/v1/stats` computation one more; with the campaign route on, its two batch slots hold up to two more, each for at most 20 seconds; past it, requests wait for a free connection. The indexer holds at most three: two in its pool and its writer lease's session |
| `DATABASE_STATEMENT_TIMEOUT` | api | `10s` | How long one statement may run before the database stops it and frees its connection, a startup parameter of every API session. Shorter than `STATS_DEADLINE`, or the API does not start; the `/v1/stats` and campaign reads set their own deadline per statement |
| `REQUEST_TIMEOUT` | api | `45s` | How long a `/v1` or gateway request may take before it is answered 503 `busy`. Longer than `STATS_DEADLINE`, which requests behind a `/v1/stats` computation wait, or the API does not start. The campaign route keeps its own 20 seconds |
| `RPC_URL` | indexer | — | JSON-RPC endpoint of the chain to follow, `http` or `https`; any other scheme stops the start. No message quotes it: errors and `/v1/status` name it `<RPC_URL>`, and the log lines of the HTTP transport and of the WebSocket's handshake, which carry the URL, are left out at every `RUST_LOG`. When its `eth_getLogs` leaves out `blockTimestamp` (a field outside the method's standard answer), the indexer reads each such block's header, one call per block with logs. Prefer a single node or a sticky endpoint: a load balancer that mixes lagged replicas can answer `eth_getLogs` for blocks a backend has not seen, and what it left out past the confirmation margin is indexed only while a poll still asks for those blocks ([Polling](#polling)). |
| `IDENTITY_REGISTRY_ADDRESS` | indexer | — | The IdentityRegistry **ERC1967 proxy** (the implementation changes on upgrade; the proxy is the one that emits). The indexer records it per chain, and `/v1/status` reports it from there |
| `HANDLE_ESCROW_ADDRESS` | indexer | unset | The HandleEscrow **ERC1967 proxy**, when the chain has one. The indexer refuses to start unless its `registry()` is `IDENTITY_REGISTRY_ADDRESS` and its `NATIVE()` is `0xEeee…EEeE` (EIP-7528). Its events share the registry's windows and cursor; setting, changing or unsetting it replays the chain. `/v1/status` reports it as `escrow` |
| `REFERRAL_SPLITTER_ADDRESS` | indexer | unset | The ReferralSplitter that binds pay their fee to when they name a referrer, or a `ReferralSplitterV2` behind its proxy, which every bind through it pays. Requires `HANDLE_ESCROW_ADDRESS`; the indexer refuses to start unless its `REGISTRY()` and `ESCROW()` are the two addresses above. Its `Referred` events, or a `ReferralSplitterV2`'s `BindFee` events, feed `/v1/referrals`, and its `fee()` and `shareBps()` are the `bindFee` and `shareBps` `/v1/status` shows; setting it on a chain indexed without one adds it as `REFERRAL_SPLITTERS` adds a splitter, changing or unsetting it beside a new registry or escrow replays the chain, while for the same contracts the start is refused as `REFERRAL_SPLITTERS` refuses a dropped splitter. `/v1/status` reports it as `referralSplitter`. Read from the first block; `REFERRAL_SPLITTERS` lists several instead |
| `REFERRAL_SPLITTERS` | indexer | unset | Every ReferralSplitter the chain has had, comma-separated `0x…@<block>`, each with the first block its logs count from (a bare address starts at 0). Each is checked as `REFERRAL_SPLITTER_ADDRESS` is, at startup, so each must be deployed before it is listed, and refused with it. Each one's `Referred` events count from its block, and its fee deposits pair with them; the newest one started by the block the protocol is read at gives `bindFee` and `shareBps`. Listing one address twice, or two at one block, is refused, and so is a start past the chain's head at startup. Adding a splitter keeps the chain's rows: while the chain follows new blocks, the indexer reads the added splitter's logs from its block (no earlier than the registry's deployment block, or `START_BLOCK`) to the cursor it started at, one `eth_getLogs` per `MAX_BLOCK_RANGE` blocks, a refused read retried after `POLL_INTERVAL` and shown as `/v1/status`'s window error. Then, between two polls, it reads the blocks indexed meanwhile and in one transaction lists the splitter, journals its logs and rebuilds the chain's projections and stats from the journal, so its fee deposits pair with its referrals, and reads `bindFee` again. Until then the new blocks' windows journal none of its logs, `/v1/status` shows the added splitter's `bindFee` and `shareBps` beside the `referralSplitter` the rows were read with, and the campaign and stats reads count its fee deposits as payments. A session that ends on an RPC error keeps the windows read, and the next session reads on from there; a rollback below the cursor the reads started at drops the logs read above its block, which are read again before the transaction. A stop of the process before that transaction commits leaves the chain without them, and the next start reads them again. Leaving out one the chain indexed, or moving its block later, refuses the start, since the replay would drop its referrals. New registry or escrow addresses replay the chain from scratch and take any list. A new database cannot see that: list every splitter the chain has had, as chain-configurations records them. A database upgraded from a release with one splitter keeps that splitter from block 0: list it bare or at `@0`, since its deploy block would move it later and refuse the start. `/v1/status` reports that one as `referralSplitter`, beside the fee it gave |
| `CHAIN_ID` | indexer | unset | Refuse to start unless the RPC reports this chain id. The API takes none: it serves every chain the store holds, and a request narrows with `?chain=` |
| `CHAIN_NAMES` | indexer | — | Required. The names this chain goes by in an ENS name, comma-separated: the `base` in `alice.x.base.handles.link`. Labels only, never a platform key. Written to the store at every start for the gateway to read; a name belongs to one chain across the store, and declaring one another chain holds refuses to start |
| `CONFIRMATIONS` | indexer | `5` | Blocks behind the head to stay (shallow-reorg protection) |
| `FINALITY` | indexer | `count` | The rule for the chain's final block, which `/v1/status` serves as `finalBlock`: the highest any poll stored since the last clear (a process start, a rollback below it, a stop for a replay, or a poll whose head stands below the newest kept block while it stands past the newest kept block at or below that head, the one the poll compares: a lagging backend and a shorter fork look alike above that block, so such polls withdraw it and final reads withhold until the endpoint catches up), written with each window or alone in a poll with no window over a cursor the chain still holds; the loop commits `CONFIRMATIONS` deep under every rule. `count`: `CONFIRMATIONS` behind the head. `safe` or `finalized`: also no further than the block the chain's node tags so, read beside the head every poll. An endpoint that answers no such block refuses to start. A reorg rolls the index back to the newest kept block the chain still holds, at most to the newest kept block at least `REORG_DEPTH` below the final one; replacing that one too stops the chain until a replay. Under a tag, a tag that moves back leaves the stored block; a rollback below the final block clears it, and so do a stop for a replay and a poll behind the newest kept block past the one it matched, until a poll over a cursor the chain holds stores it again. Under `count` the final block is the commit target, so a reorg deeper than `CONFIRMATIONS` replaces blocks served as final |
| `FINALITY_MAX_AGE` | indexer | `1h` | Under a `FINALITY` tag, how old the tagged block may be. A poll that finds it older renews no report, as with a stale head. At least a second, and must exceed the tag's distance behind the head on a healthy chain plus the chain's longest gap between blocks. On healthy chains `finalized` ran 13 to 19 minutes old on Ethereum and Arbitrum, and up to 26 minutes on Base and 28 on Optimism Sepolia, whose `finalized` waits for L1 finality and the batcher |
| `REORG_DEPTH` | indexer | `128` | How many blocks below the final block a reorg may reach and still be rolled back; a deeper one stops the chain for a replay |
| `POLL_INTERVAL` | indexer | `5s` | The poll cycle, and the retry delay after a failure; above zero. See [Polling](#polling) |
| `SUBSCRIPTION_RENEWAL` | indexer | unset | How often the subscription to the contracts' logs on `RPC_URL`'s WebSocket is renewed, `2m` say, with a poll after each renewal; must exceed `POLL_INTERVAL`. Unset subscribes to nothing and polls every `POLL_INTERVAL`. See [Subscription](#subscription) |
| `STALE_AFTER` | indexer | four poll intervals + 1m | How long readers may trust this indexer's last report; the ENS gateway refuses this chain once it expires. Must exceed `POLL_INTERVAL` and the chain's longest gap between blocks, from a second to a year. Half of it also bounds every RPC call, and a head block older than it ends the poll unreported |
| `MAX_BLOCK_RANGE` | indexer | `10000` | Largest `eth_getLogs` window |
| `MAX_LOG_ADDRESSES` | indexer | `10` | Most contracts one `eth_getLogs` filter names; a window over more is read with one call per this many. publicnode refuses more than 10; `0` is refused |
| `START_BLOCK` | indexer | unset | Where a FRESH scan starts — consulted only when no cursor exists (new database, or right after a re-index). Unset means the deployment block is found by binary search over `eth_getCode`; only a successful detection is cached, and an RPC failure mid-search retries next cycle |
| `LISTEN_ADDR` | api | `127.0.0.1:8080` | Read-API listen address |
| `PRICE_SOURCE` | api | `defillama` | Where `/v1/stats` reads USD prices: `defillama`, which prices from `coins.llama.fi` and lists chains at `api.llama.fi/v2/chains`. A chain is priced when the list has its chain id, named by its entry's `name` lowercased; a name the list gives two chain ids prices neither, and a testnet is not listed, so its tokens count under `other` unless `STATS_PRICE_TWINS` prices them. A token priced with confidence 0.9 or more, dated at most five minutes past the API's clock, is named and valued; every other token's movements count together under `other`, without an amount: anybody can write a token. A failed chain list keeps the last one |
| `STATS_TTL` | api | `5m` | How long `/v1/stats` serves one computation, and how long a client may keep a `/v1/prices` answer. Each computation reads whole tables; a longer time spares a large database |
| `STATS_DEADLINE` | api | `30s` | How long one `/v1/stats` computation may take. Requests wait behind it; past it the computation fails and the next request tries again |
| `STATS_FEE_RECEIVERS` | api | unset | The registration fee receivers `/v1/stats` names, comma-separated `<chain id>:<address>` pairs. Every other receiver's fees count together under `other`, with their amount: a bind may name any receiver. `feeIncome.collected` counts these receivers and every referral splitter each chain lists (`REFERRAL_SPLITTERS`), replaced ones included, each from its start |
| `STATS_LISTED_TOKENS` | api | unset | A file of the tokens the deployment's site lists, one `<chain id>:<address>` per line, read at start; blank lines and lines starting with `#` are skipped, and a file that cannot be read or a line that does not parse refuses the start. Each is asked a price whether the escrow moved it or not, and kept beside the most moved without taking their places, so `/v1/prices` serves every one the source prices with confidence. These tokens and each chain's own coin are the only ones served with the source's `symbol`. Unset, only tokens the escrow moved are asked |
| `STATS_PRICE_TWINS` | api | unset | A file of coins priced as another coin, one `<chain id>:<address> <chain id>:<address>` per line, read at start, such as a testnet coin and the mainnet coin it stands for: `11155111:0xEeee…EEeE 1:0xEeee…EEeE` prices Sepolia's coin as Ethereum's. Blank lines and lines starting with `#` are skipped; a file that cannot be read, a line that is not two coins, a coin given two twins, or a twin that has a twin of its own refuses the start. The source is asked for the second coin, and `/v1/stats`, `/v1/prices` and the escrow lists value the first at its price and decimals, so a coin and its twin share decimals, under the first's chain and address, with the first's symbol rule. A twinned coin is priced while the source lists its twin's chain, whether or not it lists the coin's own; a coin without a twin on an unlisted chain counts under `other`. Unset, each coin is asked as itself |
| `METRICS_ADDR` | api | `127.0.0.1:9090` | Where `GET /metrics` listens, apart from the read API; a cluster sets `0.0.0.0:9090` for its scraper: `balances_calls_total`, the paid calls `/v1/balances` made, `balances_budget_refusals_total`, the calls its budget refused, by the `bucket` (`client` or `shared`) that refused, and `balances_failures_total`, the reads that met each `kind` of failure, one count per read and kind: a page that failed (`http`, `too_large`, `shape`, `url`), a network a page reported it could not read (`partial`), a balance that did not parse or a token two rows gave different balances (`balance`), a row or page error labelled with a network no configured one has (`label`), or a read that ended without an answer (`stopped`); every labelled series starts at 0 |
| `ALCHEMY_DATA_KEY` | api | unset | The Alchemy Data API key `/v1/balances` reads with: the key alone, never a URL. It travels only in the path of the call to `api.g.alchemy.com`, and no log line holds it. Unset, every covered chain answers `unavailable` and the API still starts |
| `BALANCES_NETWORKS` | api | unset | The Alchemy network of each chain `/v1/balances` reads, comma-separated `<chain id>=<network>` pairs such as `1=eth-mainnet,8453=base-mainnet`, at most 20 (one call reads them all). A chain or network named twice refuses the start. A chain the store holds without a pair answers `notCovered` |
| `BALANCES_CALLS_PER_MONTH` | api | `125000` | The paid calls `/v1/balances` may make in 30 days, per process, refilled evenly; set it beside the replica count so their sum stays inside the plan |
| `BALANCES_BURST` | api | `15` | The paid calls `/v1/balances` may make back to back, per process |
| `BALANCES_CLIENT_CALLS_PER_HOUR` | api | `5` | The paid calls one client may cause in an hour, each page of an answer counted, back to back, before the shared bucket. A client is the address Cloudflare names in `CF-Connecting-IP`, an IPv6 one by its /48; requests without it share one share. Charged at each call; addresses are held in memory and never logged |
| `BALANCES_MAX_PAGES` | api | `3` | The pages one `/v1/balances` answer may read, each a paid call charged to the client's share and the shared bucket; pages left unread, the cap or a spent share, mark it `complete: false` |
| `BALANCES_CACHE_TTL` | api | `60s` | How long a `/v1/balances` answer whose every chain was read, to its last page or to `BALANCES_MAX_PAGES`, is served again, per process, and how long a client may keep it |
| `BALANCES_TIMEOUT` | api | `12s` | How long one `/v1/balances` answer's calls may take together; shorter than `REQUEST_TIMEOUT`, or the API does not start. Pages it leaves unread mark the answer `complete: false` |

### Polling

Every `POLL_INTERVAL` the indexer reads the head block with
`eth_getBlockByNumber` and commits the blocks past the cursor that are
`CONFIRMATIONS` deep, in `eth_getLogs` windows of up to `MAX_BLOCK_RANGE`
blocks. The newest such block is the target, stored in the transaction of
the one window that reaches it, or before the windows of a longer catch-up:
only the second shows the index behind meanwhile. A poll whose target has not
passed the cursor asks for no logs.

The window that reaches the target also asks for indexed blocks again, from
past the lowest kept block from which the range fits `MAX_BLOCK_RANGE`;
`REORG_DEPTH` bounds the kept blocks. The answer is compared with the journal;
where the two differ, the chain rolls back to the kept block below, and the
next poll indexes from there. An event the journal holds stays, whether or not
the answer has it. Where the endpoint refuses the longer range, the new blocks
are asked for alone; a call left unanswered is not sent again. Three kinds of
blocks are asked for once: those of the first window, with no kept block below
them; after a longer catch-up, those further below the target than
`MAX_BLOCK_RANGE`; and those of windows that each hold more than half of
`MAX_BLOCK_RANGE`, which leaves the kept block below them out of range.

A poll records the chain's final block under
`FINALITY` with each window, in the window's transaction, or alone in a poll
with no window, so a steady poll never shows it ahead of the cursor; a
catch-up of several windows does until its last one commits. Otherwise it
only rises, across sessions an error ended too: an endpoint answering an
older head leaves it where it was while it stands at or below the newest
kept block at or below that head, which the poll matched. A process start
clears it, and so do a rollback below it, a stop for a replay and a poll
whose head stands below the newest kept block while it stands past that
matched block, as a shorter fork's does. A backend lagging below the stored
block withdraws it too, under `count` as well, where a lag just over
`CONFIRMATIONS` is enough. A window stores it again, and so does a poll with
no window over a cursor whose newest kept hash the chain still holds; one
whose head stands below that block stores none. Each poll costs one head
read, two under a tag, one block read to compare the last kept hash with the
chain (none when that block is the head or its parent), one block read per
committed window whose hash is kept (none when its end is the head or its
parent), one more before the next window of the same poll to compare it, one
per block holding a watched event in such a window, plus one `eth_getLogs`
call per `MAX_BLOCK_RANGE` newly confirmed blocks and per
`MAX_LOG_ADDRESSES` watched contracts, so a longer interval batches more
blocks into each call at the price of a later index. An RPC error, a call
left unanswered for half of `STALE_AFTER`, or a head block whose timestamp is
older than `STALE_AFTER` ends the session without renewing the report, and
the next one resumes from the cursor. The last is a node that still answers
but stopped following its chain, or a chain that makes blocks only on demand:
set `STALE_AFTER` past the chain's longest gap between blocks. Under a
`FINALITY` tag, a tagged block older than `FINALITY_MAX_AGE` ends the session
the same way: a chain that stopped finalizing, or an endpoint serving an old
tag, would otherwise keep the report fresh with a final block that no longer
moves.

### Subscription

With `SUBSCRIPTION_RENEWAL` set, the indexer subscribes to the logs of every
contract its windows read, by `eth_subscribe` on a WebSocket at `RPC_URL`'s
host, port and path (`wss` for `https`, `ws` for `http`), and polls when there
is something to read. The subscription only says when: the events come from
the poll's `eth_getLogs`.

- **A log** of a block past the cursor polls every `POLL_INTERVAL` until that
  block is indexed, for one renewal time after the newest log at most. A log
  at or below the cursor, or one the chain removed, polls at once; where its
  block is not the indexed one, the loop polls on until the rollback and until
  that block of the new fork is indexed, for one renewal time at most.
  `SUBSCRIPTION_RENEWAL` must be longer than the chain takes for
  `CONFIRMATIONS` blocks: past it an event waits for the next renewal.
- **A renewal** opens a new connection, closes the old one once the new one is
  subscribed, and polls once: the blocks since the last poll are read whether
  or not a log came. After a first subscription, or one that follows a lost
  connection, the loop polls until the head the socket named is indexed, for
  one renewal time at most. A window that changes the contracts to read renews
  at once. Keep the blocks a chain makes in one renewal time to at most half of
  `MAX_BLOCK_RANGE`, or a quiet chain's blocks are asked for only once.
- **Without a subscription**, on an endpoint that refuses it or after its
  connection ended, the loop polls every `POLL_INTERVAL`. A lost connection is
  opened again at once, at most once a `POLL_INTERVAL`; a refused one is tried
  at each renewal time.
- **The report** is renewed while the loop waits over a standing subscription,
  so `STALE_AFTER` needs no more than it does without one. The stored head,
  the target and, under a tag, the final block move with a poll alone. A node
  that stalls while its socket still answers pings has the report renewed for up
  to `STALE_AFTER` plus one renewal time past its last block, and the report
  expires `STALE_AFTER` after that.

## API

| Endpoint | Answers |
|---|---|
| `GET /v1/resolve/handle/{platform}/{handle}` | The wallet a handle resolves to (`resolveHandle`) on each chain it is bound on, each with the id node it pairs with and the `block` of its last bind, a re-proof included, or `null` on a binding a 0.17 indexer added that its chain's indexer has not filled yet, which no final view serves; a binding a 0.17 indexer rebound or retired keeps its earlier block until then. The handle is hashed here into its node. `?view=final` answers only from chains whose index has reached their `finalBlock` (`cursor` at or past it) and whose newest binding is at or below it; a chain with a newer binding, an index behind its final block, or no final block yet, answers nothing, and is named in `withheld` whether or not it holds a binding of the handle; a holder read across chains is complete only while `withheld` is empty. When no final binding answers while such a chain exists, the refusal is `handle_not_final` |
| `GET /v1/resolve/handle-node/{handleNode}` | The same, by node |
| `GET /v1/resolve/id-node/{idNode}` | The wallet an id node resolves to (`resolveId`) on each chain it is bound on, each with the handle node that account holds now. The client hashes the id (`libid-identity`, or `idNode` in `@libid/contracts`) and sends its node |
| `GET /v1/resolve/address/{address}` | Every identity a wallet proved on every chain, by id node, with `resolves`, and `published` on the one whose handle is the wallet's name (`primaryHandleOf`) |
| `GET /v1/search?q=gre&platform=x&owner=0x…&limit=10&offset=0&after=<next>` | Live handles whose text the chain disclosed, matching a partial query, linked to a wallet, or both; one of `q` and `owner` is required, and a `q` without `owner` has at least three letters or digits. A `q` over 256 bytes, or over 64 characters once trimmed of spaces and a leading `@`, is refused `invalid_argument`. Hits rank exact, then prefix, then substring, each shortest first, then trigram-fuzzy, most similar first; ties by handle, chain and node. A wallet's handles with no `q` list by handle. `limit` (1..50, default 10) sizes a page; `next` is the cursor of the page after, passed back as `after`, and is absent on the last. `offset` skips that many hits past `after` or from the top: each skipped hit is an index entry read (1,000,000 in about 0.15 s), and an offset past the last hit reads every candidate of every group (about 1.5 s over 1,000,000 matching handles), while a page by `after` reads about one page of entries at any depth. A page that reaches the fuzzy group reads every handle sharing a trigram with `q` |
| `GET /v1/history/address/{address}?before=&limit=` | Every event the address took part in, newest first, each with its `roles`: `holder`, `previousHandleHolder` and `previousIdHolder` (an event took that handle or account from it), `feeReceiver`, `sender` (of a deposit; a claim that took it names it too), `claimer`, `recipient`. A `referred` entry, and a deposit or forward the chain's referral splitter sent, carries its `referral`: the `referrer` handle with the text any chain disclosed, read from the lowest chain id, the `binder` and its published `binderHandle` on that chain, and the `Referred`'s `logIndex` in the entry's block. A `referred` entry's event carries the bind's `fee`, `share` and `outcome`, and `paid` where a `ReferralSplitterV2` logged it, as the referrals route gives them; its `outcome` may also be `no_referral`, a bind through a `ReferralSplitterV2` that named nobody, whose `referrerNode` is zero and which carries no `referral`; a `waived` bind that named nobody has the zero `referrerNode` and no `referral` too. A claim carries none: one claim settles any number of shares |
| `GET /v1/history/handle/{platform}/{handle}?before=&limit=` | Every event on the handle: deposits while nobody held it, the binds that gave it a holder, and every claim, refund and payment after, each with its `referral` as in the address history |
| `GET /v1/history/node/{node}?before=&limit=` | The same, by handle node: for a handle nobody has bound, whose text no event carried |
| `GET /v1/history/chain/{chain}?day=&kind=&token=&before=&limit=` | What happened on one chain, newest first, as `entries` like the other histories: one UTC day (`day` = its first second) or the whole journal, of one `kind` (`deposited`, `claimed`, …) and in one `token` when asked. Each page is one index seek and at most `limit` entries (default 20, at most 100), however busy the day; `computedAt` says when it was read |
| `GET /v1/tx/{chain}/{hash}?before=&limit=` | The escrow payments one transaction logged, its `deposited` and `forwarded` entries, newest first, shaped as in the histories, with `block`: the chain's last indexed block, at which the answer is exact. Empty `entries` means none up to that block: a transaction in a later block is not indexed yet, and one at or below it failed or paid no escrow. Each page is one index seek and at most `limit` entries (default 20, at most 100), however many deposits the transaction made |
| `GET /v1/escrow/claimable/{address}?before=&limit=` | What `claim` would pay the address: everything held for the handles it holds now. Each amount's `handle` carries the text any chain disclosed, read from the lowest chain id |
| `GET /v1/escrow/awaiting/{address}?before=&limit=` | What is held for the handles the address holds, on each chain where nobody holds that handle: binding it there makes the amount claimable. By node, chain and token, descending; each `handle` carries the text any chain disclosed, read from the lowest chain id |
| `GET /v1/escrow/refundable/{address}?before=&limit=` | What the address sent that nobody has claimed yet, each contribution with its `refundableAt`: when `refund` opens for it |
| `GET /v1/escrow/handle/{platform}/{handle}?before=&limit=` | What a handle holds, token by token, and its holder; `/v1/escrow/node/{node}` by node |
| `GET /v1/escrow/unclaimed?token=0x…&before=&limit=` | Every slot still holding something, bound or not: token by token, descending, the largest amount first within each |
| `GET /v1/escrow/totals/{address}` | Unclaimed totals per chain and token, unpaged: `claimable`, what `claim` pays the address now, and `awaiting`, what binding its handles on that chain makes claimable, each the sum of the matching list, and on the coin `referrals`, the referral shares the escrow holds inside each. Only each chain's own coin, the `STATS_LISTED_TOKENS` and the other tokens `/v1/stats` prices are summed, so a spam token anyone can deposit cannot grow the answer or the read; the paged lists show every token. Each `amount` (a decimal string, which may pass a `uint256`) carries `value` and `usd` when priced, the token its `decimals` and, for the chain's own coin or a `STATS_LISTED_TOKENS` token, its `symbol`, each chain its USD sums and the answer theirs across chains, at the `pricedAt` the escrow lists name. A chain or token where nothing is held is absent; the coin comes first. An unpriced token carries its raw `amount` alone, without `symbol`, `decimals`, `value` and `usd`, so a client takes a listed token's decimals from its own token list; the USD sums leave it out. `behind` lists the chains whose index is not current, by the rule of `stale` below: what they hold may be missing here or already claimed |
| `GET /v1/balances/{address}` | What the address holds now on every chain the store holds, read from Alchemy's Token Balances By Wallet in one call across the `BALANCES_NETWORKS`: per chain, its coin (EIP-7528 `0xEeee…EEeE`) first, then by token, the `STATS_LISTED_TOKENS` and the other tokens `/v1/stats` prices; any other token and a zero balance are left out, and a listed token keeps its place without `value` and `usd` while it has no price. Each `balance` is token units as a decimal string; a priced token also carries its `decimals`, and `value` and `usd` at `pricedAt`, and for the chain's own coin or a `STATS_LISTED_TOKENS` token its `symbol`, and an unpriced one, a listed token while the price source is down included, carries none of them, so a client takes a listed token's decimals from its own token list. Each chain's `status` is `ok`, `failed` (the call or its network failed; a page error naming no covered network fails every covered one, a row or page error labelled with a network no configured one has fails each covered network no row named, and a token two rows give different balances fails its network), `notCovered` (no network for it) or `unavailable` (no key, or the budget is spent, so nothing was called); the answer is 200 for any address. `complete` is false when pages were left unread; when true, an absent coin or listed token on an `ok` chain is zero, and on a chain that is not `ok` an absent token is unknown. The address is `0x` and 40 hex digits, any case, else 400 `invalid_address`. An answer whose every chain is `ok` or `notCovered`, read to its last page or to `BALANCES_MAX_PAGES`, is served from the process's cache for `BALANCES_CACHE_TTL` with `Cache-Control: public, max-age=<seconds>`; any other is `no-store`. One address is read once however many ask while it is read. Alchemy receives the address, the network names and the cluster's address, never a visitor's header |
| `GET /v1/stats` | Users (wallets that linked, sent through the escrow or claimed, but no chain's referral splitter in its sends on that chain, whose share deposits and forwards still count as such) and new users across every chain, a wallet counted once, in total. `total.accounts` gives each platform's accounts: distinct id nodes ever bound on any chain, so one account bound on two chains, or renamed, is one; it reads `names.ids` whole, a row per chain and account ever bound, once per computation. Per chain, in total: users, links and live handles per platform, registration fees, escrow deposits, forwards, claims and refunds, and onboarding claims (deposits to a handle nobody held, claimed after its holder linked). Token movements are listed per token for the chain's own coin and every token DefiLlama prices with confidence, and together under `other` for every other token, with a count only. Fees are listed per receiver for the `STATS_FEE_RECEIVERS`, and together under `other` for every other receiver, with a count and an amount: every fee is paid in the chain's own coin, and a bind may name any receiver. `feeIncome` gives the fees the deployment collected and the referrers' shares of them, each a count and a sum in the chain's coin: `collected`, every fee paid to a `STATS_FEE_RECEIVERS` receiver or to one of the chain's referral splitters at or after its start, listed or not, gross and counted once; `forwarded` and `escrowed`, the paid referral shares the escrow forwarded to the referrer's holder or held for its node at the bind, claimed since or not. What the deployment kept is `collected` less both. `awaitingClaim` is the escrowed shares still held now. On a chain without a splitter the shares are zero. Amounts are token units as decimal strings; a priced token also carries its decimals, the amount after decimals and its USD value, the chain's own coin and each `STATS_LISTED_TOKENS` token its symbol too, and each list its USD sum, all valued at the prices of `pricedAt`. `total.payments` sums deposits and forwards across chains in USD and counts those in unpriced tokens; `total.feeIncome` sums `collected`, and `forwarded` with `escrowed` as `shared`, in USD at each chain coin's price, and counts the fees and shares on chains whose coin is unpriced. Each USD figure truncates to the cent on its own, so a sum can differ from its parts by a cent or two. It reads the rollups' totals, never the journal or the days, and the held referral shares through their partial index, and asks the price source for each chain's coin, the `STATS_LISTED_TOKENS`, the tokens priced before and the 40 most moved others: its work grows with chains, platforms, the tokens the escrow saw and named receivers, and with the live handles and the accounts ever bound, not with events or days. One computation is served for `STATS_TTL`, stopped by the database after `STATS_DEADLINE`; `computedAt` says when it was taken. After a failed computation, requests answer 503 `stats_backing_off` at once for `STATS_DEADLINE`, and the first one after that computes again. It answers one row per chain and platform, platform in `total.accounts`, named receiver, named token and flow, and one `other` per chain for fees and per chain and flow |
| `GET /v1/stats/days?chain=&before=&limit=` | The same counts per UTC day, newest first, for a chart: users and new users across every chain, or with `chain` that chain's day by day activity, its `feeIncome` included (a fee and its share on the bind's day; `awaitingClaim` is in the totals alone), tokens named and valued as in the `/v1/stats` answer being served, at its `pricedAt`. It needs that answer, so for `STATS_DEADLINE` after a failed computation it answers 503 `stats_backing_off` too. A day with nothing recorded is absent. `limit` defaults to 30, at most 366; `next` is the `before` of the next page. Read per request from the rollups, one index search per day and measure however many keys it names, with its own `computedAt`: a page answers at most `limit` days, each with one row per platform, named receiver, named token and flow, and one `other` for fees and per flow; across chains, two numbers per day. The day's events are `/v1/history/chain/{chain}?day=` |
| `GET /v1/prices` | The USD prices the `/v1/stats` answer being served values its amounts at: per chain and token (the chain's own coin as EIP-7528 `0xEeee…EEeE`), by `chainId`, then `token`, each with its `symbol` (null for any token other than the chain's own coin and the `STATS_LISTED_TOKENS`, and when not plain text), `decimals`, `priceUsd`, USD per whole token as a decimal string at up to 18 places, and `pricedAt`, when the source priced it. Each `STATS_LISTED_TOKENS` token is listed whether the escrow moved it or not. A token is absent unless its price is confident, under a day old and dated at most five minutes past the API's clock, so `pricedAt` can read up to five minutes past `computedAt`; without a price source the list is empty. Served with `Cache-Control: public, max-age=<STATS_TTL in seconds>`. While that answer cannot be computed, the last prices are listed under the same rule; with none held it answers the computation's error, and for `STATS_DEADLINE` after it 503 `stats_backing_off`. Both answers are `Cache-Control: no-store` |
| `GET /v1/referral/code/{code}` | The handle a referral code names: `platform`, `handleNode`, `primaryHandle` (its text, only where a holder published it as its name), `handle` (its text once any chain disclosed it: a reveal, a publish, or a payment to it by text through the escrow; null while none has) and the `chains` it is bound on now. A code is the base58 of a bound node's first 8 to 32 bytes; it names the one node bound on any chain that those bytes start, retired or not. While two are, it names neither: 409 `code_ambiguous` |
| `GET /v1/referral/node/{node}/code` | The same for a bound node, with the shortest `code` that names it: 8 bytes, or more where another bound node shares them |
| `GET /v1/referrals/address/{address}?before=&limit=` | Every bind on any chain that named a handle the address holds as its referrer, newest first: the bind's `txHash`, the `referrer` handle on the platform its node is bound on, with the text any chain disclosed, read from the lowest chain id, the `binder` and its published `binderHandle` on that chain, the `fee` and the referrer's `share` (decimal strings), `paid`, what the bind sent where its splitter logs it (a `ReferralSplitterV2`'s `BindFee`: the fee, or the waived fee of one wei; absent for a `ReferralSplitter`'s `Referred`, which takes exactly the fee), the `outcome` (`paid`, `self_referral`, `refused`, and from a `ReferralSplitterV2` `waived`, a waived fee with no share), and for a paid share above zero its `delivery`: `forwarded` to the holder, or `held` in the escrow for the handle's claim, then `claimed` by its holder |
| `GET /v1/referrals/handle/{platform}/{handle}?before=&limit=` | Every bind on any chain that named the handle as its referrer, whoever holds it now and whether or not anybody does, newest first: the `handle` as the store knows it, and each referral as in the address list, with the `handle` as its `referrer`. A handle nobody referred answers an empty list |
| `GET /v1/referrals/node/{node}?before=&limit=` | The same, by handle node: for a handle whose text no event carried, such as one whose shares are held while nobody has bound it |
| `GET /v1/status` | Every chain the store holds: chain id, contract, escrow, referral splitter, last indexed block, chain head, lag, when the indexer last reported and how long that report is still good, last window error, its protocol values (below), and the read-model version |
| `GET /health` | Liveness |

Every read spans every chain the store holds, and every result carries its
`chainId`; `?chain=8453` narrows a read to one chain. Nothing about chains
or contracts is configured on the API: the indexers wrote it.

**Protocol values.** Each chain in `/v1/status` carries what its contracts
answer about binding and paying there, all read at one block,
`protocolBlock`: the registry's `operationDomain`, `nodeKeyed` and
`proofVerifier`, the splitter's `bindFee` and `shareBps`, the escrow's
`sourceFeeRecipient`, and per platform (`platform`, `platformId`)
`acceptsBindings`, the `verifier` in the Proof Verifier's slot 1, `quote`
(the registry's `quoteBind`: the Notary Fees a bind forwards),
`proofLifetime` in seconds, the `notaryService` and its `notaryFee`, or the
`jwtRoots` list of a signed-token platform, and `sourceFee`, what a deposit
whose source is on the platform pays the escrow on top of its amount (`"0"`
while unset), for the platforms the indexer knows. A value whose view
reverted, or whose contract is unset, is absent. The indexer reads them
through Multicall3 once a catch-up reaches its target, after it starts and
after a window that logged a change to one (a fee, a share, a verifier slot,
trust or JWT roots, a Notary Service's fee or keys, the Proof Verifier, a
source fee or its recipient, an upgrade). The escrow's `source_fee_set` and
`source_fee_recipient_set` events are in the chain's history too, the only
place a fee for another source platform shows. A failed read is tried again on the next
catch-up; after a change it withdraws the values, so `protocolBlock` and
every value answer null until a read succeeds.

A history is ordered by block time, then chain, block and log index, so one
spanning chains interleaves them in time. Each chain's entries are as of its
own index: an entry a lagging chain commits later, older than a page already
read, shows on a fresh read from the top. Every history and escrow list pages
by cursor: a page holds `limit` entries (1..100, default 20) and, while more
remain, a `next` to pass back as `before`. The unclaimed list ranks by
amount, so a slot whose amount moves between two pages may show twice or not
at all. Each entry carries the event in `event`, tagged by `kind`
(the journal's kinds, fields named as the contract names them), and the
handle it concerns. Amounts and rounds are `uint256` decimal strings; the
chain's own coin is the EIP-7528 token `0xEeeeeEeeeEeEeeEeEeEeeEEEeeeeEeeeeeeeEEeE`.
Anybody can deposit a token they wrote, so show the tokens you recognize.

A `deposited` or `forwarded` event carries `source`, the post the sender
says it pays for, as the log gave it: `{ "platform", "platformId", "id" }`.
`platform` is the short key (`"x"`) when this build knows the id, else
`null`; `platformId` and `id` are 32-byte 0x-hex, the platform id and the
raw post id (a numeric id is the big-endian integer, text is left-aligned
and zero-padded). It is `null` when
the log carried `(0, 0)`, and for a deposit the escrow logged before it
logged a source; the indexer decodes both shapes of the two events. The
libID spec's per-platform template makes the link, and the API builds none:
show no link for a platform the spec does not define, or an id that does not
match its platform's format. Anybody can log any pair: for a 1-wei deposit
on a source platform with no fee, or to a held handle, which gets the fee
back; otherwise for 1 wei plus that platform's `sourceFee`.

A `deposited` event also carries `sourceFee`, the log's `fee`: what the
sender paid the escrow for the source, in the chain's own coin and apart from
`amount`, as a decimal string. It is `"0"` without a source, while the
escrow's fee is 0, and for a deposit logged before the fee. A `forwarded`
event has none: the escrow returns the fee of a deposit it pays through.

Every escrow amount (claimable, awaiting, refundable, a handle's and the
unclaimed list) of a token `/v1/stats` prices also carries its `decimals`,
`value` (the amount after decimals, a decimal string) and `usd`, and for the
chain's own coin or a `STATS_LISTED_TOKENS` token its `symbol`, at the
prices of the `/v1/stats` answer being served; the answer's
`pricedAt` is that answer's `pricedAt`. Any other token answers raw units
alone. The price source is asked at most once per `STATS_TTL`, by the
`/v1/stats` computation every request shares: the request that finds the
answer stale runs it, each call to the source bounded by 5 s, and requests
meanwhile wait for it. When the computation fails the amounts are valued at
the last prices, each while it is under a day old, and answer at once for
`STATS_DEADLINE` after the failure; with no price held they answer unpriced
with no `pricedAt`.

A `deposit` names a handle by its node alone: the store knows no platform
for it (`platformId` is absent) until a bind, a `HandleRevealed`, a
publish or a retire names one, and a bind before `START_BLOCK` names none. Asking by text works from the first deposit: the escrow and history
routes fold the text's A-Z and hash it, the way `depositToHandle` does, so
`/v1/escrow/handle/x/Bo%22b` finds a deposit to `Bo"b`.

**Handle text shows once the chain disclosed it.** Every response that
carries handle text (`handle` in resolutions, search hits, histories and
escrow amounts) takes it from `names.handle_nodes`, the map every
`HandleRevealed` fills, whichever contract logged it and whoever sent it: a
payer's `depositToHandle` shows a held handle beside its holder, as the
holder's own `publish` does. The API explores the chain's history, so a name
its holder later withdrew or replaced, or a handle that passed to another
account in an unlisted bind, still shows the text once disclosed;
`published` says whether it is the holder's name now: one per holder, on
whichever platform. Text is stored
only when it is a token a circuit hashes (printable ASCII without `"` or `\`,
within the circuit's buffer) and it hashes to the node it names; a public
transfer to text no account can bind keeps its deposit but not its text.
Search lists disclosed handles only. A binding nothing disclosed still
resolves by text or by node, without text in the answer.

`{platform}` is a short key (`x`, `github`, `google`, `telegram`) or a 0x-hex 32-byte
platform id. A text route takes non-empty UTF-8 text and hashes it with
`libid-identity`, so it needs a platform this build knows: an unknown id is
`invalid_platform`, and the node routes answer for any platform and any
text. A resolution route folds the handle and checks
it is a token a circuit hashes; the escrow and history routes only fold it, as
the chain does.

Errors share one envelope — `{ "error": { "code", "message" } }`. The `code`
is stable and machine-readable; the prose is for humans and may be reworded.
Resolution 404s distinguish `handle_not_bound` (on a known platform, whether
or not anything was ever bound on it), `handle_not_final` (under `?view=final`,
a chain's newest bind or retirement there is not final yet, the chain's index
is behind its final block, or the chain has no final block yet: after an
indexer restarts, until a window commits, unless its first poll finds the
cursor at or past the final block on a block the chain still holds),
`handle_retired`, `id_not_bound` and
`handle_impossible` (text no circuit hashes); a referral code is `code_not_issued` (404) or
`code_ambiguous` (409); `not_synced` is the 503 before the first window,
and `stale` the 503 of a request for one chain (`?chain=`, or the chain in
its path) whose index the ENS gateway would refuse: its indexer's report
expired, it trails the target by more than `ENS_MAX_LAG_BLOCKS`, or it cannot
say. A request across chains answers from every chain however current,
each entry naming its chain; the escrow totals name the chains that are not
in `behind`, and `/v1/status` gives each chain's lag. `/health`
and `/v1/status` never answer `stale`. `stats_backing_off` is the 503 for `STATS_DEADLINE` after a failed
`/v1/stats` computation, and `busy` the 503 of a request still unanswered at `REQUEST_TIMEOUT` or of a read the database stopped at its statement timeout or a `/v1/stats` computation's `STATS_DEADLINE`;
bad input is `invalid_platform`, `invalid_address`, `invalid_node`,
`invalid_tx_hash`, `invalid_chain`, `invalid_cursor`, `invalid_argument`, or, for a path or query
string that does not parse at all, `invalid_path` and `invalid_query`;
`internal` is a 500.

## Campaign route

`POST /campaign/v1/activity` answers, for a batch of up to 1,000 identifiers,
what the wallets they reach did on handles.link in a period, and an opaque
key per wallet, so a campaign partner can count one person once across rows
without learning the wallet. It is mounted only when both settings below
are set; with neither, the route is absent, and with one alone the service
refuses to start. It sits outside the CORS layer: its caller
is a server holding a key, never a browser.

| Variable | Default | Meaning |
|---|---|---|
| `CAMPAIGN_KEY_SHA256` | unset | The partners the route answers, comma-separated `<partner>:<SHA-256 of its API key, 64 hex digits>`, each hash once; the partner is a name of letters, digits, `-` and `_`, names the lines its requests log, and is part of its person keys: renaming a partner changes them, as a new secret does, so keep the name for a campaign. A key rotates by listing `<partner>:<new hash>` beside `<partner>:<old hash>`, then dropping the old: the partner's person keys stay the same. The key itself never reaches the service |
| `CAMPAIGN_PERSON_SECRET` | unset | The HMAC-SHA256 secret person keys are made with, at least 32 bytes. Each partner gets its own person key for a wallet, so two partners' lists do not join on them. A new secret gives every wallet a new person key, so a new campaign with a new secret is unlinkable to the last |

**Request.** `Authorization: Bearer <key>` and a JSON body with exactly one
identifier list and the period `[from, to)` in RFC 3339:

```json
{
  "entries": [
    { "email": "alice@example.com", "x_id": "123" },
    { "wallet": "0xA…" }
  ],
  "from": "2026-11-10T00:00:00Z",
  "to": "2026-12-10T00:00:00Z"
}
```

`wallets`, `x_ids`, `x_usernames`, `emails` or `telegram_ids`, a list of one
type, make one row per identifier, as in `{"emails": ["alice@example.com"], "from": …, "to": …}`;
in `entries`, each entry is one person, by any of `wallet`, `x_id`,
`x_username`, `email` and `telegram_id`. Rows are answered in the order sent.

| Identifier | Well formed when | Reaches |
|---|---|---|
| `wallet` | `0x` and 40 hex digits, any case | The wallet itself, once it acted as a holder, sender or claimer: a wallet named only as a fee receiver or a recipient answers `null` |
| `x_id` | 1 to 20 digits with no leading zero: the X account's numeric id | The wallet holding that X account on each chain |
| `x_username` | An X username without `@`, any case | The wallet holding that username on each chain |
| `email` | One `@`, and printable ASCII without `"` or `\` | The wallet holding the Google account of that address on each chain. The address is matched as typed, folding only `A`–`Z`: `a.b@gmail.com` and `ab@gmail.com` are two addresses |
| `telegram_id` | 1 to 20 digits with no leading zero: the Telegram account's numeric id | The wallet holding that Telegram account on each chain |

A malformed identifier costs only itself: its row answers from the
row's other identifiers and still echoes it. A row is `null` when none of
its identifiers is well formed and reaches a wallet.

**Answer.** `data`, one record per row asked, in order, and `chains`. A
record is flat: the identifiers as sent, under the keys they were sent by;
`personKeys`, the sorted `HMAC-SHA256(CAMPAIGN_PERSON_SECRET, partner || wallet)`
of each wallet the row reaches, `partner` the asking partner's name and
`wallet` its 20 bytes; then what those wallets did together in the period
over every chain: ten numbers, `transfers`, `newPeople`, `joined`, `active`,
`received`, `referrals`, `referredXAccounts`, `links`, `xAccounts` and
`published`, and two objects, `referredAccounts` and `accounts`, each a
number under every platform's key: `x`, `github`, `google` and `telegram`.
A row that reaches no wallet keeps its identifiers, `personKeys: []` and
every count `null`, the two objects too; a wallet that did nothing answers
zeros. Two records sharing a person key reach the same wallet. `chains`
holds each chain's `/v1/status` entry: `lastIndexedBlock`, events after
which are not in the answer yet, `lagBlocks`, how far that trails the
chain's confirmed head, and `indexerReportedAt`.

**Final figures.** A period's answer is final once every chain answers
`lagBlocks` of at most 32 and an `indexerReportedAt` at least 600 seconds
after `to`. Each identifier reaches the wallet it was linked to at `to`. An
identity first linked after `to` is not found for that period, and so is one
that, after `to`, re-linked away from a username another account had taken. At a report, a chain's index stops at most `CONFIRMATIONS` +
`lagBlocks` blocks short of the head its cycle read: on the slowest served
chain, Ethereum at 12 seconds a block, (5 + 32) × 12 s = 444 s, under the
600 s; every other served chain's tail is shorter.

Two records of the fixture in `bin/usernames-api/tests/campaign.rs`, asked by
its partner `campaign-suite`: one by an email and an X id, one by a wallet
nobody used:

```json
{
  "data": [
    {
      "x_id": "7700000001",
      "email": "campaign.alice@example.com",
      "personKeys": ["0x0b9da8601e0483dbaf7c2b781d03b172bc237929fe3a7ffc7a3d247604a43e36"],
      "transfers": 0,
      "newPeople": 0,
      "joined": 0,
      "active": 0,
      "received": 3,
      "referrals": 0,
      "referredXAccounts": 0,
      "referredAccounts": { "x": 0, "github": 0, "google": 0, "telegram": 0 },
      "links": 3,
      "xAccounts": 1,
      "accounts": { "x": 1, "github": 0, "google": 1, "telegram": 1 },
      "published": 1
    },
    {
      "wallet": "0x3C3C3C3C3c3C3c3C3C3C3C3C3c3c3c3c3c3c3c3C",
      "personKeys": [],
      "transfers": null,
      "newPeople": null,
      "joined": null,
      "active": null,
      "received": null,
      "referrals": null,
      "referredXAccounts": null,
      "referredAccounts": null,
      "links": null,
      "xAccounts": null,
      "accounts": null,
      "published": null
    }
  ],
  "chains": [
    {
      "chainId": 31701,
      "names": [],
      "contract": "0x1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d",
      "escrow": "0xe5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5e5",
      "referralSplitter": "0x5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b",
      "lastIndexedBlock": 200000,
      "chainHeadBlock": null,
      "finalBlock": null,
      "lagBlocks": 0,
      "indexerReportedAt": 1796257382,
      "reportValidFor": 120,
      "lastWindowError": null,
      "proofVerifier": null,
      "bindFee": null,
      "protocolBlock": null,
      "operationDomain": null,
      "nodeKeyed": null,
      "shareBps": null,
      "sourceFeeRecipient": null,
      "platforms": []
    }
  ]
}
```

**Activity.** Each act counts once for the set of wallets, credited to the
wallet its event names at its block, and in the period by its block's time.

| Count | What it counts |
|---|---|
| `transfers` | Forwards and deposits the wallets sent, each at its block; a deposit refunded later still counts |
| `newPeople` | The distinct handles the wallets deposited to while nobody held them |
| `joined` | The distinct accounts that claimed such a deposit before `to`, each the id node of the claimer's bind, so an account renamed is one person. A claim at or after `to` counts nothing in that period |
| `active` | Of the joined accounts, those whose claimer sent a forward or deposit after its claim and before `to` |
| `received` | Forwards that paid the wallets as holder, at the forward, and the deposits their claims delivered, at the claim. A deposit its sender refunded before the claim is not received |
| `referrals` | Referral shares paid to the wallet for another's bind: a share the escrow forwarded, at the bind; a share it held, at the claim that releases it, for the wallet that claims it |
| `referredXAccounts` | Of the binds whose shares `referrals` counts, the distinct X accounts bound, each the id node of the bind that paid the share: one invitee's X account bound on two chains is two referrals and one X account. A bind of another platform counts in `referrals` and `referredAccounts` |
| `referredAccounts` | `referredXAccounts` for every platform, under its key: `x` is `referredXAccounts` |
| `links` | Identities linked, once per wallet, identity and chain, however often re-bound: one identity bound on five chains is five links |
| `xAccounts` | The distinct X accounts the wallets bound, each its id node, over every chain: one X account bound on five chains, or renamed, is one |
| `accounts` | `xAccounts` for every platform, under its key: `x` is `xAccounts` |
| `published` | Names the wallets published, once per wallet, name and chain |

`newPeople` counts distinct handles paid, and `joined`, `active`,
`xAccounts`, `referredXAccounts` and the numbers in `accounts` and
`referredAccounts` distinct accounts, over all chains; none
counts wallets. Each is distinct within the period: a partner summing periods
counts an account once in each period it was bound in. `transfers`, `newPeople` and
`received` cost a sender only gas and one unit of any token, since a deposit
may go to any handle; `joined`, `active`, `links`, `xAccounts`, `accounts`,
`referrals`, `referredXAccounts` and `referredAccounts` each need a bind. A payment between two wallets of one row is the person paying
itself and does not count, and a bind one of them referred to another is the
person inviting itself and counts in none of `referrals`,
`referredXAccounts` and `referredAccounts`; neither do a referral splitter's deposits and
forwards on its own chain, which are `referrals`. Every payment counts, in any token and of
any amount: a token anybody wrote and a payment of one unit cost only gas.
No price or amount enters the answer, so a period's counts depend on the
chain alone.

**Refusals**, in the API's error envelope, each in fixed words that never
quote the body: `unauthorized` (401) for a missing or unknown key;
`invalid_argument` with 413 past 128 KiB, unread, and with 400 past 1,000
identifiers across rows, for a body that is not one list and a period,
and when `from` is not before `to`; `busy` (503)
when a replica's two batch slots stay taken for a second, or when a batch's
read runs past 20 seconds. Send batches one or
two at a time: the slots keep the connections `/v1` and the ENS gateway read
through.

**Read time** grows with the on-chain activity around the rows a batch asks.
A batch answered `busy` at its 20 seconds answers when sent smaller.

**Data.** Every chain the store holds, each from its registry's deployment
block to `last_indexed_block`. A wallet is reached through the identities it
held at `to`: an identity re-bound to another wallet reaches the old one for
a period before the re-link, but for the exception in "Final figures". The service hashes identifiers into nodes itself and logs
no body, identifier, node, wallet or key.

## ENS gateway

`usernames-api` also serves the ERC-3668 endpoint behind
[`HandleResolver`](https://github.com/libid-org/libid-contracts/blob/main/solidity/contracts/ens/HandleResolver.sol),
so a name in an X bio resolves in a wallet that has never heard of libID. It is
mounted only when `ENS_SIGNER_KEY` is set; unset, the route is absent rather
than present and failing.

```
GET /ens/{sender}/{data}.json   ->  { "data": "0x…" }
GET /ens/status                 ->  { "chains": [ { "chainId", "names", "lagBlocks",
                                      "indexerReportedAt", "reportValidFor",
                                      "ambiguous", "stale" } ] }
```

The resolver reverts `OffchainLookup` carrying this endpoint, the client fetches
the blob, and a second `eth_call` hands it back to `resolveWithProof`, which
verifies the signature and returns the record. Both on-chain halves are `view`.

| Variable | Default | Meaning |
|---|---|---|
| `ENS_SIGNER_KEY` | unset | A hex secp256k1 key, or an AWS KMS key id, alias (`alias/…`) or ARN, told apart by shape; with KMS the private material never enters the process, and region and credentials come from the ambient AWS chain (IRSA in the cluster). Setting it mounts the route; startup logs the signer address the resolver must trust |
| `ENS_RESOLVER_ADDRESS` | — | Required with a key. The `HandleResolver` of the gateway's domain; it answers for every indexed chain, since the request's coin type picks the chain. Every answer is signed for this address, whatever `{sender}` the path carries; a request naming another resolver is refused with a 400, so a value that fell behind a `setResolver` is a visible error rather than a signature the resolver rejects |
| `ENS_CHAIN_ID` | `1` | The chain whose ENS registry the resolver is set in: `1` for Ethereum, `11155111` for Sepolia. A bare `addr(node)`, which is all a wallet on either network sends, is answered for this chain |
| `ENS_DOMAIN` | `handles.link` | The domain the gateway's names sit under. A deployment that answers under a subname sets it (`testnet.handles.link`), and its names are then `alice.x.testnet.handles.link`; a name outside the domain is refused with a 400 |
| `ENS_TTL` | `5m` | How long an answer stays good; the resolver enforces it. At most `55m`: the resolver's `MAX_LIFETIME` less five minutes for the chain to trail |
| `ENS_MAX_LAG_BLOCKS` | `32` | How far behind the chain the index may be and still assert anything, in the gateway and in a read route asked for one chain. The target moves with the blocks where one `MAX_BLOCK_RANGE` window reaches it; a longer catch-up sets it first and the cursor follows window by window |

**Null is an answer; stale is not.** A name nobody holds gets a *signed* null —
a wallet has to trust "nobody holds this" as much as it trusts an address, or
every unclaimed name looks like an outage. An index further behind than
`ENS_MAX_LAG_BLOCKS` gets an *unsigned* 503 instead, so the client falls through
to the next endpoint in the resolver's `urls`. Signing a null from a stale
index would assert the absence of a binding that may already exist.

**Two bounds, because one cannot see the other's failure.** `ENS_MAX_LAG_BLOCKS`
measures the cursor against the target — and both are the indexer's own
writes, so an indexer that stopped (crashed, lost its RPC, waiting on the
writer lease) freezes them together and reads as caught up for as long as it
stays down. So beside every target it sets, the indexer also declares how long
that report may be trusted (`STALE_AFTER`, four poll intervals plus a
minute unless set), renewing it per cycle and per committed chunk; the gateway
refuses a chain whose report has expired. The expiry is stamped and read back
with the database's clock, so no host's clock enters into it, and every
indexer sets its own, so slow chains and fast chains each expire on their own
schedule. Every row involved is keyed by chain: one chain's dead indexer
expires that chain alone, and the others keep answering.

`GET /ens/status` lists every served chain with its position and whether it
would be refused right now; `/v1/status` lists them as the indexers left
them. `lagBlocks` is one number in both: the blocks the cursor trails the
target, which `ENS_MAX_LAG_BLOCKS` bounds. Both are for alerting. A
readiness probe may look at the STATUS CODE of `/v1/status`, which is 200
whenever the database answers, but never at a chain's `stale`,
`reportValidFor` or `lagBlocks`: one stopped indexer would take every chain
out of rotation, when the gate already refuses that chain alone. And the
report does not say that the windows commit. Where one window reaches the
target, its commit alone moves the target and renews the report: a loop whose
window keeps failing leaves `lagBlocks` as it was and lets the report expire,
as a stopped one does, and `lastWindowError` tells the two apart. A longer
catch-up sets the target first: `lagBlocks` then shows how far the cursor
trails it, and the report stays fresh though the windows fail.

**One gateway, every chain in the store — and a refusal for the rest.** The
gateway serves whatever chains indexers have written into the database, read
per request: nothing lists them, and an indexer for a new chain is discovered
— and gated on its own lag — from its first committed window. The resolver
carries ONE `urls` list for every
query it can answer; it cannot route by coin type. ERC-3668 has the client
walk that list until something succeeds, and a signed null is a success — so
a gateway that signed null for chains it does not hold would end the walk and
deny a binding the next endpoint existed to serve.

So the answers divide three ways: an address or a signed null for a chain in
the store, a signed null for a coin type naming no EVM chain at all, and an
unsigned 503 for an EVM chain the store does not hold. Only the last lets the
walk continue, which is exactly when it should. A chain's names in a name
(`alice.x.base.handles.link`) are the chain's own metadata: its indexer writes
them from `CHAIN_NAMES` at every start, replacing what it declared before, and
the gateway reads them per request. A name belongs to one chain across the
store — an indexer declaring a name another chain holds refuses to start — and
is never a platform key, so the parse stays unambiguous. A label naming no
chain in the store is a name nobody holds. To stop serving a chain, stop its
indexer, then delete its `names.chains` and `names.chain_names` rows (and its
projection rows); the gateway stops listing it on the next request. A database shared by
deployments is a served set shared by their gateways — give a gateway its own
database to narrow it.

**Coin types are matched, not decoded.** ENSIP-11 names a chain by
`0x80000000 | chainId`. Forwards that is exact for every chain id; backwards it
is not, because above 2³¹ the bit is already set and two chain ids land on one
coin type. So the gateway compares a query's coin type against the chains it
serves rather than computing a chain id from it.

That is what lets the eden testnet work: its chain id is 3735928814
(`0xDEADBFEE`), the OR leaves it unchanged, and a gateway that decoded would
have got 1588445166 and refused every eden name. The one genuinely ambiguous
store — holding 3735928814 AND 1588445166 together — is refused per request,
unsigned, so a wallet walks on rather than being answered with a guess;
`/ens/status` marks both rows `ambiguous`. A gateway sees only its own store,
so one resolver's `urls` must not list gateways whose stores hold two chains
of one coin type: each answers for the chain it holds, and the first to
answer ends the walk.

**Bare `addr(node)` asks for the registry's own chain.** It is coin type 60:
the coin of the chain whose ENS registry was asked, so Ethereum mainnet
through the mainnet registry and Sepolia through Sepolia's. A wallet on either
network sends nothing else — MetaMask asks that network's registry and passes
no coin type — and it sends what it is given on that network. The gateway
is told its registry's chain as `ENS_CHAIN_ID`; a deployment that does not
index that chain refuses the bare query.

**A name resolves through its node.** The gateway inverts the label to a
handle, hashes it with `libid-identity` into the SHA-256 handle node, and
answers that node's holder; `sql/ens_answer.sql` says which bindings it
answers for. A platform label this build does not know is a name nobody
holds, answered with a signed null, so roll out a gateway that knows a
platform before that platform's binds go live.

**Where answers come from.** The indexed model, and nothing else: the gateway
opens no RPC and takes no per-chain configuration. Answers are as of the
indexer's last committed window, kept `CONFIRMATIONS` blocks deep, which is
what `ENS_MAX_LAG_BLOCKS` and the indexer's own report guard.


**Tested against the real resolver.** `bin/usernames-api/tests/end_to_end.rs`
deploys the `HandleResolver` the `libid-contracts` crate ships on anvil and
walks the protocol as a wallet does:
`resolve` reverts `OffchainLookup`, the revert is decoded, the gateway signs
the answer in process, and `resolveWithProof` on chain turns it back into an
address. A second case signs with a key the resolver does not trust and
asserts the contract's own `UntrustedSigner` — so the passing case proves the
chain checked something rather than that something returned bytes.

**Addresses without a name.** A Google address is bound as proved, and its
alphabet is wider than a label's: `_` and `+` are both legal in an address and
neither can appear in an ENS label. No substitution is available — unlike X and
Telegram, where `_` maps to `-` because neither issues `-`, a Google address
may hold both, so the map would not be reversible, and an irreversible map on
a payment path is worse than no name. Such accounts are reachable by address,
not by name.

## Read model

Schema `names`, all tables keyed by `chain_id` (one process follows one
chain; a second deployment can share the database):

- `events` — append-only journal of every decoded log, the audit trail and
  what the histories list: one typed column per event parameter, set for the
  kinds that carry it, and the handle node the event concerns, which a handle
  history reads. It holds no handle text: a disclosure's text is in
  `handle_nodes` alone. A deposit's or a forward's `source_platform` and
  `source_id` are both NULL for no source; a deposit's `source_fee` is 0
  then. `CeremonyBound` and `BindFeePaid` have no projection of
  their own: nothing resolves by which client authenticated a binding or what
  fee it paid
- `ids` — mirrors `idBindings` + `handleNodeById`: id node → holder, current
  handle node
- `handles` — mirrors `handleBindings` + `idNodeByHandle`: handle node → holder;
  `owner NULL` mirrors the contract's retirement, and the `observed_at`
  watermark survives it the way the contract keeps it
- `published` — each holder's one name, as its platform and the node it
  hashes to; a row exists exactly while the contract's `primaryHandles`
  entry is set
- `handle_nodes` — the platform of every handle node a bind,
  `HandleRevealed`, `HandlePublished` or `HandleRetired` named, and the text
  a `HandleRevealed` carried, a token a circuit hashes, folded and checked
  against its node; kept whatever happens to the name or the handle after.
  A bare deposit names none
- `escrow_held` — mirrors HandleEscrow's `held` and `round` per handle node
  and token
- `escrow_refundable` — mirrors `contribution`: each sender's contribution
  to a slot in its current round, with the `refundableAt` its last deposit
  set; a refund deletes its row, a claim every row of the round
- `address_events` — which addresses each journal row involves, with their
  roles, dated by its block. A bind's previous holders are read from the
  rows it changes; a ceremony's and a fee's handle and payer are the bind's
  before them in their transaction
- `stats_counts` — what `/v1/stats/days` reads, per chain, measure, UTC
  day and key: the rows counted, the amount they moved, the distinct wallets
  and the new ones among them. The measures are `users`, the chain's share
  of `all_chains_users`, `links` per platform, `fees` per receiver and
  under an empty key for every receiver together, and `deposited`,
  `forwarded`, `claimed`, `refunded` and `onboarding` per token and under
  an empty key for every token together, and `shared_forwarded` and
  `shared_escrowed`, the paid referral shares by where the escrow put them
  at the bind, under an empty key
- `stats_totals` — the same over every day: what `/v1/stats` reads
- `stats_wallet_days` — each wallet once per day under a measure and key,
  so a wallet counts once a day; the users across chains sit under chain 0
- `stats_firsts` — each wallet's first day under a measure and key, under
  chain 0 across chains; a fold that sees the wallet earlier moves it there
  and names the day it left in `moved_from`

`chains` holds one row per chain: the version and contracts its rows were
written from, the registry's deployment block, the cursor, head and target,
the last report and window error, and the protocol values `/v1/status`
reports, with the block they were read at.

Each window commits in one transaction — journal, projections, the rows it
journaled folded into the stats rollups, and cursor together — and the
journal's `(chain, block, log)` conflict gates the projection writes and
the fold, so a crash or an overlap replays a window and converges. A chain
whose journal was written before the rollups existed is folded page by page
(10,000 rows) when its indexer next starts, before it indexes; each page
commits with how far the fold got, so a restart goes on from there. A
rollback by the undo gives the chain's own rollups back as they stood; one that
replays the journal, and an added splitter's backfill, delete them and fold the
journal again. Neither reads another chain's journal: of the wallets whose rows
went, the days and first days that no chain's `users` rows hold any more leave
chain 0, and come off the chain's own share, which may go below zero. Folds
share an advisory lock that such a correction, or a clear, takes alone. Two
chains' folds of one wallet write its rows across chains in wallet order, so
the second waits on the first and they never deadlock; a window that fails
anyway is retried from the cursor.
One process holds a per-chain Postgres advisory lock while it may write; a
second instance (a rolling-deploy overlap) blocks on it instead of
interleaving.

Bump `SHAPE_VERSION` (in `db.rs`) when what the indexer writes changes but
the tables do not, such as a new value in an existing column: the next start
clears that chain's rows — co-tenant chains untouched — and replays it from
the deployment block. Bump `STATS_RULE` (in `db.rs`) when what a journal row
counts in the stats rollups changes: each chain's next start clears its
rollups and the users across every chain, and folds its journal again, page
by page under its writer lease, with no replay; the other chains' journals
fold those users again as far as their rollups hold them. A start after an
older build, one without `chains.stats_rule`, claimed the chain folds again
the same way, since that build folds by its own rule. The fold runs in the
start, before the chain indexes again: its cursor waits while the journal
folds, and `/v1/stats` and `/v1/stats/days` serve partial counts for that
chain and across chains until it ends. Each chain's fold also refolds the
users across every other chain's journal under the clear lock, so the first
start of N chains runs N such folds, and the other chains' writes wait on
each. This is the one path that builds the users across chains from the
journals alone, so a wrong row there, which a rollback and a replay leave,
goes with a bump. A chain no indexer starts keeps the
rollups the earlier rule folded. A change to the tables is a new
migration after the last one, which the running database takes in place at
the next start and which needs no bump (see **Database** under Deploying).
A replay is only for data the index lacks; the change that needs one names
that data and the replay's cost. The stored version
also lists every `KnownPlatform`, so a build that learns a platform replays
too, and keeps that platform's disclosed text. Changing
`IDENTITY_REGISTRY_ADDRESS` or `HANDLE_ESCROW_ADDRESS` triggers the same
per-chain replay, because the old contract's bindings are not the new
contract's bindings. Adding a referral splitter does not: every binding
stays valid, and the indexer reads the new splitter's logs from its start
to the cursor, journals them and rebuilds the chain's projections and
stats from the journal (`REFERRAL_SPLITTERS`).
A `ReferralSplitterV2` logs `BindFee` for every bind through it, which
the indexer reads as a referral with what the bind paid. A bind that named
no referrer logs the zero node, as `no_referral`, or as `waived` when it
paid the waived fee; the journal keeps it, and no referrer lists it. A share of zero (a share rate of zero) makes no escrow deposit, so it
has no delivery and counts under neither `shared_forwarded` nor
`shared_escrowed`; the bind's fee counts under `fees` and `splitter_fees`
as every fee does.

## Deploying

Every push to `main` and every `v*.*.*` tag publishes **two** linux/amd64
images (`:main`, `:latest`, `:<version>`, `:sha-<commit>`); PRs build both
without pushing so packaging cannot rot:

| Image | Runs | Listens | Needs |
|---|---|---|---|
| `ghcr.io/libid-org/usernames-indexer` | the indexing loop | nothing | RPC + a writer lease |
| `ghcr.io/libid-org/usernames-api` | the read API | `0.0.0.0:8080` | the database only |

**Database.** The indexer indexes the node-keyed `IdentityRegistry` and
`HandleEscrow` of the libid-contracts release `Cargo.toml` pins, from the
registry's deployment block or from `START_BLOCK`. It refuses a registry
whose `nodeKeyed()` does not answer true, and a database that applied
another version of one of its migrations. The schema is the migrations in
`crates/usernames-core/migrations/`, applied in order at every start: a
release that changes the tables adds the next one, and the database takes it
in place, with no replay. An applied migration never changes. Chains upgrade
one at a time: a migration leaves tables the previous release's indexer can
still write, and an indexer takes a database a later release migrated, so
the first upgraded chain migrates the database while the others keep
running. What an older indexer leaves out of a row it writes, every start of
its chain on the new release sets: from 0.19.1, the `block` of each handle
an indexer before 0.19.1 added or changed after `002`. From 0.20.0, a chain's
first start on it folds the chain's stats again under this build's rule
(`005`'s `stats_rule`), `splitter_fees` included, so fees an older indexer
folded after `003` are counted. No chain's referral splitters change until
every chain runs 0.20.0: an indexer before it never writes `names.splitters`.
From 0.20.1 an added splitter keeps the chain's rows; 0.20.0 replays the
chain for it. Either refuses a list without a splitter the chain indexed, so
the way back from 0.20.1 keeps every splitter it added in the list.
A `ReferralSplitterV2` is listed only once every chain's indexer and the API
run 0.20.0 too: an older indexer skips its `BindFee` as an unknown event,
which no later start replays, and an older API answers 500 on a `waived` or
`no_referral` row. Images up to 0.18.1 refuse a
database that applied a migration they lack, and 0.19.0 carries another
`002`, so none of them starts on a database 0.19.1 migrated: the way back
from a bad migration is a release that fixes forward, or the database
restored from before it. The release's API starts
after its indexer migrated the database: it reads the new columns. `001`'s
opening comment predates this rule; its bytes stay as released databases
applied them. To reuse a refused database instead, stop every process on it
and run `DROP SCHEMA names CASCADE; DROP TABLE _sqlx_migrations;` first; that
keeps `pg_trgm`, which a least-privilege role cannot create.

A release that reads a new HandleEscrow event shape goes out before the
escrow's proxy is upgraded to the code that logs it: deploy it, let every
chain catch up, then upgrade the escrow. An older indexer would skip the new
events, and this one stops at an escrow topic it does not read: the window
fails, `/v1/status` shows it as `lastWindowError`, and the cursor stays
before the log until an indexer that reads it runs. The release whose
deposits carry a `source` and its fee adds migration `008`, taken in place
with no replay: a deposit indexed before it, or after it by an older
indexer, reads as one with no source and a source fee of 0, as its log was,
and a chain's `protocolBlock` and protocol values answer null until its
first read on this release. Once the escrow runs that code, every
`Deposited` and `Forwarded` it logs has the new shape, with a source or
without, and its source fee settings are new events too. If the escrow's
`Upgraded` to it is at or below a chain's cursor when the older indexer
stops, that indexer skipped any logs of the new shape. Nothing checks this:
before the new indexer first runs on a chain whose escrow is already
upgraded, compare the block of the escrow's `Upgraded` log with the chain's
`lastIndexedBlock` on `/v1/status`. At or below it, index the chain into a
new database with a full replay, which takes as long as the first index
did. The indexer reads
escrow logs from libid-contracts 0.21 on: a log in an older shape stops it.

Probes belong to the API: `GET /health` for liveness; for readiness gate on
the status code of `GET /v1/status`, which is 200 whenever the database
answers — the resolve endpoints answer 503 until the first window lands. It sends permissive CORS for GET, so a browser UI (handles.link) can
call it directly from any origin. The indexer exposes no port; supervise it on
process liveness, and alert on `lagBlocks` and `reportValidFor` from the API's
status — the first cannot move once the loop stops, the second counts down
exactly then — or on `/ens/status` for every chain the gateway serves. Never
fail readiness on those fields: one stopped indexer would take every chain
out of rotation.

`docker compose up -d --build` runs the full stack locally against the
compose Postgres — set `RPC_URL` and `IDENTITY_REGISTRY_ADDRESS` in
`.env` first.

## Caveats worth knowing

- **Node tags are compiled in**: text routes hash with the tags and rules
  `libid-identity` carries. A platform this build does not know is reachable
  by node only.
- **Reorgs**: the loop commits nothing above `CONFIRMATIONS` blocks behind
  the head. It keeps the hash of each committed window's last block, down to
  the newest at or `REORG_DEPTH` blocks below the final block, and each poll
  compares the newest with the chain. On a difference it walks back to the
  newest kept block the chain still holds and, in one transaction, takes the
  chain back to it: the journal above it goes, every projection and the stats
  rollups stand as they did there, and the protocol values are withdrawn until
  the next read. A reorg that also replaced the oldest kept block stops the
  chain with a window error naming the blocks replaced; it needs a replay,
  which a `SHAPE_VERSION` bump or a new database starts. A chain with a cursor
  and no kept hash, as an upgrade from a release before `names.blocks` leaves
  it, first keeps the hash of its cursor, or of its final block when that is
  lower, and then indexes the blocks above that one again: under a `FINALITY`
  tag, once per chain, a rollback that replays its journal.
- **Undo**: each window that keeps its hash also records, in `names.undo`, the
  rows its writes replaced, down to the same block. A trigger on every derived
  table does it. A rollback puts those rows back, so it takes as long as the
  blocks it removes need. Where a window above its block recorded nothing (one
  of an earlier release, one deep below the head, or one before a write that
  drops the undo), it rebuilds everything from the journal instead, about as
  long as indexing it took. The log says which. A repair of such a table by
  hand runs in a transaction that starts with `SELECT set_config('names.undo',
  'off', true)` and deletes the chain's rows from `names.undo` and
  `names.undo_windows`.
- **Unknown platforms** index fine (events are self-describing), but their
  disclosed text cannot be checked, so it is not stored, and they cannot be
  asked by text, until `KnownPlatform` (`crates/usernames-core/src/nodes.rs`)
  lists them.
- **Sync state is a caller's concern**: until the first window commits, the
  resolution endpoints answer 503 rather than an authoritative-looking 404.
  After that, a replaying or lagging indexer serves what it has; watch
  `/v1/status` (`lagBlocks`, `reportValidFor`, `lastWindowError`) where staleness matters.
