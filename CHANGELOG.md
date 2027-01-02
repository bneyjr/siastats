# Changelog

All notable changes to siastats are documented here. Format follows
[keepachangelog.com](https://keepachangelog.com); versions follow
[SemVer](https://semver.org).

## [1.2.2] - 2027-01-02

### Fixed
- **Tailer wedge on transient SQLite lock contention (Sia-2 outage,
  2027-01-02, agent frozen 10:36-19:00Z)** — a single
  `OperationalError('database is locked')` during a flush left the
  tailer's connection inside an open transaction (there was no ROLLBACK
  path), so every subsequent `BEGIN` failed with `cannot start a
  transaction within a transaction` while the API poller kept serving
  fresh snapshots — the dashboard still looked LIVE but `last_line_ts`
  was frozen. All three explicit `BEGIN..COMMIT` sites (tailer flush,
  periodic trim, and the poller's vol_hour/state_hour/renter_ts write)
  now ROLLBACK on any failure, and the flush consumes its buffered
  aggregates only AFTER COMMIT — a locked flush preserves every buffer
  (events, rpc, peers, lat, xport, life, notable, meta `__incr__` keys),
  so the follow loop's 5s retry lands the data exactly once with no
  double counting. Regression-tested in `tests/test_flush_rollback.py`
  (15 checks: lock raised, rollback, buffer/meta preservation,
  exactly-once counts, connection stays usable).

## [1.2.1] - 2027-01-02

### Added
- **Signed-negotiation gateway anchor (direct evidence, no correlation)** —
  hostd logs key-signed contract lifecycle RPCs (`FormContract`,
  `RenewContract`, `RefreshPartial`) with the gateway's `peerAddress`. The
  tailer now keeps them in a new `life_events` table, and the agent matches
  each event to the contract whose `negotiationHeight` is closest in time —
  anchoring the height-to-clock mapping on the TIP BLOCK's own timestamp
  (`prevTimestamps[-1]`), because Sia block timestamps lag wall clock by
  2-4h. A match is recorded only when the runner-up contract is 8h+ further
  away (never guessed), and `RefreshPartial` is never matched (it revises an
  existing contract — not a negotiation). The Renters panel gains a
  **signed gw** column + tooltip line. `backfill_life.py` imports history
  from log archives (idempotent).
- **Renter wallet addresses** — the contracts payload carries
  `renterOutput.address`, a renter-controlled siacoin address that is stable
  per wallet across all contracts and renewal chains. Renter tooltips now
  read `renter key: ... / wallet address: ...` (labeled, so raw hex never
  reads as the host's own address).
- **Shared-gateway flag** — when one gateway IP carries traffic for more
  than one renter wallet, the panel tags it `shared gw` and the Top-peers
  annotation lists every renter on that IP instead of overwriting.

### Changed
- **Attribution evidence floor** — a gateway must carry >= 25 RPCs of a
  kind in the window to count as attribution evidence at all. Previously a
  one-burst gateway that coincided with a renter's single delta bucket
  scored a spuriously high correlation and the label flipped
  refresh-to-refresh (seen live: a 1-RPC write winning "corr 0.88" over
  gateways carrying thousands).
- **Column rename: `write IP` / `read IP` -> `write gw` / `read gw`** — with
  a panel note explaining that write gw matches the renter's NET stored
  growth, not gross write volume (a large operator's gross write stream can
  be ~99% churn and carried by a different, much busier gateway).
- **Slab-race cancels reclassified as warnings** — `RPC failed` lines whose
  error is `canceled with error code 0` (renterd racing parallel
  ReadSector streams and canceling the losers) now count as `warn` instead
  of `error`, keeping the error counters tracking real faults (I/O, storage
  errors). `migrate_cancel_warn.py` splits stored history so the fix is
  immediate instead of decaying over 24h.
- **Renters panel moved to the bottom** of the dashboard (user preference).

### Fixed
- **Contracts API pagination** — `/v2/contracts` silently caps a page at
  100 rows; the agent fetched with `limit: 100000` and was missing the
  newest contracts once the fleet crossed 100. It now pages with
  `limit`/`offset`.

### Tests
- `test_renter_rollup.py` extended to 41 checks (evidence floor, shared-gateway
  flag, signed-negotiation anchor incl. ambiguity/RefreshPartial guards).
- New `test_cancel_reclass.py` (5 checks) — covers the cancel reclassification
  and the `process_line` bytes-vs-str contract.

## [1.2.0] - 2027-01-01

### Added
- **Renter concentration panel** — active contracts rolled up per renter
  address (`renterPublicKey`, grouped at the top level — the key is NOT
  nested under a `renter` object), showing stored TB and contract count per
  renter as dual bars, plus share of stored data, 48-hour upload volume and
  per-renter ingress/egress revenue in a detail table.
- **Renter ↔ IP attribution** — hostd logs carry no renter identity (no
  `contractID`/`renterPublicKey` on RPC lines), so the agent derives the
  relation: a cumulative per-renter snapshot table (`renter_ts`, written on
  every contract-list poll) yields per-5-minute upload/download deltas, which
  are correlated against per-IP write/read RPC counts from `peer_min`. Each
  renter gets a correlation-scored **write IP** and **read IP**; matches under
  corr 0.3 are withheld and degenerate (constant, multi-candidate) series are
  left unattributed rather than guessed. The Top-peers table annotates
  attributed IPs with the renter they carry traffic for. On a fresh deploy the
  panel needs a few hours of traffic before IPs appear (attribution needs at
  least two cumulative snapshots and non-degenerate traffic).
- `windows/update-siastats.ps1` now also pulls `page.html` from the lane
  (guarded the same way as the agent), so one-liner updates ship UI changes
  too.

## [1.1.1] - 2026-12-30

### Fixed
- **Windows rotation freeze**: when hostd's lumberjack rotated the log on
  Windows, the live rotation check (fd-vs-path `st_ino` compare) never
  fired, leaving the tailer parked on the renamed file forever — the
  dashboard froze at the last pre-rotation line while hostd kept writing
  the fresh log. Rotation is now also detected by a size guard
  (`path_rotated()`): the live path can never be smaller than the tailer's
  read offset unless it is a different file, so the check is immune to
  `st_ino` quirks on Windows and cannot false-fire on the same file. The
  restart path (checkpoint resume) got the same guard, so a restart during
  a rotation can no longer seek into the wrong file.
- The rotation switch now opens the new file before closing the old fd,
  and transient `stat`/`open` failures during the rotation window are
  retried on the next poll instead of crashing the follow loop.

## [1.1.0] - 2026-12-28

Windows hosts and old hostd versions, proven on a live Windows node
(hostd v2.11 upgraded in place to v2.13.1).

### Added
- **Windows support**: the agent opens `hostd.log` via `CreateFileW` with
  `FILE_SHARE_READ|WRITE|DELETE` (`open_log_read()`), so hostd v2.13's
  lumberjack can rename/rotate the log while the agent holds it. Python's
  builtin `open()` omits share-delete — with a plain handle held, every
  hostd log write silently fails while the node otherwise looks healthy.
  Off-Windows the helper falls back to the builtin open.
- `windows/` deployment scripts, proven end-to-end on a live Windows host:
  `install-siastats.ps1` (idempotent installer — locates the log and API
  without assuming a `hostd.yml`, registers a SYSTEM scheduled task, sets
  Machine-scope `SIASTATS_*` env), `update-siastats.ps1` (one-shot agent
  update with a partial-download guard), `truncate-hostdlog.ps1`
  (in-place truncation "rotation" for v2.11 with a 32 MB tail backup and
  weekly guard task), `fix-apipass.ps1` (poller 401 diagnosis).
- `tests/test_v211_format.py` — synthetic-data test for the ≤ v2.11 formats:
  epoch-float and offset `ts` normalization, logger-derived RPC names,
  `peerAddr` fallback, all asserted against exact UTC minute/hour keys.

### Fixed
- **hostd ≤ v2.11 log formats**: zap logs emit epoch-float `ts`
  (`"ts":1798412749.44`) and non-UTC boxes emit RFC3339 with a local
  offset — both are now normalized to UTC on ingest (previously the tailer
  crashed on float `ts`, and offset keys made the 5 min/1 h windows render
  empty every local evening).
- **v2.11 RHP2/RHP3 RPC lines** carry the RPC name in the logger with an
  opaque `rpcID`, and rhp2 keys the peer as `peerAddr` — both now fall back
  correctly, restoring RPC totals, latency buckets and peer attribution.
  (The peers read/write split degrades to "other" on v2.11 — read and
  write traffic is indistinguishable inside `ExecuteProgram`.)

## [1.0.0] - 2026-12-24

First tagged release. The stack has been running in production on a live
two-node Sia fleet (plus a multi-node hub) since November 2026.

### Added
- Contract expiration histogram: stored TB expiring per day, stacked by
  renewal status (`renewedFrom` linkage — "renewal chain" vs first-term),
  per-day tooltips with contract counts and the renewal split, and a
  7/30-day rollup chip.
- Collateral & revenue at each expiration point: per-day **collateral at
  risk** (`usage.collateral`, equal to consensus `RiskedCollateral()`) and
  **revenue earned** (RPC + storage + ingress + egress usage) as a second
  chart under the histogram, plus active-total rollups in the summary line.
- `tests/test_contracts_exp.py` — synthetic-data aggregation test for the
  expiration histogram (bucketing, renewal split, money columns, rollups,
  tip guard).
- SC ⇄ USD toggle on every Sia-coin card (agent, page, hub fleet cards),
  with a discoverable chip and persisted last-known rate.
- Selectable time windows (5 min / 1 h / 6 h / 24 h / 48 h / all time) on
  both the latency-distribution and top-peers panels.
- v2 contract counts by state (active / renewed / successful / failed /
  pending / rejected) with their own card row on the state panel.
- Dismissable recent-events and alerts panels (per-row and clear-all),
  proxied through the agent so the browser never holds hostd credentials.

### Fixed
- Stacked-bar chart clipping: per-hour stacks are scaled by the max stack,
  not by per-component maxima.
