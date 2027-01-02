# siastats — System Documentation

Internals and operational reference for the whole system. For a quick
introduction see the [README](README.md); this file explains how the pieces
work, how data flows, and how to operate and verify a deployment.

## 1. Overview

```
                      ┌────────────────────────────────────────────┐
                      │              siastats agent                │
                      │                 (each node)               │
                      │                                            │
 hostd.log ──tail────▶│ Tailer thread      ▶ stats.db (SQLite/WAL) │
 (JSON lines)         │                    │                      │
                      │                    ▼                      │
 hostd API ──poll────▶│ ApiPoller thread ──┘                       │
 (:9980, basic auth)  │                    │                      │
                      │  HTTP server (:8787) ◀── page.html (UI)    │
                      └────────────────────┼───────────────────────┘
                                           │  /api/summary (JSON)
              ┌────────────────────────────▼───────────────┐
              │                siastats hub                 │
              │  (:8790, one per fleet, proxies agents)     │
              │  tabs: Fleet | node1 | node2 | ...          │
              └─────────────────────────────────────────────┘
                                           │
                                     browser (one port, no creds)
```

Three moving pieces, each a single stdlib-only Python file (plus one shared
HTML file):

| Component | File | Runs on | Purpose |
|---|---|---|---|
| Agent | `siastats.py` | every node | tail the log, aggregate, poll hostd API, serve dashboard |
| UI | `page.html` | — | the whole dashboard; loaded from disk by agent AND hub |
| Hub | `hub.py` | any one node | consolidated multi-node view, proxies agents |

Design rules:

- **No dependencies.** Python 3.8+ standard library only; no CDN, no build
  step, no JS libraries. The dashboard works on a LAN with no internet.
- **Raw log lines are never stored.** Every line is folded into aggregates
  at parse time; a multi-GB log becomes a few MB of SQLite.
- **The browser never talks to hostd.** The agent holds the API credential;
  mutating actions chain browser → agent → hostd.

## 2. The agent (`siastats.py`)

Three threads:

### 2.1 Tailer (log ingestion)

1. **Fast path** — ~97% of lines are `level=info, msg="RPC success"`. These
   are parsed with string `find()` extraction (no `json.loads`): timestamp
   from the fixed line prefix, then `rpc`, `peerAddress`, `elapsed` pulled by
   key. Runs at >100k lines/s.
2. **Slow path** — everything else goes through `json.loads` and is bucketed
   as a generic event (level/logger/msg). A hot-type line whose fast
   extraction fails is routed back through the hot aggregation, so the same
   metric never forks into two tables. Timestamp normalization happens here:
   `hostd ≤ v2.11` zap logs emit epoch-float `ts` and non-UTC boxes emit
   RFC3339 with a local offset — both are converted to RFC3339 UTC so hour
   and minute keys stay UTC-aligned. On v2.11 lines the RPC name falls back
   to the `rhp*` logger suffix (no `rpc` field exists) and the peer falls
   back to `peerAddr` (rhp2's short key).
3. **Log open** — on Windows the log is opened via `CreateFileW` with
   `FILE_SHARE_READ|WRITE|DELETE` (`open_log_read()`); Python's builtin
   `open()` omits share-delete, which blocks hostd v2.13's lumberjack
   rename and silently fails every log write. Off-Windows this is the
   builtin `open`.
4. **Buffers** — parsed lines increment in-memory dicts
   (`events`, per-hour RPC buckets, per-peer totals, latency histogram
   buckets — all-time **and** minute-grained — notable-event queue).
5. **Commit** — every 5 seconds (and mid-backlog, same interval) buffers are
   flushed with `INSERT ... ON CONFLICT DO UPDATE` in one SQLite
   transaction, together with the checkpoint. Counters are seeded from the
   DB on startup so totals never reset.

### 2.2 Log rotation (the invariant: no line lost or counted twice)

The tailer **holds the file descriptor** while following:

| Event | Detection | Action |
|---|---|---|
| New data | `fstat(fd).st_size > pos` | read in 4 MB chunks, split at last `\n`, keep partial in buffer |
| Roll: `mv` + new file | `stat(path).st_ino != fstat(fd).st_ino` | drain old fd to EOF first, then reopen path from byte 0 |
| Roll: copytruncate | `st_size < pos` | seek(0) on the same fd; pre-truncate content was already counted |
| Roll while agent down | checkpoint inode ≠ live inode on resume | glob `log.*` **and** `hostd-<timestamp>.log` (v2.13 lumberjack names; skip `.gz`), find the moved file **by inode**, finish it, then start live file |
| v2.13 lumberjack rotation (live) | same inode change as `mv`+new | same drain path; backup file is never touched |
| Agent restart | checkpoint `(inode, line-aligned offset)` | `pos - len(buf)` is committed, so resume never lands mid-line |

A backup that lumberjack has already **compressed** is a different inode —
unrecoverable by the hunt. That gap is covered by re-running
`backfill_lat.py`, whose REPLACE upserts make a re-import idempotent.

### 2.3 ApiPoller (hostd state)

Every 30 s, calls (basic auth, credential from `SIASTATS_API_PASS`):

| Endpoint | Feeds |
|---|---|
| `/wallet` | balance cards, hourly wallet history |
| `/metrics` | earned/potential revenue, active accounts |
| `/state` | version, node start time, announcement height |
| `/consensus/tipstate`, `/index/tip` | height, index-sync chip |
| `/syncer/peers` | peer count |
| `/alerts` | announcements block (dismissable) |
| `/settings` | accepting-contracts flag |
| `/volumes` | per-volume fill/health table + **per-volume traffic** |
| `/v2/contracts` (POST) | contract counts by status + **contract expiration histogram** |

**Contract expiration histogram**: once per `SIASTATS_CONTRACTS_INTERVAL`
(default 300 s), the poller fetches the full contract list
(`{"limit": 100000}` — the API caps nothing at fleet scale; a busy node is
~100 contracts ≈ 100 KB) and folds **active** contracts into per-day buckets
by estimated expiration date: `now + (expirationHeight − tipHeight) × 600 s`.
The mapping is re-anchored at the live tip on every refresh, so it
self-corrects. Each bucket carries stored TB (`filesize`), contract count,
and the renewal split: `renewedFrom` set ⇒ the contract is the successor of a
previous one (the renter has renewed before — "renewal chain"); zero ⇒
first-term. Whether a contract *will* be renewed is not knowable host-side
until it happens, so the split reads as renewal history, not prediction. The
money side of each bucket: **collateral at risk** = `usage.collateral` —
this IS the consensus `RiskedCollateral()` (`totalCollateral −
missedHostValue`; verified equal against live contract data, 12-24), i.e.
what the host burns if it misses proofs on that contract — and **revenue
earned** = `usage.rpc + storage + ingress + egress` accrued so far. The
payload rides in the `api_state` snapshot (`api.contracts_exp`), so the hub
proxies it unchanged; the last payload is carried forward between refreshes
so the snapshot never loses the histogram.

**SC/USD exchange rate**: the poller fetches the SC/USD rate over HTTPS from
public exchange APIs — CoinGecko, then CoinPaprika, then MEXC as fallbacks
(8 s timeout each; all three land within ~0.3% of each other). The fetch is
throttled to once per `SIASTATS_RATE_INTERVAL` (default 900 s) and the last
result is persisted to the `meta` table (`sc_usd_rate`: rate/ts/source JSON),
so a restart restores USD display instantly and a transient API outage just
leaves the rate stale. The snapshot (`api.sc_usd` / `api.sc_usd_ts` /
`api.sc_usd_src`) flows to the page like any other poller field; the UI hides
the toggle chips entirely when no rate has ever been fetched.

**Per-volume traffic**: hostd exposes *cumulative* `successfulReads/Writes`
counters. The poller stores the *delta* between samples into per-hour rows.
**Counter reset**: a hostd restart zeroes the counters; if `cur < prev`, the
current value is stored as "all traffic since restart" instead of being
dropped by `max(0, cur-prev)`, and the reset is logged.

### 2.4 HTTP routes (agent)

| Route | Method | Purpose |
|---|---|---|
| `/` | GET | dashboard (`page.html`, `Cache-Control: no-store`) |
| `/api/summary` | GET | everything the UI needs, built from SQL group-bys — including `lat_win`: per-RPC latency histograms for each window (5m/1h/6h/24h/48h), summed from `lat_min`, and `peer_win`: top peers per window from `peer_min`. Windows ride in the payload rather than a query param so the hub's 5s-cached proxy serves them unchanged. The embedded `api` snapshot also carries `renters`: the per-renter rollup (stored TB, contract count, revenue share) with correlation-derived write/read IPs |
| `/api/alerts/dismiss` | POST | `["<hex id>", ...]` → forwarded to hostd; wakes the poller for an instant refresh |
| `/api/notable/dismiss` | POST | `{"ids":[..]}` or `{"all":true}` → deletes display-ring rows only |
| `/healthz` | GET | liveness |

## 3. Data model (`stats.db`)

| Table | Grain | Purpose |
|---|---|---|
| `meta` | key | checkpoint (path/inode/offset), totals, hostd version, last API snapshot (`api_state` JSON) |
| `events` | hour × level × logger × msg | non-RPC event counts |
| `rpc` | hour × rpc × peer | hourly RPC traffic per renter |
| `rpc_tot` | rpc type | all-time counts, latency sum/max |
| `peers` | peer IP | all-time reads/writes/other, first/last seen |
| `lat` | rpc × bucket | all-time latency histogram (<50ms … 10s+) |
| `lat_min` | minute × rpc × bucket | windowed latency histograms (5m/1h/6h/24h/48h); trimmed after ~49 h |
| `peer_min` | minute × peer | windowed top-peers (reads/writes/other per window); trimmed after ~49 h |
| `notable` | row (ring, last 600) | recent errors/warnings/events feed — **display only** |
| `vol_hour` | hour × volume | per-volume sector read/write deltas + last fill snapshot |
| `state_hour` | hour | wallet / earned-revenue history (last sample of each hour) |
| `renter_ts` | minute × renter | cumulative per-renter snapshot (active contract count, stored bytes, ingress/egress revenue) taken on every contract-list poll; consecutive snapshots give the per-renter upload/download delta
| `life_events` | ts × rpc × peer | raw key-signed contract lifecycle RPC lines (`FormContract`, `RenewContract`, `RefreshPartial`) with the gateway's peerAddress — the input to the signed-negotiation gateway anchor (`attach_neg_ips`); never trimmed (rare)s that back the write/read IP attribution; trimmed after 8 days |

**Retention** — hourly aggregates (`events`, `rpc`) trimmed after 1 year;
`lat_min` and `peer_min` after ~49 hours (they only back the 48h windows);
all-time tables (`rpc_tot`, `peers`, `lat`) never trimmed; `notable` is a
600-row ring. `state_hour`/`vol_hour` grow slowly (~rows = 24 × node-days).

**Invariants** — `notable` is derivable from the log: if it is ever wiped
(`tools/rebuild-notable.py` re-scans and rebuilds it). Aggregate tables are
*never* touched by dismiss actions, so stats stay truthful while the feed
shows a clean slate.

## 4. The UI (`page.html`)

One self-contained page, no external assets (favicon is an inline data-URI
SVG). All rendering happens client-side from `/api/summary`:

- Auto-refresh every 5 s; if the fetch fails the status chip flips to
  **offline** so stale data is obvious.
- All fetches go through `window.BASE` — unset on the standalone agent,
  `/n/<id>` when served by the hub. The same file powers both.
- The latency panel and the top-peers panel each have a window selector
  (5 min / 1 hour / 6 hours / 24 hours / 48 hours / all time). The choices
  live in `window.__latw` / `window.__peerw` and survive auto-refresh
  ticks; clicking re-renders instantly from the last fetched snapshot
  (`window.__last`) instead of waiting for the next tick. The peers
  "last seen" column is blank in window mode (the window defines recency);
  sorting works in every window.
- Dismiss controls (alerts + recent events) are prominent by design
  (red, bordered) and re-bind after every refresh cycle.
- Contract expiration histogram: stacked TB/day bars (renewal chain green /
  first-term blue) scaled by the max per-day **stack**, not per segment;
  tooltips carry the full per-day split; the chip summarizes expiring-in-30d
  TB + contract count. Renders from `api.contracts_exp` when present, else
  a "collecting" placeholder.
- Sortable tables: click header to toggle ▾/▴; IP columns compare as
  numeric octet tuples, not strings. Sort state survives refresh.

## 5. The hub (`hub.py`)

- Node list from `hub-nodes.json` (`id`, `label`, agent `url`).
- A refresher thread polls each agent's `/api/summary` every 5 s into a
  cache; the browser is served from cache (a down node shows a **DOWN**
  card, never a spinner).
- Serves the same `page.html` plus an injected tab bar
  (`Fleet overview | node | node ...`), a default `window.BASE` injected
  in `<head>` before the first auto-refresh tick, and a Fleet tab built
  from the per-node caches.
- Proxies the dismiss POSTs per node, so alerts/events are dismissed on
  the node they belong to.
- **One port** — the browser never learns agent URLs or credentials, and
  only the hub's port needs to be forwarded through a firewall.

## 6. Deployment layout (reference)

```
/opt/siastats/
  siastats.py      page.html      hub.py      hub-nodes.json
  stats.db (+wal)  # agent state

systemd: siastats.service, siastats-hub.service
  (Restart=always; env vars per the README table)
```

Restart behavior: the agent resumes from its checkpoint (never rescans),
counters continue from the DB, the hub re-caches within one interval.

## 7. Operations runbook

| Situation | What happens / what to do |
|---|---|
| Roll the log (any style) | Nothing to do. Ledger-test it on a synthetic log with `tools/rot-test.sh`. |
| hostd restarts | Volume counters reset — handled (see 2.3). hostd re-raises recurring alerts (e.g. version check) after dismissal — that's the daemon. |
| Agent crash/reboot | systemd restarts it; resume from checkpoint; totals preserved. |
| Import history into the latency + peer windows | `backfill_lat.py` (agent stopped; env: `SIASTATS_LOG`, `SIASTATS_DB`, optional `LAT_BACKFILL_MINUTES`). Fills both `lat_min` and `peer_min` — idempotent REPLACE upserts; stops exactly at the agent's checkpoint; scans v2.13 compressed backups via gzip stream; skips files whose mtime predates the window; prints a lat/peer parity check. |
| Import history into the transport-mix chart | `backfill_xport.py` — same pattern, from uncompressed rotated logs. |
| Verify ingestion accuracy | `head -c $CKPT_OFFSET hostd.log \| wc -l` must equal the reported `lines_total` at that offset. |
| Verify a UI deploy | DOM assertions in a real browser (chart `<rect>` counts, tab presence, computed styles) — not screenshots, which viewport-crop long pages. |
| Run the test suite | `python3 tests/test_lat_windows.py` (window mapping, trim cutoff, tailer end-to-end, restart-resume), `tests/test_lat_backfill_boundary.py` + `tests/test_backfill_boundary.py` (checkpoint-exact stops, chunk-straddle, idempotent re-runs), `tests/test_xport_ledger.py` (transport accounting), `tests/test_contracts_exp.py` (contract-expiration aggregation: bucketing, renewal split, rollups, tip guard — no network). All stdlib-only, no fixtures to build. |
| Rebuild the events feed | `tools/rebuild-notable.py` (display ring only; aggregates unaffected). |

## 8. Security posture

- Dashboard is read-only except dismiss actions, but shows wallet balance —
  keep it behind a firewall/reverse proxy if exposed beyond the LAN.
- The agent holds the hostd API password in its environment; the password
  itself is never sent to the browser, and dismiss calls are proxied.
- `hostd.yml` (contains the API password and recovery phrase) must never
  be committed.
