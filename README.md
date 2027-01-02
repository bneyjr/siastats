# siastats — Sia hostd node monitor

A self-contained monitoring dashboard for [Sia](https://sia.tech) **hostd**
storage nodes. It tails hostd's JSON-lines log, folds 10M+ lines of RPC
traffic into a few MB of SQLite, and serves a live web dashboard — plus it
enriches the log view with state from the hostd API that the log can't show
(wallet, earned revenue, per-volume read/write traffic, sync status, alerts).

Single file of Python per node. Standard library only — no pip installs, no
external JS/chart CDN, no database server.

```
root@yourhost:~# python3 siastats.py   # one thread tails the log, one serves HTTP
```

## Screenshots

From the live dashboard — the traffic, expiration, volume and latency shots
come from a production node; the fleet and summary-card shots use demo data
(three nodes, placeholder wallets):

**Multi-node hub, Fleet overview** — one port, per-node cards: live status,
sync, wallet, earned revenue, ingest rate, errors, capacity fill:

![Fleet overview](assets/screenshots/fleet-overview.png)

**Node state cards** — wallet / immature / earned & potential revenue / account
credits (each with the SC ⇄ USD chip), sync state, contract counts by status:

![Node summary cards](assets/screenshots/node-summary.png)

**RPC traffic, last 48 hours** — sector reads (blue) / writes (purple) / other
(grey) per hour, with the RHP4 transport mix (QUIC vs siamux) per day:

![RPC traffic, last 48 hours](assets/screenshots/rpc-traffic.png)

**Contract expiration histogram** — stored TB by expiration day, stacked by
renewal chain (green) vs first-term (blue), with collateral-at-risk and
revenue-earned per day:

![Contract expiration histogram](assets/screenshots/contracts-expiration.png)

**Per data-store traffic** — hourly read/write sectors per volume, straight
from hostd's own counters:

![Per-volume read/write traffic](assets/screenshots/volumes-traffic.png)

**Latency distribution** — per-RPC latency histograms with selectable windows
(5 min → all time):

![Latency distribution](assets/screenshots/latency.png)

## What you get

- **RPC traffic** — 48-hour chart of sector reads/writes per hour, per-RPC-type
  totals, max latency outliers
- **Latency distribution** — per-RPC latency histograms with selectable
  windows: **last 5 min / 1 hour / 6 hours / 24 hours / 48 hours / all time**
  (the 48h window backfills from rotated log history, compressed backups
  included)
- **RHP4 transport mix** — daily RPC successes per transport (QUIC/WebTransport
  vs siamux) on a log-scale line chart
- **Top peers** — sortable table of renter IPs (octet-correct IP sort),
  reads/writes/other per peer, first/last seen — with the same selectable
  time windows as the latency panel (5 min / 1 hour / 6 hours / 24 hours /
  48 hours / all time)
- **Per data-store traffic** — per-volume hourly read/write sector charts from
  hostd's own counters, with counter-reset handling across hostd restarts
- **hostd state** — wallet balance, immature coins, earned vs potential revenue
  (RPC / storage / ingress / egress), active ephemeral accounts, block height,
  index sync, syncer peers, volume fill levels
- **Contract expiration histogram** — stored TB expiring per day, stacked by
  renewal status: active contracts whose `renewedFrom` link is set (the renter
  has renewed before — a "renewal chain", green) vs first-term contracts
  (blue). Per-day tooltips carry stored TB, contract count and the renewal
  split; a chip rolls up expiring-in-30-days TB and contract count. Expiration
  heights are mapped to dates via the 10-min block time anchored at the live
  tip, so the buckets self-correct every refresh
- **Collateral & revenue at each expiration point** — a second chart under the
  expiration histogram shows, per expiration day: **collateral at risk**
  (amber — `usage.collateral`, the at-risk amount the host burns if it misses
  storage proofs; equals consensus `RiskedCollateral()`) stacked with
  **revenue earned** (purple — RPC + storage + ingress + egress usage accrued
  on those contracts so far). Tooltips carry both per day; the chip and
  summary line roll up expiring-in-30-day and active-total collateral and
  revenue alongside the TB figures
- **Renter concentration & gateway attribution** — active contracts rolled
  up per renter address (`renterPublicKey`): stored TB (blue bar), contract
  count (purple bar), share of stored data, upload volume over the last
  48 h, and ingress/egress revenue per renter. Each renter also gets an
  attributed **write gw** and **read gw** (derived by correlating the
  renter's net upload/download deltas against per-IP write/read RPC
  counts), a **signed gw** where key-signed contract renewals were observed
  (direct evidence, not correlation), and the renter's wallet address in
  the tooltip. Gateways serving multiple renters are tagged `shared gw`.: hostd logs carry no renter identity, so the
  agent time-joins the renter's per-5-minute upload/download deltas (from
  cumulative contract snapshots) against per-IP write/read RPC counts and
  keeps the correlation-scored match (pairs under corr 0.3 are withheld —
  attribution is never guessed). The Top-peers table shows the reverse map,
  annotating attributed IPs with the renter they carry traffic for
- **SC ⇄ USD toggle** — every Sia-coin card (wallet, immature, earned and
  potential revenue, account credits) and the hub fleet cards carry a small
  SC/USD chip: click it to switch that card between siacoin and US dollars.
  The SC/USD rate is fetched from public exchange APIs (CoinGecko, then
  CoinPaprika, then MEXC as fallbacks) at most once per rate interval and the
  last-known rate is persisted, so USD keeps working across agent restarts
  and brief API outages
- **Announcements & recent events** — hostd alerts and log errors/warnings with
  dismiss buttons (`clear all` included), so new events stand out on a clean slate
- **Multi-node hub** — one consolidated dashboard with a tab per node plus a
  Fleet overview, through a single port

## Log-rotation safety (the part that matters)

Stats survive **any** way you roll the log:

- `mv hostd.log hostd.log.1` + new file → the old fd is drained to EOF first,
  then the live path is re-read from byte 0. **No line is lost or counted twice.**
- `cp && truncate -s 0` (copytruncate) → detected via `size < offset`, seek to 0
- Monitor restarts resume from a line-aligned `(inode, offset)` checkpoint
  committed to SQLite every few seconds
- If a roll happens while the monitor is down, the moved file is found by inode
  and finished before the live file is started
- **hostd v2.13+ built-in rotation** (lumberjack: `log.file.maxSize` MB,
  `hostd-<timestamp>.log[.gz]` backups) is handled both live (fd drain) and
  at restart (the moved-file hunt knows the new backup names). Compressed
  backups can't be resumed by inode — import them with `backfill_lat.py`
  instead (see below).

A ledger test (`tests/`) exercises the roll styles, chunk-boundary lines,
checkpoint stops and kill/restart, asserting exact line counts at each step.

## Windows hosts & hostd ≤ v2.11

The agent is pure-stdlib Python and runs unchanged on Windows (scheduled
task instead of systemd), with two Windows-specific behaviors:

- **Log open with `FILE_SHARE_DELETE`.** On Windows the agent opens
  `hostd.log` via `CreateFileW` with share READ|WRITE|DELETE
  (`open_log_read()`), because Python's builtin `open()` omits
  share-delete — with a plain handle held, hostd v2.13's lumberjack cannot
  rename the log on rotation and **every log write silently fails** while
  the node otherwise looks healthy. Off-Windows this falls back to the
  builtin open.
- **`hostd ≤ v2.11` log formats.** Old zap logs emit epoch-float `ts`
  (`1798412749.44`) instead of RFC3339, and non-UTC boxes log RFC3339 with
  a local offset — both are normalized to UTC on ingest, or every short
  window (5 min/1 h) renders empty at the local date rollover. v2.11
  RHP2/RHP3 "RPC success" lines carry the RPC name in the logger
  (`rhp3.ExecuteProgram`, opaque `rpcID`) and may key the peer as
  `peerAddr`; both fall back correctly so RPC totals, latency buckets and
  peer attribution survive. (Read/write split degrades to "other" on
  v2.11 — indistinguishable inside `ExecuteProgram`.)

`windows/` ships the deployment scripts proven on a live Windows host:
`install-siastats.ps1` (idempotent installer: locates the log and API
without assuming a `hostd.yml`, registers a SYSTEM scheduled task),
`update-siastats.ps1` (one-shot agent update with a partial-download
guard), `truncate-hostdlog.ps1` (v2.11 has no rotation — in-place
truncation with a 32 MB tail backup + weekly guard task), and
`fix-apipass.ps1` (poller 401 diagnosis: password vs port).

## One-time history import

`backfill_lat.py` folds past logs into the windowed latency histograms and
windowed top-peers — including v2.13's compressed
`hostd-<timestamp>.log.gz` backups (streamed, never decompressed to disk).
Peerless lines (quic/WebTransport) are counted as `?`, matching the agent.
Safe to re-run any time: counts are written with
REPLACE upserts, scanning stops exactly at the agent's checkpoint, and files
whose mtime predates the window are skipped. Run it while the agent is
stopped; the agent resumes at the same checkpoint, so no line is counted
twice:

```bash
systemctl stop siastats
SIASTATS_LOG=/path/to/sia-data/hostd.log SIASTATS_DB=/path/to/stats.db \
  python3 backfill_lat.py          # LAT_BACKFILL_MINUTES=49*60 by default
systemctl start siastats
```

`backfill_xport.py` does the same one-time import for the transport-mix
chart from uncompressed rotated logs.

## Quick start

1. Point it at your hostd log (JSON lines) and hostd API password
   (from `hostd.yml` → `http.password`):

   ```bash
   export SIASTATS_LOG=/path/to/sia-data/hostd.log
   export SIASTATS_API_PASS=your-hostd-api-password
   python3 siastats.py
   ```

2. Open `http://your-host:8787/`

On the first start with an existing log it parses the whole history in the
background (a dashboard progress bar shows catch-up, ~10M lines in a few
minutes) and then follows the tail live, auto-refreshing every 5 seconds.

### Run as a service

```bash
sudo mkdir -p /opt/siastats
sudo cp siastats.py page.html hub.py hub-nodes.json /opt/siastats/
sudo cp deploy/siastats.service /etc/systemd/system/   # edit env vars inside
sudo systemctl daemon-reload && sudo systemctl enable --now siastats
```

## Multi-node hub

Run the same agent on each node, then start `hub.py` on any one of them:

```json
// hub-nodes.json
[
  { "id": "storjnode2", "label": "storjnode2 (Linux)", "url": "http://localhost:8787" },
  { "id": "win-node",   "label": "win-node (Windows)", "url": "http://10.0.0.5:8787" }
]
```

The hub proxies each node's summary server-side with a 5s cache, so your
browser only ever needs one port and never learns node URLs or credentials.
Each node gets a tab; the Fleet overview shows wallet, sync, ingest rate,
errors and capacity fill per node. Adding a node is one JSON entry and a
restart.

## Configuration

| Env var | Required | Default | Purpose |
|---|---|---|---|
| `SIASTATS_LOG` | yes | — | Path to hostd's JSON-lines log |
| `SIASTATS_API_PASS` | for API panels | — | hostd API password (hostd.yml `http.password`); without it the log-only panels still work |
| `SIASTATS_DB` | no | `stats.db` next to the script | SQLite stats DB |
| `SIASTATS_PORT` | no | `8787` | Dashboard port |
| `SIASTATS_API_URL` | no | `http://localhost:9980/api` | hostd API base URL |
| `SIASTATS_API_INTERVAL` | no | `30` | API poll interval (seconds) |
| `SIASTATS_CONTRACTS_INTERVAL` | no | `300` | Contract expiration histogram + renter rollup refresh interval (seconds; one full-list fetch feeds both) |
| `SIASTATS_RATE_INTERVAL` | no | `900` | SC/USD exchange-rate refresh interval (seconds) |
| `SIASTATS_HUB_PORT` | no | `8790` | Hub port (hub.py) |

## Retention

Raw log lines are never stored — everything is folded into per-hour buckets
and all-time totals at parse time. A multi-GB log becomes a few MB of SQLite:

- Hourly aggregates: kept 1 year, then trimmed
- Minute-grain latency and peer activity (`lat_min`, `peer_min` — back the
  5m/1h windows): kept ~49 hours
- All-time totals, per-peer totals, all-time latency histograms: never trimmed
- Recent-events ring: last 600 events, dismissable

## Security notes

- The dashboard is read-only but shows wallet balance — **do not expose it
  unprotected to the internet**. Bind it to your LAN, use your firewall, or
  put it behind a reverse proxy with auth.
- The agent holds your hostd API password; the browser never receives it.
  Dismiss actions are proxied: browser → agent → hostd.
- hostd's API password lives in `hostd.yml`. Don't commit that file anywhere.

## Files

- `siastats.py` — agent: log tailer + stats DB + hostd API poller + dashboard
- `page.html` — shared dashboard UI (used by agent and hub)
- `hub.py` — consolidated multi-node front end
- `hub-nodes.json` — hub node list
- `backfill_lat.py` — one-time history import for the windowed latency
  histograms **and** windowed top-peers (reads compressed v2.13 rotation
  backups; idempotent)
- `backfill_xport.py` — one-time history import for the transport-mix chart
- `windows/` — Windows deployment scripts (installer, one-shot updater,
  truncate-rotation guard, API-password fix); see "Windows hosts & hostd ≤ v2.11"
- `SYSTEM.md` — full system documentation: architecture, data model, internals, ops runbook
- `assets/` — favicon source + design notes
- `deploy/` — example systemd units
- `tools/rot-test.sh` — log-rotation ledger test (run against a synthetic log, never your real one)
- `tools/rebuild-notable.py` — rebuild the recent-events ring from log history
- `tests/` — ledger + boundary + window tests (latency windows, backfill
  checkpoint stops, transport accounting); stdlib-only, run directly

## License

MIT — see [LICENSE](LICENSE)

A [Raspberry Productions](https://raspberryproductions.studio) project.
