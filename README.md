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

## What you get

- **RPC traffic** — 48-hour chart of sector reads/writes per hour, per-RPC-type
  totals, latency histograms (p50-style buckets), max latency outliers
- **Top peers** — sortable table of renter IPs (octet-correct IP sort),
  reads/writes/other per peer, first/last seen
- **Per data-store traffic** — per-volume hourly read/write sector charts from
  hostd's own counters, with counter-reset handling across hostd restarts
- **hostd state** — wallet balance, immature coins, earned vs potential revenue
  (RPC / storage / ingress / egress), active ephemeral accounts, block height,
  index sync, syncer peers, volume fill levels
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

A ledger test (`tools/rot-test.sh`) exercises both roll styles plus a
kill/restart and asserts exact line counts at each step.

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
| `SIASTATS_HUB_PORT` | no | `8790` | Hub port (hub.py) |

## Retention

Raw log lines are never stored — everything is folded into per-hour buckets
and all-time totals at parse time. A multi-GB log becomes a few MB of SQLite:

- Hourly aggregates: kept 1 year, then trimmed
- All-time totals, per-peer totals, latency histograms: never trimmed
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
- `SYSTEM.md` — full system documentation: architecture, data model, internals, ops runbook
- `assets/` — favicon source + design notes
- `deploy/` — example systemd units
- `tools/rot-test.sh` — log-rotation ledger test (run against a synthetic log, never your real one)
- `tools/rebuild-notable.py` — rebuild the recent-events ring from log history

## License

MIT — see [LICENSE](LICENSE)
