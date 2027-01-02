#!/usr/bin/env python3
"""Backfill life_events (key-signed contract lifecycle RPC lines:
FormContract / RenewContract / RefreshPartial) from every available hostd
log file — the live log, lumberjack rotations (hostd-<ts>.log[.gz]) and any
hostd.logold.gz.

Idempotent: INSERT OR IGNORE on the (ts, rpc, peer) primary key, so it is
safe to re-run and safe to run while the agent is live (the agent's own
capture also uses OR IGNORE).

Env:
  SIASTATS_LOG  path to the live hostd.log (required)
  SIASTATS_DB   path to stats.db (default: stats.db)
"""
import sys, os, re, gzip, glob, sqlite3

LOG = os.environ.get("SIASTATS_LOG", "")
DB = os.environ.get("SIASTATS_DB", "stats.db")
if not LOG or not os.path.exists(LOG):
    sys.exit("set SIASTATS_LOG to the live hostd.log path")

d = os.path.dirname(LOG)
stem = os.path.basename(LOG).split(".")[0]
files = sorted(set([LOG] + glob.glob(os.path.join(d, stem + "-*")) +
                   glob.glob(os.path.join(d, stem + "old*")) +
                   glob.glob(os.path.join(d, "hostd.log*"))))

rows, scanned = [], 0
for f in files:
    if not os.path.exists(f):
        continue
    op = gzip.open if f.endswith(".gz") else open
    n = 0
    with op(f, "rt", errors="replace") as fh:
        for line in fh:
            scanned += 1
            if ('"rpc":"FormContract"' in line or '"rpc":"RenewContract"' in line
                    or '"rpc":"RefreshPartial"' in line):
                ts = re.search(r'"ts":"([^"]+)"', line)
                pa = re.search(r'"peerAddress":"([^"]+)"', line)
                rp = re.search(r'"rpc":"([^"]+)"', line)
                if ts and rp:
                    peer = pa.group(1).rsplit(":", 1)[0] if pa else "?"
                    rows.append((ts.group(1), rp.group(1), peer))
                    n += 1
    print("  %-46s %d events" % (os.path.basename(f), n))

db = sqlite3.connect(DB, timeout=60)
cur = db.cursor()
cur.executemany("INSERT OR IGNORE INTO life_events(ts, rpc, peer) VALUES(?,?,?)", rows)
db.commit()
print("scanned %d lines, %d candidate events; life_events now holds %d rows" %
      (scanned, len(rows), cur.execute("SELECT count(*) FROM life_events").fetchone()[0]))
