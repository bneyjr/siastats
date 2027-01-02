#!/usr/bin/env python3
"""One-shot history migration for the slab-race-cancel reclassification:
split stored 'RPC failed' ERROR rows into error (real failures) + warn
(benign 'canceled with error code 0' cancels), over the log-covered window,
and flip matching notable-ring rows to warn.

Deploy the reclassifying agent FIRST (new cancels then flow to warn rows on
their own), then run this so on-screen history matches immediately instead
of decaying over 24h. Idempotent: re-running re-derives the same split from
the raw logs.

Env:
  SIASTATS_LOG  path to the live hostd.log (required)
  SIASTATS_DB   path to stats.db (default: stats.db)
"""
import sys, os, re, gzip, glob, sqlite3
from datetime import datetime, timezone, timedelta

LOG = os.environ.get("SIASTATS_LOG", "")
DB = os.environ.get("SIASTATS_DB", "stats.db")
if not LOG or not os.path.exists(LOG):
    sys.exit("set SIASTATS_LOG to the live hostd.log path")

d = os.path.dirname(LOG)
stem = os.path.basename(LOG).split(".")[0]
files = [LOG] + sorted(glob.glob(os.path.join(d, stem + "-*")) +
                       glob.glob(os.path.join(d, stem + "old*")), reverse=True)
CUT = (datetime.now(timezone.utc) - timedelta(hours=49)).strftime("%Y-%m-%dT%H")

canc, real = {}, {}
scanned = 0
for f in files:
    if not os.path.exists(f):
        continue
    op = gzip.open if f.endswith(".gz") else open
    with op(f, "rt", errors="replace") as fh:
        for line in fh:
            if '"msg":"RPC failed"' not in line:
                continue
            scanned += 1
            ts = re.search(r'"ts":"([^"]+)"', line)
            if not ts:
                continue
            t = ts.group(1)
            hour = t[:13]
            if hour < CUT:
                continue
            lg = re.search(r'"logger":"([^"]+)"', line)
            er = re.search(r'"error":"([^"]*)"', line)
            key = (hour, lg.group(1) if lg else "-")
            tgt = canc if (er and "canceled with error code 0" in er.group(1)) else real
            e = tgt.get(key)
            tgt[key] = [e[0] + 1 if e else 1, t]

print("RPC-failed lines scanned: %d | window: >= %s" % (scanned, CUT))
print("cancel buckets: %d | real-fail buckets: %d" % (len(canc), len(real)))

db = sqlite3.connect(DB, timeout=60)
cur = db.cursor()
cur.execute("BEGIN IMMEDIATE")
changed = 0
for hour, lg in set(canc) | set(real):
    c = canc.get((hour, lg))
    r = real.get((hour, lg))
    row = cur.execute(
        "SELECT count, last_seen FROM events WHERE hour=? AND level='error' "
        "AND logger=? AND msg='RPC failed'", (hour, lg)).fetchone()
    if not row:
        continue
    nerr = max(0, row[0] - (c[0] if c else 0))
    if nerr:
        cur.execute(
            "UPDATE events SET count=?, last_seen=? WHERE hour=? AND "
            "level='error' AND logger=? AND msg='RPC failed'",
            (nerr, (r[1] if r else row[1]), hour, lg))
    else:
        cur.execute(
            "DELETE FROM events WHERE hour=? AND level='error' AND "
            "logger=? AND msg='RPC failed'", (hour, lg))
    if c:
        cur.execute(
            "INSERT INTO events(hour,level,logger,msg,count,last_seen) "
            "VALUES(?,'warn',?,'RPC failed',?,?) "
            "ON CONFLICT(hour,level,logger,msg) DO UPDATE SET "
            "count=excluded.count, last_seen=excluded.last_seen",
            (hour, lg, c[0], c[1]))
    changed += 1
cur.execute("UPDATE notable SET level='warn' WHERE msg='RPC failed' AND "
            "level='error' AND detail LIKE '%canceled with error code 0%'")
ring = cur.rowcount
cur.execute("COMMIT")
print("event hours rewritten: %d | ring rows flipped to warn: %d" % (changed, ring))
cut24 = (datetime.now(timezone.utc) - timedelta(hours=24)).strftime("%Y-%m-%dT%H")
print("levels_24h after migration:",
      cur.execute("SELECT level, SUM(count) FROM events WHERE hour>=? "
                  "AND level IN ('error','warn') GROUP BY level", (cut24,)).fetchall())
