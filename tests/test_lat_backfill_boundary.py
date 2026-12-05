#!/usr/bin/env python3
"""Boundary test for backfill_lat.py: verifies exact checkpoint stop, gz
scanning, out-of-window filtering, chunk-straddling lines, and idempotency."""
import gzip
import os
import shutil
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

W = "/tmp/lat-bf-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
LOG = os.path.join(W, "hostd.log")
LOGOLD = os.path.join(W, "hostd.logold")
DB = os.path.join(W, "stats.db")

now = datetime.now(timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def succ(ts, rpc, el, pad="", peer="1.2.3.4:1"):
    pa = '"peerAddress":"%s",' % peer if peer else ""
    return ('{"level":"info","ts":"%s","logger":"rhp4.siamux","caller":"c",'
            '"msg":"RPC success",%s"rpc":"%s",'
            '"elapsed":%s%s}' % (ts, pa, rpc, el, pad))


# old file: mix of in-window (now-30m) and out-of-window (now-90m) lines,
# plus a missing-elapsed line (parity: counts as 0.0 -> bucket 0) and a
# scientific-notation elapsed (9.4e-05 -> bucket 0)
old_lines = []
for i in range(3):
    old_lines.append(succ(iso(now - timedelta(minutes=30)), "ReadSector", 0.01))   # b0 @m30
for i in range(2):
    old_lines.append(succ(iso(now - timedelta(minutes=90)), "ReadSector", 0.01))  # out of window
old_lines.append(succ(iso(now - timedelta(minutes=30)), "WriteSector", 0.0))       # b0 @m30
old_lines.append(succ(iso(now - timedelta(minutes=30)), "AppendSectors", 9.4e-05)) # b0 @m30
# pad some lines long enough to straddle a 256-byte chunk boundary
old_lines = [ln + (' "pad":"' + "x" * 200 + '"') if i % 2 else ln
             for i, ln in enumerate(old_lines)]
with open(LOGOLD, "w") as f:
    f.write("".join(ln + "\n" for ln in old_lines))
os.utime(LOGOLD, (time.time(), time.time()))  # fresh mtime so it is scanned

# v2.13 lumberjack-style rotated backup: hostd-<timestamp>.log.gz (gzip),
# named with the NEW scheme that must match the candidate globs. 2 in-window
# successes + 1 out-of-window line inside the gz.
ROTGZ = os.path.join(W, "hostd-2026-12-05T17-11-27.144.log.gz")
gz_lines = [
    succ(iso(now - timedelta(minutes=40)), "ReadSector", 0.01),   # in window, b0 @m40
    succ(iso(now - timedelta(minutes=40)), "WriteSector", 0.6),   # in window, b4 @m40
    succ(iso(now - timedelta(minutes=80)), "ReadSector", 0.01),    # out of window
    succ(iso(now - timedelta(minutes=40)), "ReplAccounts", 0.03, peer=None),  # '?' parity, b0 @m40
]
with gzip.open(ROTGZ, "wb") as f:
    f.write(("".join(ln + "\n" for ln in gz_lines)).encode())

# live ckpt file: 10 lines; ckpt sits exactly at end of line 6
m10 = iso(now - timedelta(minutes=10))
live_lines = [succ(m10, "ReadSector", 0.2) for _ in range(10)]   # bucket 2 @m10
live_lines = [ln + (' "pad":"' + "x" * 200 + '"') if i % 2 else ln
             for i, ln in enumerate(live_lines)]
with open(LOG, "w") as f:
    f.write("".join(ln + "\n" for ln in live_lines))
ck_off = sum(len(ln) + 1 for ln in live_lines[:6])

db = sqlite3.connect(DB)
db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT)")
db.execute("INSERT INTO meta VALUES('ckpt_inode', ?)", (str(os.stat(LOG).st_ino),))
db.execute("INSERT INTO meta VALUES('ckpt_offset', ?)", (str(ck_off),))
db.commit()
db.close()

env = dict(os.environ, SIASTATS_LOG=LOG, SIASTATS_DB=DB,
           LAT_BACKFILL_MINUTES="60", LAT_BACKFILL_CHUNK="256")
r = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backfill_lat.py")],
                   env=env, capture_output=True, text=True)
print(r.stdout[-1500:])
if r.returncode != 0:
    print(r.stderr[-800:])
    sys.exit("backfill exited nonzero")

m30 = (now - timedelta(minutes=30)).strftime("%Y-%m-%dT%H:%M")
m10 = (now - timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M")
expected = {
    (m30, "ReadSector", 0): 3,   # 3 in-window from old file
    (m30, "WriteSector", 0): 1,  # elapsed 0.0
    (m30, "AppendSectors", 0): 1,  # 9.4e-05
    (m10, "ReadSector", 2): 6,   # only first 6 of 10 live lines (ckpt stop)
    ((now - timedelta(minutes=40)).strftime("%Y-%m-%dT%H:%M"), "ReadSector", 0): 1,   # from gz
    ((now - timedelta(minutes=40)).strftime("%Y-%m-%dT%H:%M"), "WriteSector", 4): 1,  # from gz
    ((now - timedelta(minutes=40)).strftime("%Y-%m-%dT%H:%M"), "ReplAccounts", 0): 1,  # '?' line, from gz
}
m40 = (now - timedelta(minutes=40)).strftime("%Y-%m-%dT%H:%M")
exp_peers = {
    (m30, "1.2.3.4"): [3, 2, 0],   # 3 reads + WriteSector + AppendSectors (both writes)
    (m10, "1.2.3.4"): [6, 0, 0],
    (m40, "1.2.3.4"): [1, 1, 0],
    (m40, "?"): [0, 0, 1],   # peerless line counted as '?' (agent slow-path parity)
}
db = sqlite3.connect(DB)
got = {(r[0], r[1], r[2]): r[3] for r in db.execute(
    "SELECT minute, rpc, bucket, count FROM lat_min")}
print("expected:", expected)
print("got:     ", got)
assert got == expected, "MISMATCH"
# peer_min: same window filter + ckpt stop, '?' parity for peerless lines
pgot = {(r[0], r[1]): [r[2], r[3], r[4]] for r in db.execute(
    "SELECT minute, peer, reads, writes, other FROM peer_min")}
assert pgot == exp_peers, "PEER MISMATCH: %s" % pgot
ltot = sum(got.values())
ptot = sum(r + w + o for r, w, o in pgot.values())
assert ltot == ptot, "lat/peer parity: %s vs %s" % (ltot, ptot)
print("peer_min OK:", pgot, "| lat/peer parity:", ptot)
# no out-of-window rows
assert all(k[0] >= (now - timedelta(minutes=60)).strftime("%Y-%m-%dT%H:%M") for k in got)
print("checkpoint stop + window filter + chunk-straddle OK")

# idempotent re-run: totals must not change
r2 = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backfill_lat.py")],
                    env=env, capture_output=True, text=True)
got2 = {(r[0], r[1], r[2]): r[3] for r in db.execute(
    "SELECT minute, rpc, bucket, count FROM lat_min")}
assert got2 == expected, "RERUN CHANGED TOTALS: %s" % got2
print("BACKFILL LAT BOUNDARY TEST PASSED (incl. idempotent re-run)")
db.close()
shutil.rmtree(W, ignore_errors=True)
