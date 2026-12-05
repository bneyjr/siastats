#!/usr/bin/env python3
"""Windowed-latency tests: build_lat_windows mapping, trim cutoff, and the
full Tailer path (classify -> buffer -> flush -> lat_min rows) including
additive flushes and restart-resume with no double counting."""
import os
import shutil
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
W = "/tmp/lat-win-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
LOG = os.path.join(W, "hostd.log")
DB = os.path.join(W, "stats.db")
os.environ["SIASTATS_LOG"] = LOG
os.environ["SIASTATS_DB"] = DB

import siastats

now = datetime.now(timezone.utc)


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def succ(ts, rpc, el):
    return ('{"level":"info","ts":"%s","logger":"rhp4.siamux","caller":"c",'
            '"msg":"RPC success","peerAddress":"1.2.3.4:1","rpc":"%s",'
            '"elapsed":%s}' % (ts, rpc, el))


# ---------------- section A: window query + trim on synthetic rows ----------------
db = sqlite3.connect(DB)
db.executescript(siastats.SCHEMA)
db.commit()

# rows at now-2m (in 5m), now-30m (in 1h), now-3h (in 6h), now-20h (in 24h),
# now-47h (in 48h), now-50h (OUTSIDE 48h — kept in table, excluded from windows)
off = [(2, "m2", 3, 100), (30, "m30", 1, 7), (3 * 60, "h3", 0, 11),
       (20 * 60, "h20", 4, 5), (47 * 60, "h47", 2, 1), (50 * 60, "h50", 8, 2)]
for mins, rpc, bucket, cnt in off:
    minute = (now - timedelta(minutes=mins)).strftime("%Y-%m-%dT%H:%M")
    db.execute("INSERT INTO lat_min(minute,rpc,bucket,count) VALUES(?,?,?,?)",
               (minute, rpc, bucket, cnt))
db.commit()

wins = siastats.build_lat_windows(db)
exp = {
    "5m":  {"m2": {3: 100}},
    "1h":  {"m2": {3: 100}, "m30": {1: 7}},
    "6h":  {"m2": {3: 100}, "m30": {1: 7}, "h3": {0: 11}},
    "24h": {"m2": {3: 100}, "m30": {1: 7}, "h3": {0: 11}, "h20": {4: 5}},
    "48h": {"m2": {3: 100}, "m30": {1: 7}, "h3": {0: 11}, "h20": {4: 5},
            "h47": {2: 1}},
}
for wname, expw in exp.items():
    got = {rpc: {b: c for b, c in enumerate(arr) if c}
           for rpc, arr in wins[wname].items()}
    assert got == expw, "window %s: expected %s got %s" % (wname, expw, got)
    print("window %s OK: %s" % (wname, got))

# sign convention: cutoffs must be in the past, lexicographically comparable
c_now = now.strftime("%Y-%m-%dT%H:%M")
c5 = siastats.utc_minute_str(5)
assert c5 < c_now, "utc_minute_str sign inversion! %s !< %s" % (c5, c_now)
print("sign convention OK: cutoff(5m ago)=%s < now=%s" % (c5, c_now))

# trim: 49h cutoff must remove the 50h row and keep the 47h row
db.execute("DELETE FROM lat_min WHERE minute < ?", (siastats.utc_minute_str(49 * 60),))
db.commit()
rows = {r[0]: r[1] for r in db.execute("SELECT rpc, count FROM lat_min")}
assert rows == {"h47": 1, "h20": 5, "h3": 11, "m30": 7, "m2": 100}, rows
print("trim OK: 50h row removed, 47h kept ->", sorted(rows))
db.close()

# ---------------- section B: Tailer end-to-end (real code path) ----------------
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)

# write lines in two batches; batch 1 now, batch 2 a minute later (same minute
# key is fine — additive), with elapsed values hitting distinct buckets
b1 = [
    succ(iso(now - timedelta(minutes=2)), "ReadSector", 0.01),      # bucket 0
    succ(iso(now - timedelta(minutes=2)), "ReadSector", 0.2),      # bucket 2
    succ(iso(now - timedelta(minutes=2)), "ReadSector", 3.0),       # bucket 6
    succ(iso(now - timedelta(minutes=2)), "WriteSector", 12.0),     # bucket 8
    succ(iso(now - timedelta(minutes=1)), "ReadSector", 0.6),       # bucket 4
    succ(iso(now - timedelta(minutes=1)), "AppendSectors", 9.41e-05) # bucket 0
]
with open(LOG, "w") as f:
    f.write("".join(ln + "\n" for ln in b1))

t = siastats.Tailer()
t.db = sqlite3.connect(DB, timeout=30)
t.db.executescript(siastats.SCHEMA)
t.db.commit()
assert t.open_with_resume()
t.read_new()
t.flush()

m2 = (now - timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M")
m1 = (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M")
got = {(r[0], r[1], r[2]): r[3] for r in t.db.execute(
    "SELECT minute, rpc, bucket, count FROM lat_min")}
exp_rows = {
    (m2, "ReadSector", 0): 1, (m2, "ReadSector", 2): 1,
    (m2, "ReadSector", 6): 1, (m2, "WriteSector", 8): 1,
    (m1, "ReadSector", 4): 1, (m1, "AppendSectors", 0): 1,
}
assert got == exp_rows, "lat_min rows: expected %s got %s" % (exp_rows, got)
print("tailer batch 1 OK:", len(got), "lat_min rows, exact buckets")

# batch 2: same-minute additive + a new minute
b2 = [
    succ(iso(now - timedelta(minutes=2)), "ReadSector", 0.01),      # additive to (m2,Read,0)
    succ(iso(now - timedelta(minutes=1)), "WriteSector", 0.07),     # bucket 1 at m1
]
with open(LOG, "a") as f:
    f.write("".join(ln + "\n" for ln in b2))
t.read_new()
t.flush()
got = {(r[0], r[1], r[2]): r[3] for r in t.db.execute(
    "SELECT minute, rpc, bucket, count FROM lat_min")}
exp_rows[(m2, "ReadSector", 0)] = 2          # 1 + 1 additive
exp_rows[(m1, "WriteSector", 1)] = 1
assert got == exp_rows, "additive flush: expected %s got %s" % (exp_rows, got)
print("tailer batch 2 OK: additive upsert exact")

# all-time lat table must match the sum over minutes
latsum = {}
for rpc, c in t.db.execute("SELECT rpc, count FROM lat"):
    latsum[rpc] = latsum.get(rpc, 0) + c
totmin = t.db.execute(
    "SELECT rpc, SUM(count) FROM lat_min GROUP BY rpc").fetchall()
for rpc, c in totmin:
    assert latsum[rpc] == c, "all-time lat %s=%s != lat_min sum %s" % (rpc, latsum[rpc], c)
print("all-time lat == sum(lat_min) OK:", totmin)

# windows must include the new rows
wins = siastats.build_lat_windows(t.db)
w5 = {rpc: sum(arr) for rpc, arr in wins["5m"].items()}
assert w5.get("ReadSector") == 5 and w5.get("WriteSector") == 2 and w5.get("AppendSectors") == 1, w5
print("windows after batch 2 OK:", w5)

# restart emulation: new Tailer on same DB resumes at ckpt — no double counts
ck_off = t.db.execute("SELECT value FROM meta WHERE key='ckpt_offset'").fetchone()[0]
ck_ino = t.db.execute("SELECT value FROM meta WHERE key='ckpt_inode'").fetchone()[0]
t.db.close()
t2 = siastats.Tailer()
t2.db = sqlite3.connect(DB, timeout=30)
assert t2.open_with_resume()
assert t2.pos == int(ck_off), "resume pos %s != ckpt %s" % (t2.pos, ck_off)
t2.read_new()
t2.flush()
got2 = {(r[0], r[1], r[2]): r[3] for r in t2.db.execute(
    "SELECT minute, rpc, bucket, count FROM lat_min")}
assert got2 == exp_rows, "restart double-count: expected %s got %s" % (exp_rows, got2)
print("restart-resume OK: no double counting (resumed at offset %s)" % ck_off)

# trim via the real flush-path periodic block (force flush_no to multiple of 40)
t2._flush_no = 39
t2._last_trim = 0.0
old_min = (now - timedelta(minutes=50 * 60)).strftime("%Y-%m-%dT%H:%M")
t2.db.execute("INSERT INTO lat_min(minute,rpc,bucket,count) VALUES(?,?,?,?)",
              (old_min, "OldSector", 0, 5))
t2.db.commit()
t2.flush()
n = t2.db.execute("SELECT COUNT(*) FROM lat_min WHERE rpc='OldSector'").fetchone()[0]
assert n == 0, "trim path did not remove 50h-old row"
n2 = t2.db.execute("SELECT COUNT(*) FROM lat_min WHERE minute >= ?",
                   ((now - timedelta(minutes=47 * 60)).strftime("%Y-%m-%dT%H:%M"),)).fetchone()[0]
assert n2 > 0, "trim path removed fresh rows!"
print("trim path OK: 50h-old row removed via periodic flush block, fresh rows kept")
t2.db.close()

print("\nALL LATENCY WINDOW TESTS PASSED")
shutil.rmtree(W, ignore_errors=True)
