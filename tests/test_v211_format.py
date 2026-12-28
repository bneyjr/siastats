#!/usr/bin/env python3
"""hostd <= v2.11 log-format compatibility (Windows agent lane):
- zap logs emit epoch-float `ts` -> must normalize to RFC3339 UTC
- non-UTC RFC3339 `ts` (local offset, e.g. -05:00) -> must normalize to UTC
- RHP2/RHP3 "RPC success" lines carry the RPC name in the LOGGER (opaque
  rpcID) -> rpc attribution must fall back to the logger suffix
- rhp2 keys the peer as `peerAddr` -> peer attribution must fall back
All five shapes must land in the RIGHT aggregation tables, not the generic
events bucket, with UTC-normalized minute/hour keys."""
import os
import shutil
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
W = "/tmp/v211-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
LOG = os.path.join(W, "hostd.log")
DB = os.path.join(W, "stats.db")
os.environ["SIASTATS_LOG"] = LOG
os.environ["SIASTATS_DB"] = DB

import siastats

now = datetime.now(timezone.utc)

# epoch float ~2 minutes ago (v2.11 zap production encoder default)
base = now - timedelta(minutes=2)
E = base.timestamp() + 0.44
ts_norm = datetime.fromtimestamp(E, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
m2 = ts_norm[:16]
assert m2 == base.strftime("%Y-%m-%dT%H:%M"), "fixture arithmetic drifted"

# v2.13-style line written on a non-UTC box: RFC3339 WITH a local offset.
# The fast path's s[42]=='\"' gate must reject it (20-char key would slice the
# offset), sending it down the slow path where it is normalized to UTC.
# local wall clock at -05:00 = UTC - 5h, so the string encodes base in UTC
off = (base - timedelta(hours=5)).strftime("%Y-%m-%dT%H:%M:%S") + "-05:00"

m1 = (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M")

lines = [
    # 1. v2.11 rhp3: epoch-float ts, rpc name only in logger, peerAddress
    '{"level":"info","ts":%s,"logger":"rhp3.ExecuteProgram","caller":"x",'
    '"msg":"RPC success","rpcID":"abc","peerAddress":"1.2.3.4:5","elapsed":0.2}' % E,
    # 2. v2.11 rhp2: epoch-float ts, short `peerAddr` key
    '{"level":"info","ts":%s,"logger":"rhp2.ExecuteProgram","caller":"x",'
    '"msg":"RPC success","rpcID":"def","peerAddr":"9.8.7.6:9981","elapsed":3.0}' % E,
    # 3. offset RFC3339 + v2.13 fields: slow path, ts normalized to UTC
    '{"level":"info","ts":"%s","logger":"rhp4.siamux","caller":"x",'
    '"msg":"RPC success","rpc":"ReadSector","peerAddress":"5.6.7.8:9","elapsed":0.2}' % off,
    # 4. control: plain v2.13 fast-path line still exact
    '{"level":"info","ts":"%s","logger":"rhp4.siamux","caller":"x",'
    '"msg":"RPC success","rpc":"WriteSector","peerAddress":"5.6.7.8:9","elapsed":12.0}'
    % (now - timedelta(minutes=1)).strftime("%Y-%m-%dT%H:%M:%SZ"),
    # 5. v2.11 error line with epoch ts: events table + notable ring, UTC hour
    '{"level":"error","ts":%s,"logger":"rhp3","caller":"x","msg":"boom"}' % E,
]
with open(LOG, "w") as f:
    f.write("".join(ln + "\n" for ln in lines))

t = siastats.Tailer()
t.db = sqlite3.connect(DB, timeout=30)
t.db.executescript(siastats.SCHEMA)
t.db.commit()
assert t.open_with_resume()
t.read_new()
t.flush()

assert t.lines == 5, "expected 5 processed lines, got %s" % t.lines
assert t.bad_lines == 0, "no line should be classified bad: %s" % t.bad_lines
print("processed 5/5 lines, 0 bad")

# latency windows: exact minute keys (UTC-normalized) + buckets
got = {(r[0], r[1], r[2]): r[3] for r in t.db.execute(
    "SELECT minute, rpc, bucket, count FROM lat_min")}
exp = {
    (m2, "ExecuteProgram", 2): 1,   # rhp3 fallback, el 0.2 < 0.25
    (m2, "ExecuteProgram", 6): 1,   # rhp2 fallback, el 3.0 < 5.0
    (m2, "ReadSector", 2): 1,       # offset line normalized to UTC m2
    (m1, "WriteSector", 8): 1,      # control line
}
assert got == exp, "lat_min rows: expected %s got %s" % (exp, got)
print("lat_min OK: v2.11 logger-derived RPCs + offset ts all on UTC minute keys")

# peer attribution: rhp2 peerAddr fallback; read/write split degrades to
# 'other' for ExecuteProgram (indistinguishable inside the v2.11 RPC)
pgot = {(r[0], r[1]): [r[2], r[3], r[4]] for r in t.db.execute(
    "SELECT minute, peer, reads, writes, other FROM peer_min")}
pexp = {
    (m2, "1.2.3.4"): [0, 0, 1],
    (m2, "9.8.7.6"): [0, 0, 1],
    (m2, "5.6.7.8"): [1, 0, 0],
    (m1, "5.6.7.8"): [0, 1, 0],
}
assert pgot == pexp, "peer_min rows: expected %s got %s" % (pexp, pgot)
print("peer_min OK: peerAddr fallback attributed, ports stripped")

# all-time totals
tot = {r[0]: r[1] for r in t.db.execute("SELECT rpc, count FROM rpc_tot")}
assert tot == {"ExecuteProgram": 2, "ReadSector": 1, "WriteSector": 1}, tot
peers_all = {r[0]: [r[1], r[2], r[3]] for r in t.db.execute(
    "SELECT peer, reads, writes, other FROM peers")}
assert peers_all == {"1.2.3.4": [0, 0, 1], "9.8.7.6": [0, 0, 1],
                     "5.6.7.8": [1, 1, 0]}, peers_all
print("rpc_tot + peers all-time OK")

# hourly rpc table: hour key normalized from the epoch float
h2 = ts_norm[:13]
rows = {(r[0], r[1], r[2]): r[3] for r in t.db.execute(
    "SELECT hour, rpc, peer, count FROM rpc")}
assert rows == {(h2, "ExecuteProgram", "1.2.3.4"): 1,
                (h2, "ExecuteProgram", "9.8.7.6"): 1,
                (h2, "ReadSector", "5.6.7.8"): 1,
                (m1[:13], "WriteSector", "5.6.7.8"): 1}, rows
print("rpc hourly OK: epoch-float lines keyed on the UTC hour")

# events table: error line with UTC-normalized hour, not a raw float slice
ev = t.db.execute(
    "SELECT hour, level, logger, msg, count FROM events").fetchall()
assert ev == [(h2, "error", "rhp3", "boom", 1)], ev
print("events OK: epoch ts -> UTC hour key")

# notable ring carries the normalized ts
nb = t.db.execute(
    "SELECT ts, level, logger, msg FROM notable").fetchall()
assert nb == [(ts_norm, "error", "rhp3", "boom")], nb
print("notable OK: normalized RFC3339 ts in the ring")

# open_log_read exists and returns a working binary handle off-Windows
f = siastats.open_log_read(LOG)
assert f.read(1) == b"{", "open_log_read must fall back to builtin open off-Windows"
f.close()
assert os.path.exists(LOG), "open_log_read must not consume/rename the log"
print("open_log_read OK: builtin fallback off-Windows")

t.db.close()
print("\nALL v2.11/offset format tests passed")
