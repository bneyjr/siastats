#!/usr/bin/env python3
"""Boundary test for backfill_xport.py: verifies exact checkpoint stop."""
import os
import shutil
import sqlite3
import subprocess
import sys

W = "/tmp/xport-bf-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
LOG = os.path.join(W, "hostd.log")
LOGOLD = os.path.join(W, "hostd.logold")
DB = os.path.join(W, "stats.db")


def succ(ts, lg, tag):
    return ('{"level":"info","ts":"%s","logger":"%s","caller":"c",'
            '"msg":"RPC success","peerAddress":"1.2.3.4:1","rpc":"ReadSector",'
            '"elapsed":0.1,"tag":"%s"}' % (ts, lg, tag))


# logold: 40 lines, all RPC success (20 quic / 20 siamux), 2 hours
with open(LOGOLD, "w") as f:
    for i in range(20):
        f.write(succ("2026-11-01T01:00:00Z", "rhp4.quic", "old%d" % i) + "\n")
        f.write(succ("2026-11-01T02:00:00Z", "rhp4.siamux", "old%d" % i) + "\n")

# live file: 100 lines; ckpt will sit exactly at end of line 60
live_lines = []
for i in range(100):
    lg = "rhp4.quic" if i % 3 == 0 else "rhp4.siamux"
    live_lines.append(succ("2026-11-02T%02d:00:00Z" % (i % 24), lg, "live%d" % i))
with open(LOG, "w") as f:
    for ln in live_lines:
        f.write(ln + "\n")

# ckpt offset = end of line 60
ck_off = sum(len(ln) + 1 for ln in live_lines[:60])

db = sqlite3.connect(DB)
db.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT)")
db.execute("INSERT INTO meta VALUES('ckpt_inode', ?)", (str(os.stat(LOG).st_ino),))
db.execute("INSERT INTO meta VALUES('ckpt_offset', ?)", (str(ck_off),))
db.commit()
db.close()

env = dict(os.environ, SIASTATS_LOG=LOG, SIASTATS_DB=DB)
r = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backfill_xport.py")],
                   env=env, capture_output=True, text=True)
print(r.stdout[-1200:])
if r.returncode != 0:
    print(r.stderr[-800:])
    sys.exit("backfill exited nonzero")

# expected: logold 40 lines fully; live only first 60 lines
exp_quic = 20 + sum(1 for i in range(60) if i % 3 == 0)      # 20 + 20 = 40
exp_siamux = 20 + sum(1 for i in range(60) if i % 3 != 0)    # 20 + 40 = 60
db = sqlite3.connect(DB)
q = db.execute("SELECT SUM(count) FROM xport_hour WHERE logger='rhp4.quic'").fetchone()[0]
s = db.execute("SELECT SUM(count) FROM xport_hour WHERE logger='rhp4.siamux'").fetchone()[0]
db.close()
print("expected quic=%d siamux=%d | got quic=%d siamux=%d" % (exp_quic, exp_siamux, q, s))
assert (q, s) == (exp_quic, exp_siamux), "MISMATCH"
# re-run for idempotency: totals must not change
r2 = subprocess.run([sys.executable, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "backfill_xport.py")],
                    env=env, capture_output=True, text=True)
db = sqlite3.connect(DB)
q2 = db.execute("SELECT SUM(count) FROM xport_hour WHERE logger='rhp4.quic'").fetchone()[0]
s2 = db.execute("SELECT SUM(count) FROM xport_hour WHERE logger='rhp4.siamux'").fetchone()[0]
db.close()
assert (q2, s2) == (exp_quic, exp_siamux), "RERUN CHANGED TOTALS"
print("BACKFILL BOUNDARY TEST PASSED (incl. idempotent re-run)")
shutil.rmtree(W, ignore_errors=True)
