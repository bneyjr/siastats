#!/usr/bin/env python3
"""Rotation + restart ledger test for the xport_hour tailer change.

Runs the REAL siastats.py against a synthetic log with known per-transport
line counts, exercises both roll styles plus a kill/restart, and asserts the
xport_hour totals and lines_total match the ledger EXACTLY at every stage.
"""
import json
import os
import shutil
import signal
import sqlite3
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
WORK = "/tmp/xport-ledger-test"
LOG = os.path.join(WORK, "hostd.log")
DB = os.path.join(WORK, "stats.db")
PORT = 18799
AGENT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "siastats.py")

shutil.rmtree(WORK, ignore_errors=True)
os.makedirs(WORK)

ledger = {"siamux": 0, "quic": 0, "other": 0, "lines": 0}


def line(logger, kind, ts, rpc="ReadSector"):
    if kind == "wt":   # webtransport: no peerAddress -> slow path
        return ('{"level":"info","ts":"%s","logger":"%s","caller":"v4/server.go:1344",'
                '"msg":"RPC success","streamID":"%08x","rpc":"%s","elapsed":3.1}'
                % (ts, logger, ledger["lines"], rpc))
    if kind == "err":
        return ('{"level":"error","ts":"%s","logger":"%s","caller":"v4/server.go:1340",'
                '"msg":"RPC failed","streamID":"%08x","rpc":"%s","error":"x","elapsed":0.1}'
                % (ts, logger, ledger["lines"], rpc))
    return ('{"level":"info","ts":"%s","logger":"%s","caller":"v4/server.go:1344",'
            '"msg":"RPC success","peerAddress":"10.0.0.%d:1234","rpc":"%s","elapsed":0.05}'
            % (ts, logger, ledger["lines"] % 250, rpc))


def append(lines):
    with open(LOG, "a") as f:
        for s in lines:
            ledger["lines"] += 1
            if '"msg":"RPC success"' in s:
                if '"logger":"rhp4.siamux"' in s:
                    ledger["siamux"] += 1
                elif '"logger":"rhp4.quic"' in s:
                    ledger["quic"] += 1
                else:
                    ledger["other"] += 1
            f.write(s + "\n")


def start():
    env = dict(os.environ,
               SIASTATS_LOG=LOG, SIASTATS_DB=DB,
               SIASTATS_PORT=str(PORT), SIASTATS_API_PASS="",
               SIASTATS_PAGE=os.path.join(WORK, "nope.html"))
    p = subprocess.Popen([sys.executable, AGENT], env=env,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    for _ in range(40):
        try:
            urllib.request.urlopen("http://127.0.0.1:%d/healthz" % PORT, timeout=1)
            return p
        except Exception:
            if p.poll() is not None:
                print(p.stdout.read().decode())
                sys.exit("agent died on start")
            time.sleep(0.25)
    sys.exit("agent did not come up")


def wait_commit():
    time.sleep(7)  # COMMIT_INTERVAL 5s + margin


def read_db():
    db = sqlite3.connect(DB)
    x = {}
    for lg, c in db.execute("SELECT logger, SUM(count) FROM xport_hour GROUP BY logger"):
        x[lg] = c
    lt = db.execute("SELECT value FROM meta WHERE key='lines_total'").fetchone()
    db.close()
    return x, int(lt[0]) if lt else 0


def assert_stage(name):
    x, lines = read_db()
    q = sum(v for k, v in x.items() if k.endswith(".quic"))
    s = sum(v for k, v in x.items() if k.endswith(".siamux"))
    ok = (q == ledger["quic"] and s == ledger["siamux"]
          and lines == ledger["lines"])
    print("%-28s ledger: quic=%d siamux=%d lines=%d | db: quic=%d siamux=%d lines=%d | %s"
          % (name, ledger["quic"], ledger["siamux"], ledger["lines"],
             q, s, lines, "OK" if ok else "*** MISMATCH ***"))
    if not ok:
        print("db detail:", x)
        sys.exit(1)


H = ['2026-11-29T%02d:00:00Z' % (i % 24) for i in range(100)]

# stage A: initial content
A = ([line("rhp4.siamux", "ok", H[i]) for i in range(30)]
     + [line("rhp4.quic", "ok", H[i]) for i in range(10)]
     + [line("rhp4.quic", "wt", H[i]) for i in range(5)]
     + [line("rhp4.quic", "err", H[i]) for i in range(5)])
append(A)
p = start()
wait_commit()
assert_stage("A initial")

# stage B: append + copytruncate roll
append([line("rhp4.siamux", "ok", H[i]) for i in range(20, 24)]
       + [line("rhp4.quic", "ok", H[i]) for i in range(24, 26)])
time.sleep(2)
shutil.copy(LOG, LOG + ".copy")
with open(LOG, "r+") as f:
    f.truncate(0)
append([line("rhp4.siamux", "ok", H[i]) for i in range(30, 32)]
       + [line("rhp4.quic", "wt", H[i]) for i in range(32, 34)])
wait_commit()
assert_stage("B copytruncate roll")

# stage C: mv+recreate roll, then kill -9 and restart
append([line("rhp4.quic", "ok", H[i]) for i in range(40, 42)])
time.sleep(2)
os.rename(LOG, LOG + "old")
open(LOG, "w").close()
append([line("rhp4.siamux", "ok", H[i]) for i in range(50, 55)]
       + [line("rhp4.quic", "wt", H[i]) for i in range(55, 58)])
wait_commit()
assert_stage("C mv+recreate roll")
p.send_signal(signal.SIGKILL)
p.wait()
time.sleep(1)

# stage D: append while agent is DOWN, then restart (resume from ckpt)
append([line("rhp4.siamux", "ok", H[i]) for i in range(60, 63)]
       + [line("rhp4.quic", "ok", H[i]) for i in range(63, 65)])
p = start()
wait_commit()
assert_stage("D kill + restart resume")

p.send_signal(signal.SIGKILL)
p.wait()
print("LEDGER TEST PASSED")
shutil.rmtree(WORK, ignore_errors=True)
