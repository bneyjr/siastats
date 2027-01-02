#!/usr/bin/env python3
"""Transaction hygiene: a transient 'database is locked' during flush must
ROLLBACK (not leave the connection inside an open transaction) and must
NOT consume the buffered aggregates — the retry then lands exactly once.

Reproduces the 2027-01-02 Sia-2 wedge: one locked flush left the tailer
connection inside an open transaction, and every subsequent BEGIN died
with 'cannot start a transaction within a transaction' for 8+ hours while
the API poller kept the fleet card looking LIVE."""
import os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
W = "/tmp/flush-rollback-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
os.environ["SIASTATS_DB"] = os.path.join(W, "stats.db")
os.environ["SIASTATS_LOG"] = os.path.join(W, "hostd.log")

import sqlite3
import siastats

ok = 0
def check(cond, m):
    global ok
    if cond:
        ok += 1; print("  ok:", m)
    else:
        print("  FAIL:", m); sys.exit(1)

T = siastats.TAILER
T.open_db()
# shrink the busy timeout so the locked flush fails fast (prod uses 30s)
T.db.close()
T.db = sqlite3.connect(os.environ["SIASTATS_DB"], timeout=0.2)
T.db.execute("PRAGMA journal_mode=WAL")

T.process_line(
    b'{"level":"info","ts":"2027-01-02T01:00:01Z","logger":"rhp4.siamux",'
    b'"caller":"v4/server.go:1376","msg":"RPC success",'
    b'"peerAddress":"1.2.3.4:1","streamID":"aa","rpc":"ReadSector","elapsed":0.1}')
T.process_line(
    b'{"level":"error","ts":"2027-01-02T01:00:02Z","logger":"host","msg":"boom"}')
T.meta_set("custom_probe", "abc")
T.meta_set("__incr__probe_incr", 1)

check(bool(T.ev or T.rpcbuf), "buffers populated before flush")

# hold the WAL write lock from a second connection
lock = sqlite3.connect(os.environ["SIASTATS_DB"], timeout=5, isolation_level=None)
lock.execute("BEGIN IMMEDIATE")
lock.execute("INSERT INTO meta(key,value) VALUES('_lock','1')")

raised = False
try:
    T.flush()
except sqlite3.OperationalError as e:
    raised = True
    check("locked" in str(e).lower(), "flush raised the transient lock error: %s" % e)
check(raised, "locked flush raised")
check(bool(T.ev or T.rpcbuf), "buffers preserved after failed flush")
check(T.meta.get("custom_probe") == "abc", "plain meta preserved after failed flush")
check("__incr__probe_incr" in T.meta, "__incr__ key preserved after failed flush")
check(not T.db.in_transaction,
      "connection ROLLED BACK — not wedged inside an open transaction "
      "(this is the exact 2027-01-02 Sia-2 failure)")

lock.execute("ROLLBACK")
lock.close()

# the retry must succeed and count each buffered item exactly once
T.flush()
check(not T.db.in_transaction, "retry flush committed cleanly")
check(not T.ev and not T.rpcbuf, "buffers consumed after successful flush")

db = sqlite3.connect(os.environ["SIASTATS_DB"])
row = db.execute("SELECT count FROM events WHERE msg='boom'").fetchone()
check(row and row[0] == 1, "error event counted exactly once (no double count)")
row = db.execute("SELECT count FROM rpc WHERE rpc='ReadSector'").fetchone()
check(row and row[0] == 1, "rpc row counted exactly once")
row = db.execute("SELECT value FROM meta WHERE key='custom_probe'").fetchone()
check(row and row[0] == "abc", "plain meta persisted on the retry")
row = db.execute("SELECT value FROM meta WHERE key='probe_incr'").fetchone()
check(row and int(row[0]) == 1, "__incr__ counter incremented exactly once")
row = db.execute("SELECT value FROM meta WHERE key='lines_total'").fetchone()
check(row and int(row[0]) == 2, "lines_total meta written by the retry")

# two more clean flushes in a row prove the connection stays usable
T.process_line(
    b'{"level":"error","ts":"2027-01-02T01:00:03Z","logger":"host","msg":"boom"}')
T.flush()
T.flush()
row = db.execute("SELECT count FROM events WHERE msg='boom'").fetchone()
check(row and row[0] == 2, "subsequent flushes keep working (count 2)")

print("\nPASS: %d checks" % ok)
