#!/usr/bin/env python3
"""Renter rollup + IP attribution tests (synthetic data, no live hostd).

Covers: per-renter grouping by the TOP-LEVEL renterPublicKey (a nested
`.renter.publicKey` extraction silently buckets everything as one renter),
hastings-as-plain-integer-string fixtures (hostd never emits e-notation),
5-minute bucket joins of renter_ts cumulative snapshots against peer_min
per-IP write/read counts, negative-delta clamping (contract churn), the
sole-candidate rule, and the no-guess guards (corr < 0.3 or a degenerate
multi-candidate series -> no assignment)."""
import os
import shutil
import sqlite3
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, "/root/siastats")
W = "/tmp/renter-rollup-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
DB = os.path.join(W, "stats.db")
os.environ["SIASTATS_DB"] = DB
os.environ["SIASTATS_LOG"] = os.path.join(W, "hostd.log")

import siastats

now = datetime.now(timezone.utc)
ok = 0


def check(cond, msg):
    global ok
    assert cond, msg
    ok += 1
    print("  ok: %s" % msg)


def minute_ago(m):
    return (now - timedelta(minutes=m)).strftime("%Y-%m-%dT%H:%M")


# ---------------------------------------------------------------- helpers
check(siastats.bucket5("2026-12-31T23:58") == "2026-12-31T23:55", "bucket5 floors")
check(siastats.bucket5("2026-12-31T23:54") == "2026-12-31T23:50", "bucket5 floor 0")
c = siastats._pearson([1, 2, 3], [2, 4, 6])
check(abs(c - 1.0) < 1e-9, "pearson perfect corr")
check(siastats._pearson([1, 2, 3], [3, 2, 1]) is not None
      and siastats._pearson([1, 2, 3], [3, 2, 1]) < 0, "pearson anti-corr negative")
check(siastats._pearson([5, 5, 5], [1, 2, 3]) is None, "pearson constant -> None")
check(siastats._pearson([1, 2], [1, 2]) is None, "pearson too-short -> None")

# ------------------------------------------------------- build_renters
H = lambda sc: str(int(sc * 10**24))  # hostd emits plain integer strings
KA = "ed25519:" + "aa" * 32
KB = "ed25519:" + "bb" * 32


def contract(rk, status, size, ing, egr, rpc=0, col=0):
    return {"status": status, "renterPublicKey": rk, "filesize": size,
            "usage": {"ingress": H(ing), "egress": H(egr), "rpc": H(rpc),
                      "storage": H(0), "collateral": H(col)}}


cs = [
    contract(KA, "active", 3 * 10**12, 10.0, 2.0, rpc=1.0, col=5.0),
    contract(KA, "active", 1 * 10**12, 5.0, 1.0),
    contract(KB, "active", 1 * 10**12, 2.0, 8.0),
    # non-active contracts must be excluded from the rollup entirely
    contract(KB, "successful", 99 * 10**12, 50.0, 50.0),
    contract(KA, "renewed", 99 * 10**12, 50.0, 50.0),
]
rows, rollup = siastats.APIPOLLER.build_renters(cs)
check(rollup is not None and len(rollup["list"]) == 2, "two renters, non-active excluded")
ra, rb = rollup["list"]
check(ra["key"] == KA and ra["n"] == 2 and abs(ra["tb"] - 4.0) < 1e-9,
      "renter A count+TB")
check(abs(ra["share"] - 80.0) < 0.05, "renter A share 80%")
check(rb["n"] == 1 and abs(rb["tb"] - 1.0) < 1e-9, "renter B count+TB")
check(abs(ra["ingress_sc"] - 15.0) < 1e-6 and abs(ra["egress_sc"] - 3.0) < 1e-6,
      "renter A ingress/egress revenue")
check(abs(ra["rev_sc"] - 19.0) < 1e-6 and abs(ra["col_sc"] - 5.0) < 1e-6,
      "renter A rev incl rpc + collateral")
check(abs(rb["egress_sc"] - 8.0) < 1e-6, "renter B egress revenue")
check(ra["short"] == "ed25" or ra["short"].startswith("aa"),
      "short key derived")
check(len(rows) == 2 and rows[0][2] == 2 and rows[0][3] == str(4 * 10**12),
      "snapshot row shape (minute, rkey, n, str bytes)")
check(rows[1][1] == KB and rows[1][3] == str(1 * 10**12), "snapshot row B")
empty = siastats.APIPOLLER.build_renters(
    [contract(KA, "successful", 1, 1, 1)])
check(empty == ([], None), "no active contracts -> empty rollup")

# ------------------------------------------------- attach_renter_ips
db = sqlite3.connect(DB)
db.executescript(siastats.SCHEMA)

GB = 10**9
IP_A = "203.0.113.10:4000"   # renter A writer
IP_B = "203.0.113.20:4000"   # renter B writer
IP_AR = "203.0.113.30:4000"  # renter A read gateway
IP_C = "203.0.113.40:4000"  # renter C writer (sole candidate test)


def bmin(k):
    """minute string inside 5-min bucket k (k buckets ago)."""
    base = (now - timedelta(minutes=5 * (13 - k))).strftime("%Y-%m-%dT%H:%M")
    dt = datetime.strptime(base, "%Y-%m-%dT%H:%M")
    return (dt + timedelta(minutes=2)).strftime("%Y-%m-%dT%H:%M")


# renter A: bursts in buckets 2,5,8,11; renter B: bursts in 3,7;
# renter A cumulative also DROPS in bucket 9 (contract churn -> clamp)
a_up = {2: 100 * GB, 5: 200 * GB, 8: 50 * GB, 9: -300 * GB, 11: 120 * GB}
b_up = {3: 80 * GB, 7: 150 * GB}
# renter A read bursts (egress SC revenue steps)
a_eg = {4: 2 * GB, 10: 3 * GB}
KC = "ed25519:" + "cc" * 32


def insert_snap(rk, ups, egs, base_gb=500 * GB, base_eg=0):
    cum = base_gb
    cum_eg = base_eg
    for k in range(1, 13):
        cum += ups.get(k, 0)
        cum_eg += egs.get(k, 0)
        db.execute("INSERT INTO renter_ts VALUES(?,?,?,?,?,?)",
                   (bmin(k), rk, 3, str(cum), str(int(cum_eg)),
                    str(int(cum_eg))))
    return cum


insert_snap(KA, a_up, a_eg)
insert_snap(KB, b_up, {})
insert_snap(KC, {k: 10 * GB for k in range(1, 13)}, {})  # constant writer

for k in range(1, 13):
    m = bmin(k)
    db.execute("INSERT INTO peer_min VALUES(?,?,?,?,?)",
               (m, IP_A, 0, {2: 40, 5: 80, 8: 20, 11: 48}.get(k, 0), 0))
    db.execute("INSERT INTO peer_min VALUES(?,?,?,?,?)",
               (m, IP_B, 0, {3: 30, 7: 60}.get(k, 0), 0))
    db.execute("INSERT INTO peer_min VALUES(?,?,?,?,?)",
               (m, IP_AR, {4: 25, 10: 35}.get(k, 0), 0, 0))
    db.execute("INSERT INTO peer_min VALUES(?,?,?,?,?)",
               (m, IP_C, 0, 8, 0))
db.commit()

renters = {"window_h": 48, "list": [
    {"key": KA}, {"key": KB}, {"key": KC}]}
siastats.APIPOLLER.attach_renter_ips(db.cursor(), renters)
ra, rb, rc = renters["list"]

check(ra["write_ip"]["ip"] == IP_A, "renter A -> writer IP_A")
check(ra["write_ip"]["corr"] is not None and ra["write_ip"]["corr"] >= 0.9,
      "renter A writer corr high (churn drop clamped)")
check(ra["read_ip"]["ip"] == IP_AR, "renter A -> read gateway IP_AR")
check(rb["write_ip"]["ip"] == IP_B, "renter B -> writer IP_B")
check(rb["read_ip"] is None, "renter B has no downloads -> no read IP")
check(rb["write_ip"]["writes"] == 90, "attributed IP carries window RPC count")
check(rc["write_ip"] is None,
      "constant series + 3 write candidates -> withheld (never guessed)")

# sole-candidate rule, exercised directly: a constant delta series with
# exactly ONE candidate IP still assigns (corr null downstream)
bi = siastats.ApiPoller._best_ip(
    {"x": 5, "y": 5, "z": 5}, {"1.1.1.1:1": {"x": 1, "y": 1, "z": 1}},
    "writes")
check(bi == {"ip": "1.1.1.1:1", "corr": None, "writes": 3},
      "sole candidate + constant series -> assigned, corr null")
check(siastats.ApiPoller._best_ip(
    {"x": 5, "y": 5, "z": 5},
    {"1.1.1.1:1": {"x": 1, "y": 1, "z": 1}, "2.2.2.2:2": {"x": 1, "y": 1, "z": 1}},
    "writes") is None, "two constant candidates -> withheld")
check(siastats.ApiPoller._best_ip(
    {"x": 5}, {"1.1.1.1:1": {"x": 1}}, "writes")
    == {"ip": "1.1.1.1:1", "corr": None, "writes": 1},
      "1-bucket burst + sole writer -> assigned (corr unscoreable)")
check(abs(ra["up_gb_win"] - (100 + 200 + 50 + 120)) < 1e-6,
      "upload total in window (negative churn delta clamped out)")

# anti-guess: renter with NO traffic gets nothing
renters2 = {"window_h": 48, "list": [{"key": "ed25519:" + "dd" * 32}]}
siastats.APIPOLLER.attach_renter_ips(db.cursor(), renters2)
check(renters2["list"][0]["write_ip"] is None
      and renters2["list"][0]["up_gb_win"] == 0,
      "idle renter -> no attribution, zero upload")

# degenerate multi-candidate: two constant writers, renter constant ->
# unattributable (never guessed)
db.execute("INSERT INTO peer_min VALUES(?,?,?,?,?)",
           (bmin(1), "198.51.100.9:1", 0, 8, 0))
db.commit()
renters3 = {"window_h": 48, "list": [{"key": KC}]}
siastats.APIPOLLER.attach_renter_ips(db.cursor(), renters3)
check(renters3["list"][0]["write_ip"] is None,
      "constant series + 2 candidates -> withheld")

# renter_ts older than the window is ignored (49h trim margin)
old = minute_ago(3000)
db.execute("INSERT INTO renter_ts VALUES(?,?,?,?,?,?)",
           (old, "ed25519:" + "ee" * 32, 1, str(10**13), "0", "0"))
db.commit()
renters4 = {"window_h": 48, "list": [{"key": "ed25519:" + "ee" * 32}]}
siastats.APIPOLLER.attach_renter_ips(db.cursor(), renters4)
check(renters4["list"][0]["write_ip"] is None, "out-of-window renter ignored")

db.close()
print("\nPASS: %d checks" % ok)
