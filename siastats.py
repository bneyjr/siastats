#!/usr/bin/env python3
"""Sia hostd log monitor.

Tails hostd.log (JSON lines), aggregates stats into SQLite, and serves a
self-contained dashboard on 0.0.0.0:8787.

Rotation-safe by design:
- While following, the tailer HOLDS the fd. If hostd.log is moved/renamed
  (mv + recreate), the old fd is drained to EOF first, then the live path is
  reopened from byte 0 -> no line is ever lost.
- If the file is truncated in place (copytruncate), the same fd is seeked
  back to 0; the pre-truncate content was already counted.
- A checkpoint (path, inode, offset) is committed to SQLite every few seconds,
  so a restart resumes exactly where it stopped, and finished rotations are
  recovered by scanning for the moved file by inode.
"""
import base64
import sys
import glob
import json
import os
import sqlite3
import threading
import time
import urllib.request
import urllib.error
from collections import deque
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

LOG_PATH = os.environ.get("SIASTATS_LOG", "")
DB_PATH = os.environ.get("SIASTATS_DB",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "stats.db"))
PORT = int(os.environ.get("SIASTATS_PORT", "8787"))
API_URL = os.environ.get("SIASTATS_API_URL", "http://localhost:9980/api")
API_PASS = os.environ.get("SIASTATS_API_PASS", "")
API_INTERVAL = float(os.environ.get("SIASTATS_API_INTERVAL", "30"))
RATE_INTERVAL = float(os.environ.get("SIASTATS_RATE_INTERVAL", "900"))
# contract expiration histogram refresh: contract churn is slow and the
# payload is ~1KB/contract, so it gets its own (default 5 min) cadence
CONTRACTS_INTERVAL = float(os.environ.get("SIASTATS_CONTRACTS_INTERVAL", "300"))
BLOCK_SECONDS = 600   # Sia target block time, for height -> date estimation
# SC->USD exchange rate sources, tried in order (stdlib urllib, 8s timeout).
# All three verified reachable from the Sia hosts 2026-12-10 and within
# ~0.3% of each other; Binance is geo-blocked, siascan has no public rate API.
SC_USD_SOURCES = (
    ("coingecko",
     "https://api.coingecko.com/api/v3/simple/price?ids=siacoin&vs_currencies=usd",
     lambda d: float(d["siacoin"]["usd"])),
    ("coinpaprika",
     "https://api.coinpaprika.com/v1/tickers/sc-siacoin",
     lambda d: float(d["quotes"]["USD"]["price"])),
    ("mexc",
     "https://api.mexc.com/api/v3/ticker/price?symbol=SCUSDT",
     lambda d: float(d["price"])),
)
COMMIT_INTERVAL = 5.0
POLL_INTERVAL = 1.0
NOTABLE_MAX = 600
KEEP_HOURS = 24 * 365          # trim hourly aggregates older than 1 year

LAT_BUCKETS = [0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, float("inf")]
READ_RPCS = {"ReadSector"}
WRITE_RPCS = {"WriteSector", "AppendSectors"}
# key-signed contract lifecycle RPCs — rare, logged with peerAddress,
# kept raw in life_events for the gateway<->wallet anchor (attach_neg_ips)
LIFE_RPCS = {"FormContract", "RenewContract", "RefreshPartial"}
INTERESTING = {
    "hostd", "node started", "shutting down", "shutting down...",
    "new version available", "started RHP4 listener", "started RHP4 QUIC listener",
    "RPC failed", "announced", "synced", "wallet locked", "wallet unlocked",
    "created volume", "resized volume", "removed volume", "sector lost",
    "pruned contract", "archived contract",
}


def _x(s, key):
    k = '"%s":"' % key
    i = s.find(k)
    if i < 0:
        return None
    i += len(k)
    j = s.find('"', i)
    if j < 0:
        return None
    return s[i:j]


def _num(s, key):
    k = '"%s":' % key
    i = s.find(k)
    if i < 0:
        return None
    i += len(k)
    j = i
    # digits, '.', '-', '+', and exponent 'e'/'E' — Go emits e-notation for
    # sub-microsecond elapsed values (e.g. 9.41e-05); stopping at 'e' turned
    # those into multi-second values and mis-bucketed the latency histogram
    while j < len(s) and (s[j].isdigit() or s[j] in ".-eE+"):
        j += 1
    try:
        return float(s[i:j])
    except ValueError:
        return None


def _hour(ts):
    return ts[:13] if ts else "unknown"


def utc_hour_str(hours_ago):
    """ISO hour string 'hours_ago' hours in the PAST. Positive = past."""
    return (datetime.now(timezone.utc) - timedelta(hours=hours_ago)).strftime("%Y-%m-%dT%H")


def utc_minute_str(minutes_ago):
    """ISO minute string 'minutes_ago' minutes in the PAST. Positive = past."""
    return (datetime.now(timezone.utc) - timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M")


RENTER_WINDOW_MIN = 48 * 60    # renter<->IP attribution window (peer_min is
                              # trimmed at 49h, so this is the max join span)
MIN_ATTR_RPC = 25  # evidence floor: a gateway must carry >= this many RPCs
                   # of one kind in the window to count as attribution
                   # evidence — a 1-RPC burst coinciding with a renter's
                   # single delta bucket otherwise scores a fake-high Pearson
                   # and the label flips refresh-to-refresh
RENTER_KEEP_MIN = 8 * 24 * 60  # renter_ts retention (tiny table; a week+ of
                              # history costs a few hundred rows per renter)


def bucket5(minute):
    """'YYYY-MM-DDTHH:MM' -> the containing 5-minute bucket key."""
    return minute[:14] + "%02d" % (int(minute[14:16]) // 5 * 5)


def _pearson(xs, ys):
    """Pearson correlation over paired series; None for degenerate
    (constant / too-short) input rather than a division by zero."""
    n = len(xs)
    if n < 3:
        return None
    mx = sum(xs) / float(n)
    my = sum(ys) / float(n)
    dx = [x - mx for x in xs]
    dy = [y - my for y in ys]
    sxx = float(sum(v * v for v in dx))
    syy = float(sum(v * v for v in dy))
    if sxx <= 0.0 or syy <= 0.0:
        return None
    return sum(p * q for p, q in zip(dx, dy)) / ((sxx * syy) ** 0.5)


SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS events(
    hour TEXT, level TEXT, logger TEXT, msg TEXT,
    count INTEGER, last_seen TEXT,
    PRIMARY KEY(hour, level, logger, msg)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS rpc(
    hour TEXT, rpc TEXT, peer TEXT,
    count INTEGER, esum REAL, emax REAL,
    PRIMARY KEY(hour, rpc, peer)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS rpc_tot(
    rpc TEXT PRIMARY KEY, count INTEGER, esum REAL, emax REAL) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS peers(
    peer TEXT PRIMARY KEY, reads INTEGER, writes INTEGER, other INTEGER,
    first_seen TEXT, last_seen TEXT) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS lat(
    rpc TEXT, bucket INTEGER, count INTEGER,
    PRIMARY KEY(rpc, bucket)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS lat_min(
    minute TEXT, rpc TEXT, bucket INTEGER, count INTEGER,
    PRIMARY KEY(minute, rpc, bucket)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS peer_min(
    minute TEXT, peer TEXT, reads INTEGER, writes INTEGER, other INTEGER,
    PRIMARY KEY(minute, peer)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS xport_hour(
    hour TEXT, logger TEXT, count INTEGER,
    PRIMARY KEY(hour, logger)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS notable(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts TEXT, level TEXT, logger TEXT, msg TEXT, detail TEXT);
CREATE TABLE IF NOT EXISTS vol_hour(
    hour TEXT, volume_id INTEGER, path TEXT,
    reads INTEGER, writes INTEGER,
    failed_reads INTEGER, failed_writes INTEGER,
    used_sectors INTEGER, total_sectors INTEGER,
    PRIMARY KEY(hour, volume_id)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS state_hour(
    hour TEXT PRIMARY KEY,
    wallet TEXT, immature TEXT, unconfirmed TEXT,
    earned_rpc TEXT, earned_storage TEXT, earned_ingress TEXT, earned_egress TEXT,
    accounts_active INTEGER, accounts_balance TEXT,
    height INTEGER, peers INTEGER) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS life_events(
    ts TEXT, rpc TEXT, peer TEXT,
    PRIMARY KEY(ts, rpc, peer)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS renter_ts(
    minute TEXT, rkey TEXT,
    contracts INTEGER, stored_bytes TEXT, ingress TEXT, egress TEXT,
    PRIMARY KEY(minute, rkey)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_rpc_hour ON rpc(hour);
CREATE INDEX IF NOT EXISTS idx_events_hour ON events(hour);
"""


def open_log_read(path):
    """Open the log for reading. On Windows use CreateFileW with
    FILE_SHARE_READ|WRITE|DELETE so hostd's lumberjack can RENAME/rotate
    the file while we hold it; Python's builtin open() omits share-delete,
    which silently breaks hostd log rotation (writes fail after the
    first rename collision). Falls back to builtin open elsewhere."""
    if os.name == "nt":
        try:
            import ctypes, msvcrt
            GENERIC_READ = 0x80000000
            FILE_SHARE_RW_D = 0x7          # READ | WRITE | DELETE
            OPEN_EXISTING = 3
            INVALID = 0xFFFFFFFFFFFFFFFF
            k32 = ctypes.windll.kernel32
            k32.CreateFileW.restype = ctypes.c_void_p
            k32.CreateFileW.argtypes = [ctypes.c_wchar_p, ctypes.c_uint32,
                                        ctypes.c_uint32, ctypes.c_void_p,
                                        ctypes.c_uint32, ctypes.c_uint32,
                                        ctypes.c_void_p]
            h = k32.CreateFileW(path, GENERIC_READ, FILE_SHARE_RW_D,
                                None, OPEN_EXISTING, 0x80, None)
            if h is None or h == INVALID:
                raise OSError("CreateFileW failed for %s" % path)
            fd = msvcrt.open_osfhandle(h, 0)   # 0 = _O_RDONLY
            return os.fdopen(fd, "rb")
        except Exception:
            pass
    return open(path, "rb")


def path_rotated(st_fd, pst, pos):
    """True if LOG_PATH now points to a different file than the open fd.
    The inode compare is primary (exact rename/recreate detection). The size
    guard is the Windows-safe fallback: os.fstat on a msvcrt.open_osfhandle
    fd can report a st_ino that does NOT differ from a path-stat of a NEW
    file on some Windows builds, leaving the tailer parked on a renamed file
    forever (seen live on the Denver node: tailer frozen at the last
    pre-rotation line while hostd wrote the fresh log). The live path can
    never be smaller than our read offset unless it is a different file,
    so this can never false-fire on the same file."""
    if pst.st_ino != st_fd.st_ino:
        return True
    return pst.st_size < pos


class Tailer(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.db = None
        self.f = None
        self.pos = 0
        self.buf = b""
        # buffers
        self.ev = {}       # (hour,level,logger,msg) -> [count, last_seen]
        self.rpcbuf = {}   # (hour,rpc,peer) -> [count, esum, emax]
        self.rpctot = {}   # rpc -> [count, esum, emax]
        self.peerbuf = {}  # peer -> [reads, writes, other, first_seen, last_seen]
        self.latbuf = {}   # (rpc,bucket) -> count
        self.latmin = {}   # (minute,rpc,bucket) -> count  (windowed latency)
        self.peermin = {}  # (minute,peer) -> [reads, writes, other]  (windowed peers)
        self.xportbuf = {} # (hour,logger) -> count  (RHP4 transport mix)
        self.notable_q = []
        self.lifebuf = []      # pending lifecycle-RPC rows (rare)
        self.meta = {}     # pending meta upserts
        # counters
        self.lines = 0
        self.bad_lines = 0
        self.rotations = 0
        self.last_ts = ""
        self.rate_samples = deque(maxlen=16)  # (t, lines)
        self.rate = 0.0
        self._flush_no = 0
        self._last_trim = 0.0
        self.boot = time.time()
        self._backlog_active = False
        self._chunk_flush = 0.0

    # ---------------- line processing ----------------

    def process_line(self, raw):
        self.lines += 1
        try:
            s = raw.decode("utf-8", "replace").strip()
        except Exception:
            s = ""
        if not s:
            return
        ts = None
        # fast path: the overwhelming majority are info/RPC success lines
        if s.startswith('{"level":"info","ts":"') and len(s) > 43 and s[42] == '"':
            ts = s[22:42]
            if '"msg":"RPC success"' in s:
                rpc = _x(s, "rpc")
                peer = _x(s, "peerAddress")
                el = _num(s, "elapsed")
                lg = _x(s, "logger")
                if rpc is not None and peer is not None and el is not None:
                    if peer.startswith("["):
                        peer = peer[1:peer.find("]")]
                    elif ":" in peer:
                        peer = peer.rsplit(":", 1)[0]
                    self.bump_rpc(ts, rpc, peer, el, lg)
                    self.last_ts = ts
                    return
        # slow path
        try:
            obj = json.loads(s)
        except Exception:
            self.bad_lines += 1
            return
        ts = obj.get("ts") or ts
        if isinstance(ts, (int, float)):
            # hostd <= v2.11 zap logs emit epoch floats (production encoder
            # default); v2.13+ emit RFC3339 strings. Normalize so every
            # downstream consumer (hour bucketing, notable rows, last_ts)
            # sees the string shape.
            try:
                ts = datetime.fromtimestamp(float(ts), timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            except (OverflowError, OSError, ValueError):
                ts = None
        elif isinstance(ts, str) and ts and not ts.endswith("Z"):
            # hostd on non-UTC boxes logs RFC3339 WITH a local offset
            # (e.g. -05:00 on Denver); hour keys must be UTC or the short
            # windows (5m/1h) render empty every evening at date rollover.
            try:
                ts = datetime.fromisoformat(ts.replace("Z", "+00:00")).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            except ValueError:
                pass
        lvl = obj.get("level", "?")
        lg = obj.get("logger", "-")
        msg = obj.get("msg", "?")
        if (lvl == "error" and msg == "RPC failed"
                and "canceled with error code 0" in str(obj.get("error", ""))):
            # renter slab-race cancels: expected under parallel-read load
            # (renterd races ReadSector streams across hosts and cancels
            # the losers — the host is healthy; see pitfall 19). Keep them
            # visible as WARNINGS so the error counters track real faults
            # (I/O errors, storage errors) instead of benign cancels.
            lvl = "warn"
        if msg == "RPC success":
            # reached the slow path because a field failed fast extraction;
            # still belongs in RPC stats, not the events table
            rpc = obj.get("rpc")
            if rpc is None:
                # hostd <= v2.11 RHP2/RHP3 lines carry the RPC name in the
                # logger (e.g. "rhp3.ExecuteProgram") with an opaque rpcID.
                lg0 = lg or ""
                if lg0.startswith("rhp") and "." in lg0:
                    rpc = lg0.split(".", 1)[1]
            peer = obj.get("peerAddress")
            if peer is None:
                peer = obj.get("peerAddr")     # rhp2 uses the short key
            peer = str(peer or "?")
            if peer.startswith("["):
                peer = peer[1:peer.find("]")]
            elif ":" in peer:
                peer = peer.rsplit(":", 1)[0]
            try:
                el = float(obj.get("elapsed", 0.0))
            except (TypeError, ValueError):
                el = 0.0
            if rpc:
                self.bump_rpc(ts, rpc, peer, el, lg)
                self.last_ts = ts if ts else self.last_ts
                return
        self.bump_event(ts, lvl, lg, msg)
        self.last_ts = ts if ts else self.last_ts
        # special meta captures
        if msg == "hostd":
            self.meta_set("hostd_version", str(obj.get("version", "?")))
            self.meta_set("network", str(obj.get("network", "?")))
            self.meta_set("hostd_commit", str(obj.get("commit", "?")))
        elif msg == "node started":
            self.meta_set("node_started_at", ts or "")
            self.meta_incr("restarts")
        elif msg == "new version available":
            self.meta_set("latest_version", str(obj.get("latest", "?")))
        # notable events
        if lvl in ("error", "warn") or msg in INTERESTING:
            detail = {k: v for k, v in obj.items()
                      if k not in ("level", "ts", "caller", "logger")}
            try:
                det = json.dumps(detail, sort_keys=True)
            except Exception:
                det = ""
            self.notable_q.append((ts or "", lvl, lg, msg, det[:700]))
            if len(self.notable_q) > 200:
                self.notable_q = self.notable_q[-200:]

    def bump_rpc(self, ts, rpc, peer, el, lg="-"):
        if rpc in LIFE_RPCS:
            self.lifebuf.append((ts, rpc, peer or "?"))
        h = _hour(ts)
        xk = (h, lg or "?")
        self.xportbuf[xk] = self.xportbuf.get(xk, 0) + 1
        k = (h, rpc, peer)
        b = self.rpcbuf.get(k)
        if b is None:
            self.rpcbuf[k] = b = [0, 0.0, 0.0]
        b[0] += 1
        b[1] += el
        if el > b[2]:
            b[2] = el
        t = self.rpctot.get(rpc)
        if t is None:
            self.rpctot[rpc] = t = [0, 0.0, 0.0]
        t[0] += 1
        t[1] += el
        if el > t[2]:
            t[2] = el
        for i, edge in enumerate(LAT_BUCKETS):
            if el < edge:
                self.latbuf[(rpc, i)] = self.latbuf.get((rpc, i), 0) + 1
                mk = (ts or "")[:16]  # 'YYYY-MM-DDTHH:MM'
                if mk:
                    lk = (mk, rpc, i)
                    self.latmin[lk] = self.latmin.get(lk, 0) + 1
                break
        p = self.peerbuf.get(peer)
        if p is None:
            self.peerbuf[peer] = p = [0, 0, 0, ts, ts]
        if rpc in READ_RPCS:
            p[0] += 1
        elif rpc in WRITE_RPCS:
            p[1] += 1
        else:
            p[2] += 1
        p[4] = ts
        mk = (ts or "")[:16]
        if mk:
            pk = (mk, peer)
            pm = self.peermin.get(pk)
            if pm is None:
                self.peermin[pk] = pm = [0, 0, 0]
            if rpc in READ_RPCS:
                pm[0] += 1
            elif rpc in WRITE_RPCS:
                pm[1] += 1
            else:
                pm[2] += 1

    def bump_event(self, ts, lvl, lg, msg):
        k = (_hour(ts), lvl, lg, msg)
        b = self.ev.get(k)
        if b is None:
            self.ev[k] = b = [0, ts or ""]
        b[0] += 1
        if ts and ts > b[1]:
            b[1] = ts

    # ---------------- meta helpers ----------------

    def meta_set(self, key, value):
        self.meta[key] = str(value)

    def meta_incr(self, key):
        self.meta["__incr__" + key] = self.meta.get("__incr__" + key, 0) + 1

    def get_meta(self, key, default=""):
        v = self.meta.get(key)
        if v is None:
            try:
                row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
                return row[0] if row else default
            except Exception:
                return default
        return v

    # ---------------- db ----------------

    def open_db(self):
        os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
        self.db = sqlite3.connect(DB_PATH, timeout=30)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        self.db.commit()

    def flush(self):
        if self._backlog_active:
            self.meta_set("backlog_done", self.pos)
        if self.f is not None:
            try:
                st = os.fstat(self.f.fileno())
                self.meta_set("ckpt_inode", st.st_ino)
                self.meta_set("ckpt_offset", self.pos - len(self.buf))
                self.meta_set("ckpt_size", st.st_size)
            except Exception:
                pass
        self.meta_set("lines_total", self.lines)
        self.meta_set("bad_lines", self.bad_lines)
        self.meta_set("rotations", self.rotations)
        self.meta_set("last_line_ts", self.last_ts)
        self.rate_samples.append((time.time(), self.lines))
        if len(self.rate_samples) >= 2:
            t0, l0 = self.rate_samples[0]
            t1, l1 = self.rate_samples[-1]
            if t1 > t0:
                self.rate = (l1 - l0) / (t1 - t0)
        self.meta_set("rate_lps", round(self.rate, 1))
        self.meta_set("monitor_uptime", int(time.time() - self.boot))

        cur = self.db.cursor()
        # Transaction hygiene: buffered state is consumed only AFTER a
        # successful COMMIT and every failure path ROLLBACKs. A transient
        # 'database is locked' mid-flush used to skip COMMIT and leave the
        # connection inside an open transaction, wedging the tailer
        # permanently ('cannot start a transaction within a transaction'
        # on every later BEGIN — Sia-2 frozen 10:36-19:00Z, 2027-01-02).
        committed = []   # buffers to clear once COMMIT lands
        incr_keys = []
        try:
            cur.execute("BEGIN")
            if self.ev:
                cur.executemany(
                    "INSERT INTO events(hour,level,logger,msg,count,last_seen) VALUES(?,?,?,?,?,?) "
                    "ON CONFLICT(hour,level,logger,msg) DO UPDATE SET "
                    "count=count+excluded.count, last_seen=MAX(last_seen, excluded.last_seen)",
                    [(k[0], k[1], k[2], k[3], v[0], v[1]) for k, v in self.ev.items()])
                committed.append(self.ev)
            if self.rpcbuf:
                cur.executemany(
                    "INSERT INTO rpc(hour,rpc,peer,count,esum,emax) VALUES(?,?,?,?,?,?) "
                    "ON CONFLICT(hour,rpc,peer) DO UPDATE SET "
                    "count=count+excluded.count, esum=esum+excluded.esum, "
                    "emax=MAX(emax, excluded.emax)",
                    [(k[0], k[1], k[2], v[0], v[1], v[2]) for k, v in self.rpcbuf.items()])
                committed.append(self.rpcbuf)
            if self.rpctot:
                cur.executemany(
                    "INSERT INTO rpc_tot(rpc,count,esum,emax) VALUES(?,?,?,?) "
                    "ON CONFLICT(rpc) DO UPDATE SET count=count+excluded.count, "
                    "esum=esum+excluded.esum, emax=MAX(emax, excluded.emax)",
                    [(k, v[0], v[1], v[2]) for k, v in self.rpctot.items()])
                committed.append(self.rpctot)
            if self.peerbuf:
                cur.executemany(
                    "INSERT INTO peers(peer,reads,writes,other,first_seen,last_seen) VALUES(?,?,?,?,?,?) "
                    "ON CONFLICT(peer) DO UPDATE SET "
                    "reads=reads+excluded.reads, writes=writes+excluded.writes, "
                    "other=other+excluded.other, last_seen=excluded.last_seen",
                    [(k, v[0], v[1], v[2], v[3], v[4]) for k, v in self.peerbuf.items()])
                committed.append(self.peerbuf)
            if self.latbuf:
                cur.executemany(
                    "INSERT INTO lat(rpc,bucket,count) VALUES(?,?,?) "
                    "ON CONFLICT(rpc,bucket) DO UPDATE SET count=count+excluded.count",
                    [(k[0], k[1], v) for k, v in self.latbuf.items()])
                committed.append(self.latbuf)
            if self.latmin:
                cur.executemany(
                    "INSERT INTO lat_min(minute,rpc,bucket,count) VALUES(?,?,?,?) "
                    "ON CONFLICT(minute,rpc,bucket) DO UPDATE SET count=count+excluded.count",
                    [(k[0], k[1], k[2], v) for k, v in self.latmin.items()])
                committed.append(self.latmin)
            if self.peermin:
                cur.executemany(
                    "INSERT INTO peer_min(minute,peer,reads,writes,other) VALUES(?,?,?,?,?) "
                    "ON CONFLICT(minute,peer) DO UPDATE SET "
                    "reads=reads+excluded.reads, writes=writes+excluded.writes, "
                    "other=other+excluded.other",
                    [(k[0], k[1], v[0], v[1], v[2]) for k, v in self.peermin.items()])
                committed.append(self.peermin)
            if self.xportbuf:
                cur.executemany(
                    "INSERT INTO xport_hour(hour,logger,count) VALUES(?,?,?) "
                    "ON CONFLICT(hour,logger) DO UPDATE SET count=count+excluded.count",
                    [(k[0], k[1], v) for k, v in self.xportbuf.items()])
                committed.append(self.xportbuf)
            if self.lifebuf:
                cur.executemany(
                    "INSERT OR IGNORE INTO life_events(ts, rpc, peer) VALUES(?,?,?)",
                    self.lifebuf)
                committed.append(self.lifebuf)
            if self.notable_q:
                cur.executemany(
                    "INSERT INTO notable(ts,level,logger,msg,detail) VALUES(?,?,?,?,?)",
                    self.notable_q)
                committed.append(self.notable_q)
            incr_keys = [k for k in self.meta if k.startswith("__incr__")]
            plain = {k: v for k, v in self.meta.items()
                     if not k.startswith("__incr__")}
            for k, v in plain.items():
                cur.execute("INSERT INTO meta(key,value) VALUES(?,?) "
                            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (k, str(v)))
            for k in incr_keys:
                cur.execute("INSERT INTO meta(key,value) VALUES(?,1) "
                            "ON CONFLICT(key) DO UPDATE SET value=CAST(value AS INTEGER)+1",
                            (k[len("__incr__"):],))
            cur.execute("COMMIT")
        except Exception:
            try:
                cur.execute("ROLLBACK")
            except Exception:
                pass
            raise
        # COMMIT landed — now safe to consume the buffered state
        for _buf in committed:
            _buf.clear()
        for k in incr_keys:
            self.meta.pop(k, None)
        self.meta.clear()

        self._flush_no += 1
        # trim notable ring + old hourly buckets periodically
        now = time.time()
        if self._flush_no % 40 == 0 or now - self._last_trim > 3600:
            self._last_trim = now
            cur = self.db.cursor()
            try:
                cur.execute("BEGIN")
                try:
                    cur.execute("SELECT MAX(id) FROM notable")
                    row = cur.fetchone()
                    if row and row[0] and row[0] > NOTABLE_MAX + 200:
                        cur.execute("DELETE FROM notable WHERE id <= ?", (row[0] - NOTABLE_MAX,))
                    cutoff = utc_hour_str(KEEP_HOURS)
                    cur.execute("DELETE FROM events WHERE hour < ?", (cutoff,))
                    cur.execute("DELETE FROM rpc WHERE hour < ?", (cutoff,))
                    cur.execute("DELETE FROM xport_hour WHERE hour < ?", (cutoff,))
                    # minute-grain latency/peer data only backs the 48h windows; keep a 49h pad
                    cur.execute("DELETE FROM lat_min WHERE minute < ?",
                                (utc_minute_str(49 * 60),))
                    cur.execute("DELETE FROM peer_min WHERE minute < ?",
                                (utc_minute_str(49 * 60),))
                except Exception:
                    pass
                cur.execute("COMMIT")
            except Exception:
                try:
                    cur.execute("ROLLBACK")
                except Exception:
                    pass

    # ---------------- tailing ----------------

    def read_new(self):
        """Read all new complete lines from self.f, updating self.pos."""
        while True:
            chunk = self.f.read(4 * 1024 * 1024)
            if not chunk:
                return
            data = self.buf + chunk
            nl = data.rfind(b"\n")
            if nl >= 0:
                for line in data[:nl].split(b"\n"):
                    self.process_line(line)
                self.buf = data[nl + 1:]
            else:
                self.buf = data
            self.pos += len(chunk)
            now = time.time()
            if now - self._chunk_flush >= COMMIT_INTERVAL:
                # periodic commit during long backlogs: visible progress
                # plus a crash-safe checkpoint
                self._chunk_flush = now
                self.flush()

    def open_with_resume(self):
        """Open LOG_PATH honoring the persisted checkpoint."""
        try:
            pst = os.stat(LOG_PATH)
        except FileNotFoundError:
            self.log("log path missing, waiting: %s" % LOG_PATH)
            return False
        ck_ino = None
        ck_off = 0
        try:
            row = self.db.execute("SELECT value FROM meta WHERE key='ckpt_inode'").fetchone()
            if row:
                ck_ino = int(row[0])
            row = self.db.execute("SELECT value FROM meta WHERE key='ckpt_offset'").fetchone()
            if row:
                ck_off = int(row[0])
        except Exception:
            pass
        if ck_ino is not None and (ck_ino != pst.st_ino or ck_off > pst.st_size):
            # rotated (or the live file was recreated/truncated) while we
            # were down: try to finish the moved file by inode
            self.log("checkpoint mismatch (ckpt ino=%s off=%s, live ino=%s size=%s);"
                     " hunting moved file"
                     % (ck_ino, ck_off, pst.st_ino, pst.st_size))
            base = os.path.basename(LOG_PATH)
            stem = base[:-4] if base.endswith(".log") else base
            d = os.path.dirname(LOG_PATH)
            # old-style rotations match base+"*"; v2.13 lumberjack renames
            # the live file to hostd-<timestamp>.log before compressing —
            # include those names so a restart during a rotation can still
            # drain the moved file (compressed .gz backups stay skipped by
            # design: the gzip file is a different inode, unrecoverable here)
            moved = sorted(glob.glob(os.path.join(d, base + "*"))) + \
                sorted(glob.glob(os.path.join(d, stem + "-*.log")))
            for c in moved:
                if c == LOG_PATH or c.endswith(".gz"):
                    continue
                try:
                    if os.stat(c).st_ino == ck_ino:
                        self.log("resuming moved file %s at %d" % (c, ck_off))
                        with open(c, "rb") as old:
                            old.seek(ck_off)
                            self.f = old
                            self.pos = ck_off
                            self.read_new()
                        self.rotations += 1
                        break
                except OSError:
                    continue
        self.f = open_log_read(LOG_PATH)
        if ck_ino is not None and ck_ino == pst.st_ino and ck_off <= pst.st_size:
            self.f.seek(ck_off)
            self.pos = ck_off
            self.log("resuming live file at offset %d/%d" % (ck_off, pst.st_size))
            if pst.st_size - ck_off > 50 * 1024 * 1024:
                # still mid-backlog after a restart
                self._backlog_active = True
                self.meta_set("backlog_total", pst.st_size)
                self.meta_set("backlog_done", ck_off)
                self.meta_set("backlog_active", 1)
        else:
            self.pos = 0
            self.log("starting live file from 0 (%.1f MB)" % (pst.st_size / 1e6))
            if pst.st_size > 50 * 1024 * 1024:
                self._backlog_active = True
                self.meta_set("backlog_total", pst.st_size)
                self.meta_set("backlog_done", 0)
                self.meta_set("backlog_active", 1)
        return True

    def run(self):
        self.open_db()
        # seed in-memory counters from DB so restarts keep totals accurate
        for key, attr in (("lines_total", "lines"), ("bad_lines", "bad_lines"),
                          ("rotations", "rotations")):
            try:
                row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
                if row:
                    setattr(self, attr, int(row[0]))
            except Exception:
                pass
        while True:
            try:
                if not self.open_with_resume():
                    time.sleep(5)
                    continue
                self.follow()
            except Exception as e:
                self.log("tailer error: %r" % e)
                time.sleep(5)

    def follow(self):
        last_commit = time.time()
        eof_seen = False
        while True:
            st = os.fstat(self.f.fileno())
            if st.st_size > self.pos:
                self.read_new()
                eof_seen = False
            elif st.st_size < self.pos:
                # truncated in place (copytruncate-style roll)
                self.log("file truncated; seeking to 0")
                self.f.seek(0)
                self.pos = 0
                self.buf = b""
                self.rotations += 1
                eof_seen = False
            else:
                # at EOF on this fd; check the live path for rotation
                try:
                    pst = os.stat(LOG_PATH)
                    if path_rotated(st, pst, self.pos):
                        self.log("rotation detected (fd ino %s, path ino %s, "
                                 "path size %s, pos %d); switching to live file"
                                 % (st.st_ino, pst.st_ino, pst.st_size, self.pos))
                        self.rotations += 1
                        # open the new file BEFORE closing the old fd so a
                        # transient open failure cannot leave us fd-less
                        # (crash -> resume -> wrong-file seek)
                        nf = open_log_read(LOG_PATH)
                        self.f.close()
                        self.f = nf
                        self.pos = 0
                        self.buf = b""
                        eof_seen = False
                        if pst.st_size > 50 * 1024 * 1024:
                            self._backlog_active = True
                            self.meta_set("backlog_total", pst.st_size)
                            self.meta_set("backlog_done", 0)
                            self.meta_set("backlog_active", 1)
                    elif not eof_seen:
                        eof_seen = True
                        self._backlog_active = False
                        self.meta_set("backlog_active", 0)
                except OSError:
                    # transient (path mid-rotation, sharing violation): the
                    # branch has no side effects, just retry next poll
                    pass
            now = time.time()
            if now - last_commit >= COMMIT_INTERVAL:
                last_commit = now
                self.flush()
            if not eof_seen:
                continue
            time.sleep(POLL_INTERVAL)

    def log(self, msg):
        print("[siastats] %s" % msg, flush=True)


TAILER = Tailer()


# ---------------------------------------------------------------------------
# hostd API poller: wallet/revenue/consensus state + per-volume traffic deltas
# ---------------------------------------------------------------------------

def _sc(hastings):
    """hastings (int/str) -> siacoins (float)."""
    try:
        return int(hastings) / 1e24
    except (TypeError, ValueError):
        return 0.0


def api_call(path, body=None, timeout=10):
    req = urllib.request.Request(API_URL + path)
    tok = base64.b64encode((":" + API_PASS).encode()).decode()
    req.add_header("Authorization", "Basic " + tok)
    data = None
    if body is not None:
        req.add_header("Content-Type", "application/json")
        data = json.dumps(body).encode()
    with urllib.request.urlopen(req, data=data, timeout=timeout) as r:
        return json.loads(r.read().decode())


class ApiPoller(threading.Thread):
    """Polls hostd every API_INTERVAL seconds.

    - Computes per-volume read/write sector deltas vs the previous sample and
      accumulates them into vol_hour rows (hourly traffic per data store).
    - Snapshots wallet / revenue / consensus / alerts state into meta.api_state
      and appends an hourly state row (wallet + earned revenue history).
    """

    def __init__(self):
        super().__init__(daemon=True)
        self.prev_vol = {}      # volume_id -> [reads, writes, fr, fw]
        self._last_err_log = 0.0
        self._wake = threading.Event()
        self._rate_next = 0.0   # earliest time.time() a rate re-fetch may run
        self._rate = None       # last known SC->USD rate (None = never fetched)
        self._rate_ts = ""
        self._rate_src = ""
        self._contracts_next = 0.0   # earliest time a contracts-exp poll may run
        self._contracts_exp = None   # last contracts-exp payload (carried
        #                           between polls so the snapshot never
        #                           loses the histogram between refreshes)
        self._renters = None         # last per-renter rollup (carried between
        #                           contracts polls like _contracts_exp)
        self._renter_rows = []       # pending renter_ts snapshot rows to write
        self._cs = None              # last full contract list (for attach_neg_ips)
        self._load_rate()

    def _load_rate(self):
        """Load the last-known SC/USD rate from the meta table so USD display
        works immediately after an agent restart, before the first fetch."""
        try:
            db = sqlite3.connect(DB_PATH, timeout=30)
            row = db.execute(
                "SELECT value FROM meta WHERE key='sc_usd_rate'").fetchone()
            db.close()
            if row:
                rec = json.loads(row[0])
                rate = float(rec.get("rate") or 0)
                if rate > 0:
                    self._rate = rate
                    self._rate_ts = rec.get("ts", "")
                    self._rate_src = rec.get("source", "")
        except Exception:
            pass

    def refresh_rate(self):
        """Fetch the SC/USD rate, at most once per RATE_INTERVAL seconds.
        Keeps the last-known rate on failure (USD values just go stale)."""
        now = time.time()
        if now < self._rate_next:
            return
        self._rate_next = now + RATE_INTERVAL
        for name, url, pick in SC_USD_SOURCES:
            try:
                with urllib.request.urlopen(url, timeout=8) as r:
                    rate = pick(json.loads(r.read().decode()))
                if rate and rate > 0:
                    self._rate = rate
                    self._rate_ts = datetime.now(timezone.utc).strftime(
                        "%Y-%m-%dT%H:%M:%SZ")
                    self._rate_src = name
                    db = sqlite3.connect(DB_PATH, timeout=30)
                    db.execute(
                        "INSERT INTO meta(key, value) VALUES('sc_usd_rate', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (json.dumps({"rate": rate, "ts": self._rate_ts,
                                     "source": name}),))
                    db.commit()
                    db.close()
                    return
            except Exception:
                continue
        self.log("SC/USD rate fetch failed on all sources")

    def wake(self):
        """Kick the poller now (used after an alert dismiss for a fast refresh)."""
        self._wake.set()

    def log(self, msg):
        now = time.time()
        if now - self._last_err_log > 900:
            self._last_err_log = now
            print("[siastats/api] %s" % msg, flush=True)

    def run(self):
        if not API_PASS:
            return
        time.sleep(5)
        while True:
            try:
                self.poll_once()
            except Exception as e:
                self.log("poll failed: %r" % e)
            self._wake.wait(API_INTERVAL)
            self._wake.clear()

    def build_contracts_exp(self, tip_height, cs):
        """Per-day contract-expiration histogram from the full contract list.

        Buckets ACTIVE contracts by estimated expiration DAY. Heights are
        mapped to dates with a 10-min block approximation anchored at the
        live tip and re-anchored on every refresh, so the estimate
        self-corrects (observed drift stays well under a day).

        Renewal status: `renewedFrom` set on an active contract means it
        is the successor of a previous contract — the renter has renewed
        at least once already ("renewal chain"). Zero means "first term"; a
        future renewal is not knowable host-side until it happens.
        """
        if not tip_height:
            return None
        cs = cs or []
        now_dt = datetime.now(timezone.utc)
        days = {}
        active_tb = chain_tb = 0.0
        active_col = active_rev = 0.0
        active_n = chain_n = 0
        for c in cs:
            if c.get("status") != "active":
                continue
            size = float(c.get("filesize") or 0)
            height = int(c.get("expirationHeight") or 0)
            chain = bool((c.get("renewedFrom") or "").strip("0"))
            # money side: usage.collateral IS the at-risk collateral —
            # consensus RiskedCollateral() == totalCollateral -
            # missedHostValue == usage.collateral (verified against live
            # contract data + coreutils source 12-24). Revenue earned on
            # the contract so far = rpc + storage + ingress + egress usage.
            usage = c.get("usage") or {}
            col = _sc(usage.get("collateral", 0))
            rev = (_sc(usage.get("rpc", 0)) + _sc(usage.get("storage", 0))
                   + _sc(usage.get("ingress", 0)) + _sc(usage.get("egress", 0)))
            active_n += 1
            active_tb += size / 1e12
            active_col += col
            active_rev += rev
            if chain:
                chain_n += 1
                chain_tb += size / 1e12
            day = (now_dt + timedelta(
                seconds=(height - tip_height) * BLOCK_SECONDS)
            ).strftime("%Y-%m-%d")
            b = days.get(day)
            if b is None:
                b = days[day] = {"tb": 0.0, "tb_r": 0.0, "n": 0, "rn": 0,
                                 "col": 0.0, "rev": 0.0}
            b["tb"] += size / 1e12
            b["n"] += 1
            b["col"] += col
            b["rev"] += rev
            if chain:
                b["rn"] += 1
                b["tb_r"] += size / 1e12
        out = {
            "ts": now_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "tip_height": tip_height,
            "active_tb": round(active_tb, 2),
            "active_n": active_n,
            "chain_n": chain_n,
            "first_n": active_n - chain_n,
            "renew_chain_tb": round(chain_tb, 2),
            "active_col": round(active_col, 2),
            "active_rev": round(active_rev, 2),
            "days": [
                {"day": d, "tb": round(v["tb"], 3), "tb_r": round(v["tb_r"], 3),
                 "n": v["n"], "rn": v["rn"],
                 "col": round(v["col"], 3), "rev": round(v["rev"], 3)}
                for d, v in sorted(days.items())
            ],
        }
        # 7/30-day rollups keyed off the same day strings
        for span, tag in ((7, "next7"), (30, "next30")):
            cut = (now_dt + timedelta(days=span)).strftime("%Y-%m-%d")
            tb = n = 0
            col = rev = 0.0
            for d, v in days.items():
                if d < cut:
                    tb += v["tb"]
                    n += v["n"]
                    col += v["col"]
                    rev += v["rev"]
            out[tag + "_tb"] = round(tb, 2)
            out[tag + "_n"] = n
            out[tag + "_col"] = round(col, 2)
            out[tag + "_rev"] = round(rev, 2)
        return out

    def build_renters(self, cs):
        """Per-renter rollup from the full contract list, grouped by the
        TOP-LEVEL renterPublicKey (there is NO nested `renter` object —
        extracting `.renter.publicKey` buckets every contract into one
        renter and fakes 100% concentration). Active contracts only;
        `filesize` is stored bytes; usage.ingress/egress are SC REVENUE
        in hastings, not byte counts.

        Also returns cumulative per-renter snapshot rows for renter_ts —
        stored bytes and usage move on every revision, so consecutive
        snapshots give per-renter upload/download deltas for the IP
        attribution join in attach_renter_ips()."""
        per = {}
        for c in cs:
            if c.get("status") != "active":
                continue
            rk = (c.get("renterPublicKey") or "?").strip()
            size = int(float(c.get("filesize") or 0))
            usage = c.get("usage") or {}
            ing = int(usage.get("ingress") or 0)
            egr = int(usage.get("egress") or 0)
            d = per.get(rk)
            if d is None:
                d = per[rk] = {"n": 0, "bytes": 0, "ing": 0, "egr": 0,
                               "rev": 0.0, "col": 0.0, "addr": ""}
            if not d["addr"]:
                # renter-controlled siacoin address (contract refund output)
                # — verified ONE stable address per wallet across all
                # contracts and renewal chains
                d["addr"] = ((c.get("renterOutput") or {}).get("address")) or ""
            d["n"] += 1
            d["bytes"] += size
            d["ing"] += ing
            d["egr"] += egr
            d["rev"] += (_sc(usage.get("rpc", 0)) + _sc(usage.get("storage", 0))
                         + _sc(ing) + _sc(egr))
            d["col"] += _sc(usage.get("collateral", 0))
        if not per:
            return [], None
        minute = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M")
        rows = []
        lst = []
        total_tb = sum(d["bytes"] for d in per.values()) / 1e12
        for rk, d in sorted(per.items(), key=lambda kv: -kv[1]["bytes"]):
            tail = rk.split(":")[-1]
            rows.append((minute, rk, d["n"], str(d["bytes"]),
                         str(d["ing"]), str(d["egr"])))
            lst.append({
                "key": rk,
                "short": (tail[:6] + "\u2026" + tail[-4:]) if len(tail) > 12 else rk,
                "n": d["n"],
                "tb": round(d["bytes"] / 1e12, 3),
                "share": (round(100.0 * (d["bytes"] / 1e12) / total_tb, 1)
                           if total_tb else 0),
                "ingress_sc": round(_sc(d["ing"]), 2),
                "egress_sc": round(_sc(d["egr"]), 2),
                "rev_sc": round(d["rev"], 2),
                "col_sc": round(d["col"], 2),
                "addr": d["addr"],
            })
        payload = {"ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                   "window_h": RENTER_WINDOW_MIN // 60, "list": lst}
        return rows, payload

    def attach_renter_ips(self, cur, renters):
        """Attribute an IP to each renter by time-joining the renter_ts
        cumulative snapshots against peer_min per-IP minute RPC counts.
        hostd logs carry NO renter identity (no contractID/renterPublicKey
        on RPC lines — verified), so the relation is DERIVED: a renter's
        stored bytes step up as its writer gateway issues WriteSector/
        AppendSectors RPCs, and its egress revenue steps up as its read
        gateways issue ReadSector RPCs. Correlating the 5-minute-bucket
        delta series picks the co-moving IP. Deltas are clamped at >= 0
        (a contract leaving 'active' drops the cumulative — churn noise,
        not traffic). Correlation below 0.3, or a degenerate multi-
        candidate series, gets NO assignment — attribution is never
        guessed."""
        cut = utc_minute_str(RENTER_WINDOW_MIN)
        snaps = {}
        for minute, rk, sb, egr in cur.execute(
                "SELECT minute, rkey, stored_bytes, egress FROM renter_ts "
                "WHERE minute >= ? ORDER BY minute", (cut,)):
            snaps.setdefault(rk, []).append((minute, int(sb), int(egr)))
        pw = {}    # peer -> {bucket: writes}
        prd = {}   # peer -> {bucket: reads}
        for minute, peer, reads, writes in cur.execute(
                "SELECT minute, peer, reads, writes FROM peer_min "
                "WHERE minute >= ?", (cut,)):
            b = bucket5(minute)
            pw.setdefault(peer, {}).setdefault(b, 0)
            pw[peer][b] += writes
            prd.setdefault(peer, {}).setdefault(b, 0)
            prd[peer][b] += reads
        for r in renters.get("list") or []:
            s = snaps.get(r["key"]) or []
            wd = {}   # bucket -> stored-bytes delta (upload signal)
            ed = {}   # bucket -> egress SC delta (download signal)
            for i in range(1, len(s)):
                b = bucket5(s[i][0])
                wd[b] = wd.get(b, 0) + max(0, s[i][1] - s[i - 1][1])
                ed[b] = ed.get(b, 0) + max(0, s[i][2] - s[i - 1][2])
            r["up_gb_win"] = round(sum(wd.values()) / 1e9, 1)
            r["write_ip"] = self._best_ip(wd, pw, "writes")
            r["read_ip"] = self._best_ip(ed, prd, "reads")
        # Shared-gateway flag: big operators run pooled gateways, so one
        # IP can legitimately carry traffic for SEVERAL renter wallets.
        # Flag it so the panel reads as 'shared gateway', not as an
        # attribution contradiction.
        by_ip = {}
        for rr in renters.get("list") or []:
            for kind in ("write_ip", "read_ip"):
                e = rr.get(kind)
                if e and e.get("ip"):
                    by_ip.setdefault(e["ip"], []).append((rr["key"], e))
        for lst in by_ip.values():
            if len({k for k, _ in lst}) > 1:
                for _, e in lst:
                    e["shared"] = True

    @staticmethod
    def _best_ip(deltas, per_ip, kind):
        """Best-matching peer for a renter delta series, or None.
        A single candidate with a zero-variance (constant) series is
        still assigned (marked corr=null downstream as 'sole candidate');
        with multiple candidates a degenerate series is unattributable.
        Candidates below MIN_ATTR_RPC window RPCs are not evidence at
        all: a one-burst gateway that happens to land in the renter's
        single delta bucket scores a spuriously high correlation and the
        attribution churns between refreshes (seen live: a 1-RPC write
        winning 'corr 0.88' over gateways carrying thousands of RPCs)."""
        total = sum(deltas.values())
        if not deltas or total <= 0:
            return None
        cands = {p: ser for p, ser in per_ip.items()
                 if sum(ser.values()) >= MIN_ATTR_RPC}
        if not cands:
            return None
        buckets = sorted(deltas)
        best = None
        best_corr = None
        for p, ser in cands.items():
            corr = _pearson([deltas[b] for b in buckets],
                            [ser.get(b, 0) for b in buckets])
            if corr is not None and (best_corr is None or corr > best_corr):
                best, best_corr = p, corr
        if best is None:
            if len(cands) == 1:
                best = next(iter(cands))
                best_corr = None
            else:
                return None
        elif best_corr < 0.3:
            return None
        return {"ip": best,
                "corr": None if best_corr is None else round(best_corr, 2),
                kind: sum(cands[best].values())}

    def attach_neg_ips(self, cur, renters, cs, tip_h, tip_ts):
        """Direct gateway-to-wallet anchor, no correlation: lifecycle RPCs
        (FormContract / RenewContract / RefreshPartial) are signed by the
        renter's KEY and hostd logs their peerAddress — match each event
        to the contract whose negotiationHeight is closest in time.
        Height-to-clock mapping anchors on the TIP BLOCK's own timestamp
        (prevTimestamps[-1]) because Sia block timestamps lag wall clock
        2-4h (median-of-11) — expect hours of slack. A match records only
        when the runner-up contract is NEG_GAP_S further away (never
        guessed)."""
        NEG_TOL_S = 8 * 3600
        NEG_GAP_S = 8 * 3600
        if not cs or not tip_h or not tip_ts:
            return
        ct = []
        for c in cs:
            nh = c.get("negotiationHeight")
            rk = (c.get("renterPublicKey") or "?").strip()
            if nh and rk != "?":
                ct.append((tip_ts - (tip_h - nh) * 600.0, rk))
        if not ct:
            return
        agg = {}
        for ts, rpc, peer in cur.execute(
                "SELECT ts, rpc, peer FROM life_events "
                "WHERE rpc IN ('FormContract', 'RenewContract')"):
            # RefreshPartial revises an EXISTING contract — it is not a
            # negotiation and cannot be tied to a negotiationHeight; it
            # stays stored in life_events but is never matched
            try:
                et = datetime.strptime(ts, "%Y-%m-%dT%H:%M:%SZ") \
                    .replace(tzinfo=timezone.utc).timestamp()
            except Exception:
                continue
            ds = sorted((abs(et - t), rk) for t, rk in ct)
            if ds[0][0] > NEG_TOL_S:
                continue
            if len(ds) > 1 and ds[1][0] < ds[0][0] + NEG_GAP_S:
                continue  # ambiguous — never guess
            d = agg.setdefault(ds[0][1], {})
            d[peer or "?"] = d.get(peer or "?", 0) + 1
        for r in renters.get("list") or []:
            a = agg.get(r["key"])
            if a:
                r["neg_ips"] = [{"ip": ip, "n": n} for ip, n in
                                sorted(a.items(), key=lambda kv: -kv[1])[:3]]

    def poll_once(self):
        hour = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H")
        out = {"ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}

        self.refresh_rate()
        out["sc_usd"] = self._rate
        out["sc_usd_ts"] = self._rate_ts
        out["sc_usd_src"] = self._rate_src

        wallet = api_call("/wallet")
        metrics = api_call("/metrics")
        state = api_call("/state")
        tip = api_call("/consensus/tipstate")
        itip = api_call("/index/tip")
        alerts = api_call("/alerts")
        peers = api_call("/syncer/peers")
        settings = api_call("/settings")
        volumes = api_call("/volumes")

        out["wallet_sc"] = round(_sc(wallet.get("spendable")), 2)
        out["immature_sc"] = round(_sc(wallet.get("immature")), 2)
        out["unconfirmed_sc"] = round(_sc(wallet.get("unconfirmed")), 2)
        out["address"] = wallet.get("address", "")

        rev = metrics.get("revenue", {})
        earned = rev.get("earned", {})
        potential = rev.get("potential", {})
        out["earned"] = {k: round(_sc(earned.get(k, 0)), 2)
                         for k in ("rpc", "storage", "ingress", "egress")}
        out["earned"]["total"] = round(sum(out["earned"].values()), 2)
        out["potential"] = {k: round(_sc(potential.get(k, 0)), 2)
                             for k in ("rpc", "storage", "ingress", "egress")}
        out["potential"]["total"] = round(sum(out["potential"].values()), 2)
        out["accounts"] = {
            "active": metrics.get("accounts", {}).get("active", 0),
            "balance_sc": round(_sc(metrics.get("accounts", {}).get("balance", 0)), 2),
        }
        out["version"] = state.get("version", "?")
        out["uptime_since"] = state.get("startTime", "")
        out["height"] = tip.get("index", {}).get("height", 0)
        out["index_height"] = itip.get("height", 0)
        out["synced"] = out["height"] > 0 and out["height"] == out["index_height"]
        out["announced_height"] = (state.get("lastAnnouncement") or {}).get("index", {}).get("height", 0)
        out["syncer_peers"] = len(peers) if isinstance(peers, list) else 0
        out["accepting"] = settings.get("acceptingContracts", None)
        out["net_address"] = settings.get("netAddress", "")
        out["alerts"] = [
            {"severity": a.get("severity", "?"), "message": a.get("message", "?"),
             "timestamp": a.get("timestamp", ""), "id": a.get("id", "")}
            for a in alerts] if isinstance(alerts, list) else []

        vol_rows = []
        vol_snapshot = []
        for v in volumes:
            vid = v.get("id")
            reads = v.get("successfulReads", 0) or 0
            writes = v.get("successfulWrites", 0) or 0
            fr = v.get("failedReads", 0) or 0
            fw = v.get("failedWrites", 0) or 0
            prev = self.prev_vol.get(vid)
            if prev is not None:
                def d(cur, old):
                    # hostd restart resets counters to 0; if the counter went
                    # backwards, treat the current value as traffic since
                    # the restart instead of dropping it with max(0, ...)
                    return cur - old if cur >= old else cur
                vol_rows.append((hour, vid, v.get("localPath", str(vid)),
                                 d(reads, prev[0]), d(writes, prev[1]),
                                 d(fr, prev[2]), d(fw, prev[3]),
                                 v.get("usedSectors", 0) or 0,
                                 v.get("totalSectors", 0) or 0))
                if reads < prev[0] or writes < prev[1] or fr < prev[2] or fw < prev[3]:
                    self.log("volume %s counters reset (hostd restart?)" % vid)
            self.prev_vol[vid] = (reads, writes, fr, fw)
            used = v.get("usedSectors", 0) or 0
            total = v.get("totalSectors", 0) or 0
            vol_snapshot.append({
                "id": vid, "path": v.get("localPath", ""),
                "used": used, "total": total,
                "pct": round(100.0 * used / total, 1) if total else 0,
                "failed_reads": fr, "failed_writes": fw,
                "successful_reads": reads, "successful_writes": writes,
                "status": v.get("status", "?"),
            })
        out["volumes"] = vol_snapshot

        # v2 contract counts by state — one cheap count query per state
        try:
            cts = {}
            for st in ("pending", "rejected", "active",
                       "renewed", "successful", "failed"):
                r = api_call("/v2/contracts", body={"statuses": [st], "limit": 1})
                cts[st] = int(r.get("count", 0))
            cts["total"] = int(
                api_call("/v2/contracts", body={"limit": 1}).get("count", 0))
            out["contracts"] = cts
        except Exception as e:
            self.log("contract counts poll failed: %s" % e)

        # contract expiration histogram — one full-list fetch per
        # CONTRACTS_INTERVAL; the last payload is carried forward between
        # refreshes (contract churn is slow, so a stale-by-minutes view is
        # fine and the snapshot never loses the histogram)
        now_t = time.time()
        if now_t >= self._contracts_next:
            self._contracts_next = now_t + CONTRACTS_INTERVAL
            try:
                # one full-list fetch feeds BOTH the expiration histogram
                # and the per-renter rollup
                # the API silently caps a page at 100 rows — page with
                # limit/offset or the newest renewals are invisible to the
                # rollup (the fleet crossed 100 contracts on 1-2)
                cs, _off = [], 0
                while True:
                    page = api_call("/v2/contracts",
                                    body={"limit": 100, "offset": _off},
                                    timeout=30).get("contracts") or []
                    cs += page
                    if len(page) < 100 or _off >= 10000:
                        break
                    _off += 100
                self._cs = cs
                exp = self.build_contracts_exp(out.get("height", 0), cs)
                if exp is not None:
                    self._contracts_exp = exp
                rows, rollup = self.build_renters(cs)
                if rollup is not None:
                    self._renters = rollup
                    self._renter_rows = rows
            except Exception as e:
                self.log("contract poll failed: %s" % e)
        if self._contracts_exp is not None:
            out["contracts_exp"] = self._contracts_exp
        if self._renters is not None:
            out["renters"] = self._renters

        db = sqlite3.connect(DB_PATH, timeout=30)
        # Same transaction hygiene as the tailer flush: ROLLBACK on any
        # failure so this connection can never sit inside an open
        # transaction holding the WAL write lock (that lock is what
        # starved the tailer's flush on 2027-01-02 and wedged Sia-2).
        try:
            cur = db.cursor()
            cur.execute("BEGIN")
            cur.executemany(
                "INSERT INTO vol_hour(hour, volume_id, path, reads, writes, "
                "failed_reads, failed_writes, used_sectors, total_sectors) "
                "VALUES(?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(hour, volume_id) DO UPDATE SET "
                "reads=reads+excluded.reads, writes=writes+excluded.writes, "
                "failed_reads=failed_reads+excluded.failed_reads, "
                "failed_writes=failed_writes+excluded.failed_writes, "
                "path=excluded.path, used_sectors=excluded.used_sectors, "
                "total_sectors=excluded.total_sectors",
                vol_rows)
            cur.execute(
                "INSERT INTO state_hour(hour, wallet, immature, unconfirmed, "
                "earned_rpc, earned_storage, earned_ingress, earned_egress, "
                "accounts_active, accounts_balance, height, peers) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?,?) "
                "ON CONFLICT(hour) DO UPDATE SET wallet=excluded.wallet, "
                "immature=excluded.immature, unconfirmed=excluded.unconfirmed, "
                "earned_rpc=excluded.earned_rpc, earned_storage=excluded.earned_storage, "
                "earned_ingress=excluded.earned_ingress, earned_egress=excluded.earned_egress, "
                "accounts_active=excluded.accounts_active, "
                "accounts_balance=excluded.accounts_balance, "
                "height=excluded.height, peers=excluded.peers",
                (hour,
                 str(wallet.get("spendable", "0")), str(wallet.get("immature", "0")),
                 str(wallet.get("unconfirmed", "0")),
                 str(earned.get("rpc", "0")), str(earned.get("storage", "0")),
                 str(earned.get("ingress", "0")), str(earned.get("egress", "0")),
                 out["accounts"]["active"], str(metrics.get("accounts", {}).get("balance", "0")),
                 out["height"], out["syncer_peers"]))
            # per-renter cumulative snapshots — upsert the latest cumulative
            # value per (minute, renter) and trim beyond the retention window
            if self._renter_rows:
                cur.executemany(
                    "INSERT INTO renter_ts(minute, rkey, contracts, "
                    "stored_bytes, ingress, egress) VALUES(?,?,?,?,?,?) "
                    "ON CONFLICT(minute, rkey) DO UPDATE SET "
                    "contracts=excluded.contracts, "
                    "stored_bytes=excluded.stored_bytes, "
                    "ingress=excluded.ingress, egress=excluded.egress",
                    self._renter_rows)
                cur.execute("DELETE FROM renter_ts WHERE minute < ?",
                            (utc_minute_str(RENTER_KEEP_MIN),))
                self._renter_rows = []
            # renter<->IP attribution — computed BEFORE the snapshot is
            # serialized; SELECTs on this connection see the uncommitted
            # renter_ts rows just written above, so a fresh deploy attributes
            # on its very first poll
            if self._renters is not None:
                try:
                    self.attach_renter_ips(cur, self._renters)
                except Exception as e:
                    self.log("renter IP attribution failed: %r" % e)
                try:
                    pt = (tip or {}).get("prevTimestamps") or []
                    tip_ts = datetime.strptime(pt[-1], "%Y-%m-%dT%H:%M:%SZ") \
                        .replace(tzinfo=timezone.utc).timestamp() if pt else None
                    self.attach_neg_ips(cur, self._renters, self._cs,
                                        out.get("height", 0), tip_ts)
                except Exception as e:
                    self.log("signed-negotiation attach failed: %r" % e)
            cur.execute("INSERT INTO meta(key, value) VALUES('api_state', ?) "
                        "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                        (json.dumps(out),))
            cur.execute("COMMIT")
        except Exception as e:
            try:
                db.rollback()
            except Exception:
                pass
            self.log("poller db write failed: %r" % e)
            raise
        finally:
            db.close()

APIPOLLER = ApiPoller()


def fmt_elapsed(v):
    if v is None:
        return "-"
    if v >= 1000:
        return "%.1fs" % (v / 1000.0)
    return "%dms" % round(v * 1000)


LAT_WINDOWS = {"5m": 5, "1h": 60, "6h": 360, "24h": 1440, "48h": 2880}


def build_lat_windows(db):
    """Per-rpc latency histograms for each named window, from lat_min.

    Windows are inclusive of the running minute; positive deltas only
    (utc_minute_str contract: positive = past).
    """
    wins = {}
    for name, minutes in LAT_WINDOWS.items():
        cutoff = utc_minute_str(minutes)
        w = {}
        for r in db.execute(
                "SELECT rpc, bucket, SUM(count) FROM lat_min "
                "WHERE minute >= ? GROUP BY rpc, bucket", (cutoff,)):
            w.setdefault(r[0], [0] * len(LAT_BUCKETS))[r[1]] = r[2]
        wins[name] = w
    return wins


def build_peer_windows(db, limit=50):
    """Top peers (reads/writes/other) for each named window, from peer_min."""
    wins = {}
    for name, minutes in LAT_WINDOWS.items():
        cutoff = utc_minute_str(minutes)
        rows = db.execute(
            "SELECT peer, SUM(reads), SUM(writes), SUM(other) FROM peer_min "
            "WHERE minute >= ? GROUP BY peer "
            "ORDER BY (SUM(reads)+SUM(writes)+SUM(other)) DESC LIMIT ?",
            (cutoff, limit)).fetchall()
        wins[name] = [{"peer": r[0], "reads": r[1], "writes": r[2],
                      "other": r[3]} for r in rows]
    return wins


def build_summary():
    db = sqlite3.connect(DB_PATH, timeout=30)
    db.row_factory = sqlite3.Row
    out = {"now": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}

    meta = {r["key"]: r["value"] for r in db.execute("SELECT key, value FROM meta")}
    out["meta"] = meta
    total = meta.get("lines_total", "0")
    out["status"] = {
        "backlog_active": meta.get("backlog_active", "0") == "1",
        "backlog_total": int(meta.get("backlog_total", "0") or 0),
        "backlog_done": int(meta.get("backlog_done", "0") or 0),
        "rate_lps": meta.get("rate_lps", "0"),
        "lines_total": total,
        "bad_lines": meta.get("bad_lines", "0"),
        "rotations": meta.get("rotations", "0"),
        "last_line_ts": meta.get("last_line_ts", ""),
        "monitor_uptime": meta.get("monitor_uptime", "0"),
    }
    out["hostd"] = {
        "version": meta.get("hostd_version", "?"),
        "latest": meta.get("latest_version", ""),
        "network": meta.get("network", "?"),
        "restarts": meta.get("restarts", "0"),
        "node_started_at": meta.get("node_started_at", ""),
    }

    out["rpc"] = [
        {"rpc": r["rpc"], "count": r["count"],
         "avg": (r["esum"] / r["count"]) if r["count"] else 0,
         "max": r["emax"]}
        for r in db.execute("SELECT rpc, count, esum, emax FROM rpc_tot ORDER BY count DESC")]

    out["peers"] = [
        dict(r) for r in db.execute(
            "SELECT peer, reads, writes, other, first_seen, last_seen FROM peers "
            "ORDER BY (reads + writes + other) DESC LIMIT 50")]
    out["peer_win"] = build_peer_windows(db)

    # hourly series (48h)
    cutoff = utc_hour_str(48)
    hours = {}
    for r in db.execute(
            "SELECT hour, rpc, SUM(count) AS c, SUM(esum) AS s FROM rpc "
            "WHERE hour >= ? GROUP BY hour, rpc", (cutoff,)):
        h = hours.setdefault(r["hour"], {"reads": 0, "writes": 0, "other": 0,
                                         "r_lat_sum": 0.0, "w_lat_sum": 0.0})
        if r["rpc"] in READ_RPCS:
            h["reads"] += r["c"]
            h["r_lat_sum"] += r["s"]
        elif r["rpc"] in WRITE_RPCS:
            h["writes"] += r["c"]
            h["w_lat_sum"] += r["s"]
        else:
            h["other"] += r["c"]
    series = []
    for h in sorted(hours):
        d = hours[h]
        series.append({
            "hour": h, "reads": d["reads"], "writes": d["writes"], "other": d["other"],
            "read_avg_ms": round(d["r_lat_sum"] * 1000 / d["reads"], 1) if d["reads"] else None,
            "write_avg_ms": round(d["w_lat_sum"] * 1000 / d["writes"], 1) if d["writes"] else None,
        })
    out["hourly"] = series

    # RHP4 transport mix: RPC successes per transport, daily grain, full
    # history (up to the 1-year hourly-aggregate retention window)
    daily = {}
    for r in db.execute(
            "SELECT substr(hour, 1, 10) AS day, logger, SUM(count) AS c "
            "FROM xport_hour GROUP BY day, logger ORDER BY day"):
        d = daily.setdefault(r["day"], {"quic": 0, "siamux": 0, "other": 0})
        if r["logger"].endswith(".quic"):
            d["quic"] += r["c"]
        elif r["logger"].endswith(".siamux"):
            d["siamux"] += r["c"]
        else:
            d["other"] += r["c"]
    xser = []
    for day in sorted(daily):
        d = daily[day]
        tot = d["quic"] + d["siamux"] + d["other"]
        xser.append({"day": day, "quic": d["quic"], "siamux": d["siamux"],
                     "other": d["other"],
                     "quic_pct": round(100.0 * d["quic"] / tot, 1) if tot else 0})
    out["xport"] = {"daily": xser}

    # latency histograms per rpc
    lat = {}
    for r in db.execute("SELECT rpc, bucket, count FROM lat"):
        lat.setdefault(r["rpc"], [0] * len(LAT_BUCKETS))[r["bucket"]] = r["count"]
    out["lat"] = {k: v for k, v in lat.items()}
    out["lat_buckets"] = ["<50ms", "<100ms", "<250ms", "<500ms", "<1s", "<2s", "<5s", "<10s", "10s+"]
    out["lat_win"] = build_lat_windows(db)

    # non-RPC events
    out["events"] = [
        {"level": r["level"], "logger": r["logger"], "msg": r["msg"],
         "count": r["count"], "last_seen": r["last_seen"]}
        for r in db.execute(
            "SELECT level, logger, msg, SUM(count) AS count, MAX(last_seen) AS last_seen "
            "FROM events GROUP BY level, logger, msg ORDER BY count DESC LIMIT 60")]

    day_cut = utc_hour_str(24)
    out["levels_24h"] = {
        r["level"]: r["count"] for r in db.execute(
            "SELECT level, SUM(count) AS count FROM events "
            "WHERE hour >= ? AND level IN ('error','warn') GROUP BY level", (day_cut,))}

    out["notable"] = [
        {"id": r["id"], "ts": r["ts"], "level": r["level"], "logger": r["logger"],
         "msg": r["msg"], "detail": r["detail"]}
        for r in db.execute(
            "SELECT id, ts, level, logger, msg, detail FROM notable ORDER BY id DESC LIMIT 50")]

    # hostd API state + per-volume traffic + wallet/revenue history
    raw = meta.get("api_state")
    try:
        out["api"] = json.loads(raw) if raw else None
    except Exception:
        out["api"] = None
    vh_cut = utc_hour_str(48)
    # Only report data stores that still exist. hostd REUSES volume ids once a
    # volume is deleted, so match on (id, path) pairs from the live snapshot —
    # filtering on id alone would let a deleted volume's rows ride in under the
    # new volume that inherited its id. If the API snapshot is unavailable
    # (poller down), fall back to showing everything rather than nothing.
    live_vp = None
    if out["api"] and isinstance(out["api"].get("volumes"), list):
        live_vp = {(v.get("id"), v.get("path")) for v in out["api"]["volumes"]}
    out["vol_hourly"] = [
        {"hour": r["hour"], "volume_id": r["volume_id"], "path": r["path"],
         "reads": r["reads"], "writes": r["writes"],
         "failed_reads": r["failed_reads"], "failed_writes": r["failed_writes"],
         "used_sectors": r["used_sectors"], "total_sectors": r["total_sectors"]}
        for r in db.execute(
            "SELECT hour, volume_id, path, reads, writes, failed_reads, "
            "failed_writes, used_sectors, total_sectors FROM vol_hour "
            "WHERE hour >= ? ORDER BY hour, volume_id", (vh_cut,))
        if live_vp is None or (r["volume_id"], r["path"]) in live_vp]
    out["state_history"] = [
        {"hour": r["hour"], "wallet_sc": round(_sc(r["wallet"]), 2),
         "immature_sc": round(_sc(r["immature"]), 2),
         "earned_total_sc": round(_sc(r["earned_rpc"]) + _sc(r["earned_storage"])
                                   + _sc(r["earned_ingress"]) + _sc(r["earned_egress"]), 2),
         "height": r["height"], "peers": r["peers"]}
        for r in db.execute(
            "SELECT hour, wallet, immature, earned_rpc, earned_storage, "
            "earned_ingress, earned_egress, height, peers FROM state_hour "
            "WHERE hour >= ? ORDER BY hour", (vh_cut,))]

    db.close()
    return out


PAGE_PATH = os.environ.get(
    "SIASTATS_PAGE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "page.html"))
try:
    with open(PAGE_PATH) as _f:
        PAGE = _f.read()
except Exception as _e:
    PAGE = "<html><body>page.html missing: %s</body></html>" % _e


def dismiss_alerts(ids):
    """Forward alert dismissals to hostd. ids = list of hex Hash256 strings."""
    req = urllib.request.Request(API_URL + "/alerts/dismiss",
                                 data=json.dumps(ids).encode(), method="POST")
    tok = base64.b64encode((":" + API_PASS).encode()).decode()
    req.add_header("Authorization", "Basic " + tok)
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=10) as r:
        r.read()
    return True


class Handler(BaseHTTPRequestHandler):
    def _json(self, obj, code=200):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path == "/api/notable/dismiss":
            try:
                length = int(self.headers.get("Content-Length", 0))
                req = json.loads(self.rfile.read(length) or b"{}")
                db = sqlite3.connect(DB_PATH, timeout=30)
                cur = db.cursor()
                if isinstance(req, dict) and req.get("all"):
                    cur.execute("DELETE FROM notable")
                    n = cur.rowcount
                elif (isinstance(req, dict) and isinstance(req.get("ids"), list)
                      and req["ids"] and len(req["ids"]) <= 100
                      and all(isinstance(i, int) for i in req["ids"])):
                    cur.executemany("DELETE FROM notable WHERE id=?",
                                    [(i,) for i in req["ids"]])
                    n = len(req["ids"])
                else:
                    raise ValueError("body must be {\"all\":true} or {\"ids\":[...]}")
                db.commit()
                db.close()
            except Exception as e:
                self._json({"error": repr(e)}, 400)
                return
            self._json({"ok": True, "dismissed": n})
        elif self.path == "/api/events/dismiss":
            try:
                length = int(self.headers.get("Content-Length", 0))
                req = json.loads(self.rfile.read(length) or b"{}")
                db = sqlite3.connect(DB_PATH, timeout=30)
                cur = db.cursor()
                if isinstance(req, dict) and req.get("all"):
                    cur.execute("DELETE FROM events")
                    n = cur.rowcount
                elif (isinstance(req, dict) and isinstance(req.get("ids"), list)
                      and req["ids"] and len(req["ids"]) <= 100
                      and all(isinstance(i, dict)
                              and isinstance(i.get("level"), str)
                              and isinstance(i.get("logger"), str)
                              and isinstance(i.get("msg"), str)
                              and all(len(i[k]) <= 200 for k in ("level", "logger", "msg"))
                              for i in req["ids"])):
                    cur.executemany(
                        "DELETE FROM events WHERE level=? AND logger=? AND msg=?",
                        [(i["level"], i["logger"], i["msg"]) for i in req["ids"]])
                    n = len(req["ids"])
                else:
                    raise ValueError('body must be {"all":true} or '
                                     '{"ids":[{"level":..,"logger":..,"msg":..}]}')
                db.commit()
                db.close()
            except Exception as e:
                self._json({"error": repr(e)}, 400)
                return
            self._json({"ok": True, "dismissed": n})
        elif self.path == "/api/alerts/dismiss":
            try:
                length = int(self.headers.get("Content-Length", 0))
                ids = json.loads(self.rfile.read(length) or b"[]")
                ok_ids = (isinstance(ids, list) and 0 < len(ids) <= 100
                          and all(isinstance(x, str) and len(x) <= 64
                                  and all(c in "0123456789abcdef" for c in x.lower())
                                  for x in ids))
                if not ok_ids:
                    raise ValueError("bad ids")
                dismiss_alerts(ids)
            except urllib.error.HTTPError as e:
                self._json({"error": "hostd returned %s" % e.code}, 502)
                return
            except Exception as e:
                self._json({"error": repr(e)}, 400)
                return
            APIPOLLER.wake()
            self._json({"ok": True, "dismissed": len(ids)})
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def do_GET(self):
        if self.path == "/" or self.path == "/index.html":
            body = PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Cache-Control", "no-store, must-revalidate")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/api/summary":
            try:
                body = json.dumps(build_summary()).encode()
            except Exception as e:
                body = json.dumps({"error": repr(e)}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        elif self.path == "/healthz":
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")
        elif self.path == "/favicon.ico":
            self.send_response(204)
            self.end_headers()
        else:
            self.send_response(404)
            self.send_header("Content-Length", "0")
            self.end_headers()

    def log_message(self, fmt, *args):
        pass


def main():
    if not LOG_PATH:
        print("[siastats] SIASTATS_LOG is required: point it at hostd's log file "
              "(JSON lines, e.g. /path/to/hostd-data/hostd.log)", flush=True)
        sys.exit(1)
    if not API_PASS:
        print("[siastats] SIASTATS_API_PASS not set - hostd API state disabled "
              "(wallet, volumes, revenue, alerts unavailable)", flush=True)
    TAILER.start()
    APIPOLLER.start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    print("[siastats] dashboard on http://0.0.0.0:%d/  log=%s" % (PORT, LOG_PATH), flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
