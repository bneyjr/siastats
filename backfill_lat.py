#!/usr/bin/env python3
"""One-off backfill for lat_min + peer_min (windowed latency histograms and
windowed top-peers) from log history.

Scans rotated log files INCLUDING .gz backups (gzip stream), plus the live
checkpoint file up to the tailer's persisted ckpt_offset (line-aligned), so
the running agent (which resumes exactly at that offset) never double-counts
a single line.

Files whose mtime predates the window cutoff are skipped entirely: a file
last written before the cutoff cannot contain lines inside the window (log
files are chronological).

RUN WHILE siastats IS STOPPED. Idempotent: recomputed counts REPLACE
existing rows, so re-running is safe as long as the agent is stopped.

Env: SIASTATS_LOG (live log path), SIASTATS_DB (stats.db path),
     LAT_BACKFILL_MINUTES (window size to backfill, default 49*60),
     LAT_BACKFILL_CHUNK (read chunk size bytes, default 16MB; tests use small).
"""
import glob
import gzip
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from siastats import LAT_BUCKETS, READ_RPCS, WRITE_RPCS, SCHEMA, utc_minute_str

LOG_PATH = os.environ.get("SIASTATS_LOG", "")
DB_PATH = os.environ.get("SIASTATS_DB", "stats.db")
MINUTES = int(os.environ.get("LAT_BACKFILL_MINUTES", str(49 * 60)))
CHUNK = int(os.environ.get("LAT_BACKFILL_CHUNK", str(16 * 1024 * 1024)))
if not LOG_PATH:
    sys.exit("SIASTATS_LOG is required")
CUTOFF = utc_minute_str(MINUTES)  # ISO minute string; positive = past
CUTOFF_EPOCH = time.time() - MINUTES * 60

db = sqlite3.connect(DB_PATH, timeout=60)
db.executescript(SCHEMA)
db.commit()

row = db.execute("SELECT value FROM meta WHERE key='ckpt_inode'").fetchone()
ck_ino = int(row[0]) if row and row[0] else None
row = db.execute("SELECT value FROM meta WHERE key='ckpt_offset'").fetchone()
ck_off = int(row[0]) if row and row[0] else 0
print("cutoff minute: %s | checkpoint: inode=%s offset=%d" % (CUTOFF, ck_ino, ck_off))

base = os.path.basename(LOG_PATH)
stem = base[:-4] if base.endswith(".log") else base
d = os.path.dirname(LOG_PATH)
# old-style manual rotations match base+"*" (hostd.logold, ...);
# v2.13 lumberjack backups are named hostd-<timestamp>.log[.gz] and need
# their own globs — they do NOT share the live file's prefix
pats = [os.path.join(d, base + "*"),
        os.path.join(d, stem + "-*.log"),
        os.path.join(d, stem + "-*.log.gz")]
candidates = []
seen = set()
for p in pats:
    for c in sorted(glob.glob(p)):
        if c not in seen:
            seen.add(c)
            candidates.append(c)
ckpt_file = None
for c in candidates:
    try:
        if os.stat(c).st_ino == ck_ino:
            ckpt_file = c
            break
    except OSError:
        continue
print("files:", candidates, "| checkpoint file:", ckpt_file)

counts = {}          # (minute, rpc, bucket) -> count
pcounts = {}         # (minute, peer) -> [reads, writes, other]
scanned_lines = 0
t0 = time.time()


def bucket_of(el):
    """Latency bucket index for elapsed seconds — identical to the agent's."""
    for i, edge in enumerate(LAT_BUCKETS):
        if el < edge:
            return i
    return len(LAT_BUCKETS) - 1


def tally(ln):
    """Tally one raw line's latency if it is an in-window RPC success."""
    global scanned_lines
    scanned_lines += 1
    if b'"msg":"RPC success"' not in ln:
        return
    i = ln.find(b'"ts":"')
    if i < 0:
        return
    i += 6
    j = ln.find(b'"', i)
    if j < 0:
        return
    minute = ln[i:j][:16].decode("utf-8", "replace")
    if minute < CUTOFF:
        return
    k = ln.find(b'"rpc":"')
    if k < 0:
        return
    k += 7
    m = ln.find(b'"', k)
    if m < 0:
        return
    rpc = ln[k:m].decode("utf-8", "replace")
    e = ln.find(b'"elapsed":')
    if e < 0:
        el = 0.0  # parity with the agent: missing elapsed counts as 0.0
    else:
        e += 10
        end = ln.find(b",", e)
        end2 = ln.find(b"}", e)
        if end < 0 or (0 <= end2 < end):
            end = end2
        try:
            el = float(ln[e:end])
        except ValueError:
            el = 0.0
    key = (minute, rpc, bucket_of(el))
    counts[key] = counts.get(key, 0) + 1
    # peer-window tally (same classification as the agent's peer buffers).
    # Missing peerAddress -> "?" — parity with the agent's slow path, which
    # also handles quic/WebTransport lines that log no peer address.
    pa = ln.find(b'"peerAddress":"')
    if pa >= 0:
        pa += 15  # len(b'"peerAddress":"') == 15
        pe = ln.find(b'"', pa)
        if pe > pa:
            peer = ln[pa:pe].decode("utf-8", "replace")
            if peer.startswith("["):
                peer = peer[1:peer.find("]")] if "]" in peer else peer
            elif ":" in peer:
                peer = peer.rsplit(":", 1)[0]
        else:
            peer = "?"
    else:
        peer = "?"
    pk = (minute, peer)
    pv = pcounts.get(pk)
    if pv is None:
        pcounts[pk] = pv = [0, 0, 0]
    if rpc in READ_RPCS:
        pv[0] += 1
    elif rpc in WRITE_RPCS:
        pv[1] += 1
    else:
        pv[2] += 1


def scan(path, limit=None):
    """Tally latency in path; stop exactly at `limit` bytes (if set).

    `limit` is the tailer's line-aligned checkpoint: lines whose final
    newline lands at or before it are ours, lines after belong to the agent.
    Partial lines are carried across read-chunk boundaries.
    """
    global scanned_lines
    n = 0
    pos = 0          # file offset of the start of the current line
    read_bytes = 0
    tail = b""
    reached_limit = False
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rb") as f:
        chunk_no = 0
        while not reached_limit:
            chunk = f.read(CHUNK)
            if not chunk:
                break
            chunk_no += 1
            read_bytes += len(chunk)
            data = tail + chunk
            lines = data.split(b"\n")
            tail = lines.pop()  # partial line: carry into the next chunk
            for ln in lines:
                end = pos + len(ln) + 1   # offset just past the newline
                if limit is not None and end > limit:
                    reached_limit = True
                    break
                n += 1
                tally(ln)
                pos = end
            if not reached_limit:
                scanned_lines += n
                n = 0
                if chunk_no % 10 == 0:
                    print("  %s: %.0f MB, %d lines, %.0fs" %
                          (os.path.basename(path), read_bytes / 1e6,
                           scanned_lines, time.time() - t0), flush=True)
    scanned_lines += n
    if not reached_limit and tail.strip():
        # final unterminated line (hostd logs always end with \n; just in case)
        tally(tail)
        scanned_lines += 1
    if reached_limit:
        print("  %s: stopped at checkpoint offset %d (pos=%d)" %
              (os.path.basename(path), limit, pos))
    print("  %s: DONE %.0f MB, cum %d lines, %.0fs" %
          (os.path.basename(path), read_bytes / 1e6, scanned_lines,
           time.time() - t0))


for c in candidates:
    if c == ckpt_file:
        scan(c, limit=ck_off)
        continue
    try:
        if os.stat(c).st_mtime < CUTOFF_EPOCH:
            print("  %s: SKIPPED (mtime before cutoff — cannot contain window data)"
                  % os.path.basename(c))
            continue
    except OSError:
        continue
    scan(c)

cur = db.cursor()
cur.execute("BEGIN")
cur.executemany(
    "INSERT INTO lat_min(minute,rpc,bucket,count) VALUES(?,?,?,?) "
    "ON CONFLICT(minute,rpc,bucket) DO UPDATE SET count=excluded.count",
    [(k[0], k[1], k[2], v) for k, v in counts.items()])
cur.executemany(
    "INSERT INTO peer_min(minute,peer,reads,writes,other) VALUES(?,?,?,?,?) "
    "ON CONFLICT(minute,peer) DO UPDATE SET reads=excluded.reads, "
    "writes=excluded.writes, other=excluded.other",
    [(k[0], k[1], v[0], v[1], v[2]) for k, v in pcounts.items()])
cur.execute("COMMIT")

tot = db.execute("SELECT SUM(count) FROM lat_min").fetchone()[0]
mins = db.execute("SELECT COUNT(DISTINCT minute) FROM lat_min").fetchone()[0]
first = db.execute("SELECT MIN(minute) FROM lat_min").fetchone()[0]
last = db.execute("SELECT MAX(minute) FROM lat_min").fetchone()[0]
rpcs = [r[0] for r in db.execute("SELECT DISTINCT rpc FROM lat_min")]
ptot = db.execute("SELECT SUM(reads+writes+other) FROM peer_min").fetchone()[0]
ppeers = db.execute("SELECT COUNT(DISTINCT peer) FROM peer_min").fetchone()[0]
print("backfill complete: %d lines scanned, %d lat rows, %d counted RPCs" %
      (scanned_lines, len(counts), tot))
print("lat_min: %d distinct minutes [%s .. %s], rpcs=%s" % (mins, first, last, sorted(rpcs)))
print("peer_min: %d peers, %d counted RPCs (lat/peer parity: %s)" %
      (ppeers, ptot, "OK" if ptot == tot else "MISMATCH: %s vs %s" % (ptot, tot)))
db.close()
