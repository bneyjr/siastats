#!/usr/bin/env python3
"""One-off backfill for xport_hour from full hostd log history.

Scans every non-gz rotated log file (hostd.logold etc.) fully, and the
checkpoint file only up to the tailer's persisted ckpt_offset (line-aligned),
so the running agent (which resumes exactly at that offset) never
double-counts a single line.

RUN WHILE siastats IS STOPPED. Idempotent: recomputed counts REPLACE
existing rows, so re-running is safe as long as the agent is stopped.

Env: SIASTATS_LOG (live log path), SIASTATS_DB (stats.db path).
"""
import glob
import os
import sqlite3
import sys
import time

LOG_PATH = os.environ.get("SIASTATS_LOG", "")
DB_PATH = os.environ.get("SIASTATS_DB", "stats.db")
if not LOG_PATH:
    sys.exit("SIASTATS_LOG is required")

db = sqlite3.connect(DB_PATH, timeout=60)
db.execute("PRAGMA journal_mode=WAL")
db.execute("""CREATE TABLE IF NOT EXISTS xport_hour(
    hour TEXT, logger TEXT, count INTEGER,
    PRIMARY KEY(hour, logger)) WITHOUT ROWID""")
db.commit()

row = db.execute("SELECT value FROM meta WHERE key='ckpt_inode'").fetchone()
ck_ino = int(row[0]) if row and row[0] else None
row = db.execute("SELECT value FROM meta WHERE key='ckpt_offset'").fetchone()
ck_off = int(row[0]) if row and row[0] else 0
print("checkpoint: inode=%s offset=%d" % (ck_ino, ck_off))

base = os.path.basename(LOG_PATH)
d = os.path.dirname(LOG_PATH)
candidates = [c for c in sorted(glob.glob(os.path.join(d, base + "*")))
              if not c.endswith(".gz")]
ckpt_file = None
for c in candidates:
    try:
        if os.stat(c).st_ino == ck_ino:
            ckpt_file = c
            break
    except OSError:
        continue
print("files:", candidates, "| checkpoint file:", ckpt_file)

counts = {}          # (hour, logger) -> count
scanned_lines = 0
t0 = time.time()


def tally(ln):
    """Count one raw line if it is an RPC success."""
    if b'"msg":"RPC success"' not in ln:
        return
    i = ln.find(b'"ts":"')
    if i < 0:
        return
    i += 6
    j = ln.find(b'"', i)
    if j < 0:
        return
    hour = ln[i:j][:13].decode("utf-8", "replace")
    k = ln.find(b'"logger":"')
    if k < 0:
        return
    k += 10
    m = ln.find(b'"', k)
    if m < 0:
        return
    key = (hour, ln[k:m].decode("utf-8", "replace"))
    counts[key] = counts.get(key, 0) + 1


def scan(path, limit=None):
    """Count RPC successes in path; stop exactly at `limit` bytes (if set).

    `limit` is the tailer's line-aligned checkpoint: lines whose final
    newline lands at or before it are ours, lines after belong to the agent.
    """
    global scanned_lines
    n = 0
    pos = 0          # file offset of the start of the current line
    read_bytes = 0
    tail = b""
    reached_limit = False
    with open(path, "rb") as f:
        chunk_no = 0
        while not reached_limit:
            chunk = f.read(16 * 1024 * 1024)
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
        n += 1
        tally(tail)
        scanned_lines += 1
    if reached_limit:
        print("  %s: stopped at checkpoint offset %d (pos=%d)" %
              (os.path.basename(path), limit, pos))
    print("  %s: DONE %d bytes, cum %d lines, %.0fs" %
          (os.path.basename(path), read_bytes, scanned_lines, time.time() - t0))


for c in candidates:
    if c == ckpt_file:
        scan(c, limit=ck_off)
    else:
        scan(c)

cur = db.cursor()
cur.execute("BEGIN")
cur.executemany(
    "INSERT INTO xport_hour(hour, logger, count) VALUES(?,?,?) "
    "ON CONFLICT(hour, logger) DO UPDATE SET count=excluded.count",
    [(h, lg, v) for (h, lg), v in counts.items()])
cur.execute("COMMIT")
tot_q = db.execute("SELECT SUM(count) FROM xport_hour WHERE logger LIKE '%.quic'").fetchone()[0]
tot_s = db.execute("SELECT SUM(count) FROM xport_hour WHERE logger LIKE '%.siamux'").fetchone()[0]
loggers = [r[0] for r in db.execute("SELECT DISTINCT logger FROM xport_hour")]
print("backfill complete: %d lines scanned, %d rows, quic=%s siamux=%s" %
      (scanned_lines, len(counts), tot_q, tot_s))
print("distinct loggers:", sorted(loggers))
db.close()
