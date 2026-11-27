#!/usr/bin/env python3
"""One-off: rebuild the notable events ring in siastats' stats.db from the
hostd log history. Display data only — does not touch aggregate tables."""
import json
import sqlite3
import sys

import os
LOG = os.environ.get("SIASTATS_LOG", "")
if not LOG:
    raise SystemExit("set SIASTATS_LOG to hostd's log file path")
DB = "/opt/siastats/stats.db"
LIMIT = 600

INTERESTING = {
    "hostd", "node started", "shutting down", "shutting down...",
    "new version available", "started RHP4 listener", "started RHP4 QUIC listener",
    "RPC failed", "announced", "synced", "wallet locked", "wallet unlocked",
    "created volume", "resized volume", "removed volume", "sector lost",
    "pruned contract", "archived contract",
}

rows = []
total = 0
kept = 0
with open(LOG, "rb") as f:
    for raw in f:
        total += 1
        try:
            obj = json.loads(raw)
        except Exception:
            continue
        lvl = obj.get("level", "?")
        msg = obj.get("msg", "?")
        if lvl in ("error", "warn") or msg in INTERESTING:
            detail = {k: v for k, v in obj.items()
                      if k not in ("level", "ts", "caller", "logger")}
            try:
                det = json.dumps(detail, sort_keys=True)[:700]
            except Exception:
                det = ""
            rows.append((obj.get("ts", ""), lvl, obj.get("logger", "-"), msg, det))
            kept += 1
            if len(rows) > 2 * LIMIT:   # keep memory flat; only tail matters
                rows = rows[-LIMIT:]

rows = rows[-LIMIT:]
db = sqlite3.connect(DB, timeout=30)
cur = db.cursor()
cur.execute("BEGIN")
cur.execute("DELETE FROM notable")
cur.executemany(
    "INSERT INTO notable(ts, level, logger, msg, detail) VALUES(?,?,?,?,?)", rows)
cur.execute("COMMIT")
db.close()
print("scanned %d lines, %d notable events, restored last %d to ring "
      "(newest: %s)" % (total, kept, len(rows), rows[-1][0] if rows else "-"))
