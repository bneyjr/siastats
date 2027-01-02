#!/usr/bin/env python3
"""Slab-race cancel reclassification: 'RPC failed' lines whose error is
(process_line takes BYTES — it decodes internally; a str silently decodes
to empty and is dropped)
'...canceled with error code 0' must count as WARNINGS; real errors
(I/O etc.) must stay errors. Drives the real Tailer.process_line."""
import os, shutil, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
W = "/tmp/cancel-reclass-test"
shutil.rmtree(W, ignore_errors=True)
os.makedirs(W)
os.environ["SIASTATS_DB"] = os.path.join(W, "stats.db")
os.environ["SIASTATS_LOG"] = os.path.join(W, "hostd.log")

import siastats

ok = 0
def check(cond, m):
    global ok
    if cond:
        ok += 1; print("  ok:", m)
    else:
        print("  FAIL:", m); sys.exit(1)

T = siastats.TAILER
T.ev.clear()

def line(sec, err):
    return ('{"level":"error","ts":"2027-01-02T01:00:%02dZ","logger":"rhp4.quic",'
            '"caller":"v4/server.go:1340","msg":"RPC failed","streamID":"%08x",'
            '"rpc":"ReadSector","error":"%s","elapsed":0.01}'
            % (sec, sec, err))

T.process_line(line(1, "stream canceled with error code 0").encode())
T.process_line(line(2, "read /mnt/sia3/sia25/sector: input/output error").encode())

ev = dict((k[1:], v) for k, v in T.ev.items())  # drop hour from key
check(("warn", "rhp4.quic", "RPC failed") in ev and
      ev[("warn", "rhp4.quic", "RPC failed")][0] == 1,
      "cancel-0 RPC failed counted as warn")
check(("error", "rhp4.quic", "RPC failed") in ev and
      ev[("error", "rhp4.quic", "RPC failed")][0] == 1,
      "real I/O RPC failed stays error")
check(len(ev) == 2, "no other event rows produced")

# ring rows: cancel should land in the ring as warn (still visible)
ring = [r for r in T.notable_q if r[2] == "rhp4.quic"]
check(any(r[1] == "warn" and "canceled with error code 0" in r[4] for r in ring),
      "notable ring carries the cancel as a warn row")
check(any(r[1] == "error" and "input/output error" in r[4] for r in ring),
      "notable ring keeps the real I/O error as error")

T.ev.clear(); del T.notable_q[:]
print("\nPASS: %d checks" % ok)
