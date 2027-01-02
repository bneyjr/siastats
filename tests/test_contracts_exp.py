#!/usr/bin/env python3
"""Unit test: build_contracts_exp aggregation from synthetic contracts.
Monkeypatches api_call; no network, no live daemon."""
import json
import os
import sys
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.environ.setdefault("SIASTATS_LOG", "/tmp/none.log")
import siastats  # noqa: E402

NOW = datetime(2026, 12, 24, 12, 0, 0, tzinfo=timezone.utc)
TIP = 607538
ZERO32 = "0" * 64


class FakeDT(datetime):
    @classmethod
    def now(cls, tz=None):
        return NOW


# synthetic: 3 active contracts
# A: 1.0 TB, expires tip+144 blocks (~1 day later), renewal chain,
#    collateral at risk 50 SC, revenue 1.5 SC (rpc 1 + storage 0.5)
# B: 2.0 TB, expires tip+288 (~2 days), first-term,
#    collateral 20 SC, revenue 2 SC (rpc 2)
# C: 0.5 TB, expires tip+10000 (~69 days), first-term,
#    collateral 10 SC, revenue 0
# plus noise: a 'renewed' (ignored) and a zero-filesize active
FAKE = {
    "count": 5,
    "contracts": [
        {"status": "active", "filesize": int(1.0e12),
         "expirationHeight": TIP + 144, "renewedFrom": "ab" + ZERO32[:62],
         "usage": {"collateral": str(50 * 10**24), "rpc": str(10**24),
                   "storage": str(int(0.5 * 10**24)), "ingress": "0", "egress": "0"}},
        {"status": "active", "filesize": int(2.0e12),
         "expirationHeight": TIP + 288, "renewedFrom": ZERO32,
         "usage": {"collateral": str(20 * 10**24), "rpc": str(2 * 10**24),
                   "storage": "0", "ingress": "0", "egress": "0"}},
        {"status": "active", "filesize": int(0.5e12),
         "expirationHeight": TIP + 10000, "renewedFrom": ZERO32,
         "usage": {"collateral": str(10 * 10**24), "rpc": "0",
                   "storage": "0", "ingress": "0", "egress": "0"}},
        {"status": "renewed", "filesize": 999, "expirationHeight": 1,
         "renewedFrom": ZERO32,
         "usage": {"collateral": str(999 * 10**24), "rpc": "0",
                   "storage": "0", "ingress": "0", "egress": "0"}},
        {"status": "active", "filesize": 0, "expirationHeight": TIP + 1,
         "renewedFrom": "ff" + ZERO32[:62]},
    ],
}

captured = {}


def fake_api_call(path, body=None, timeout=10):
    captured["path"] = path
    captured["body"] = body
    return FAKE


siastats.api_call = fake_api_call
siastats.datetime = FakeDT

# the full-list fetch lives in poll_once now; build_contracts_exp takes
# the contract list directly (one fetch feeds the expiration histogram
# AND the renter rollup)
p = siastats.ApiPoller()
out = p.build_contracts_exp(TIP, FAKE["contracts"])
assert out["active_n"] == 4, out
assert abs(out["active_tb"] - 3.5) < 0.01, out
assert out["chain_n"] == 2, out          # A + the zero-size chain contract
assert out["first_n"] == 2, out
assert abs(out["renew_chain_tb"] - 1.0) < 0.01, out
# money side
assert abs(out["active_col"] - 80.0) < 0.001, out   # 50 + 20 + 10 (renewed ignored)
assert abs(out["active_rev"] - 3.5) < 0.001, out    # 1.5 + 2.0 + 0

days = {d["day"]: d for d in out["days"]}
d1 = (NOW + timedelta(days=1)).strftime("%Y-%m-%d")
d2 = (NOW + timedelta(days=2)).strftime("%Y-%m-%d")
d69 = (NOW + timedelta(seconds=10000 * 600)).strftime("%Y-%m-%d")
today = NOW.strftime("%Y-%m-%d")
assert days[today]["n"] == 1 and days[today]["rn"] == 1, days
assert abs(days[today]["tb"]) < 0.001, days
assert days[d1]["n"] == 1 and days[d1]["rn"] == 1, days
assert abs(days[d1]["tb"] - 1.0) < 0.01, days
assert abs(days[d1]["col"] - 50.0) < 0.001, days
assert abs(days[d1]["rev"] - 1.5) < 0.001, days
assert days[d2]["n"] == 1 and days[d2]["rn"] == 0, days
assert abs(days[d2]["tb"] - 2.0) < 0.01, days
assert abs(days[d2]["col"] - 20.0) < 0.001, days
assert abs(days[d2]["rev"] - 2.0) < 0.001, days
assert abs(days[d69]["tb"] - 0.5) < 0.01, days
# sorted ascending
assert [d["day"] for d in out["days"]] == sorted(
    d["day"] for d in out["days"]), out["days"]
# 7-day rollup: today + d1 + d2 = 3.0 TB, 3 contracts
assert abs(out["next7_tb"] - 3.0) < 0.01, out
assert out["next7_n"] == 3, out
assert abs(out["next7_col"] - 70.0) < 0.001, out
assert abs(out["next7_rev"] - 3.5) < 0.001, out
# 30-day: same three (d69 is beyond 30d)
assert abs(out["next30_tb"] - 3.0) < 0.01, out
assert out["next30_n"] == 3, out
assert abs(out["next30_col"] - 70.0) < 0.001, out
assert abs(out["next30_rev"] - 3.5) < 0.001, out
# tip guard
assert p.build_contracts_exp(0, FAKE["contracts"]) is None
# json-serializable (it rides inside api_state)
json.dumps(out)

print("PASS: build_contracts_exp aggregation (4 active, buckets, rollups, guard)")
