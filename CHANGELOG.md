# Changelog

All notable changes to siastats are documented here. Format follows
[keepachangelog.com](https://keepachangelog.com); versions follow
[SemVer](https://semver.org).

## [1.0.0] - 2026-12-24

First tagged release. The stack has been running in production on a live
two-node Sia fleet (plus a multi-node hub) since November 2026.

### Added
- Contract expiration histogram: stored TB expiring per day, stacked by
  renewal status (`renewedFrom` linkage — "renewal chain" vs first-term),
  per-day tooltips with contract counts and the renewal split, and a
  7/30-day rollup chip.
- Collateral & revenue at each expiration point: per-day **collateral at
  risk** (`usage.collateral`, equal to consensus `RiskedCollateral()`) and
  **revenue earned** (RPC + storage + ingress + egress usage) as a second
  chart under the histogram, plus active-total rollups in the summary line.
- `tests/test_contracts_exp.py` — synthetic-data aggregation test for the
  expiration histogram (bucketing, renewal split, money columns, rollups,
  tip guard).
- SC ⇄ USD toggle on every Sia-coin card (agent, page, hub fleet cards),
  with a discoverable chip and persisted last-known rate.
- Selectable time windows (5 min / 1 h / 6 h / 24 h / 48 h / all time) on
  both the latency-distribution and top-peers panels.
- v2 contract counts by state (active / renewed / successful / failed /
  pending / rejected) with their own card row on the state panel.
- Dismissable recent-events and alerts panels (per-row and clear-all),
  proxied through the agent so the browser never holds hostd credentials.

### Fixed
- Stacked-bar chart clipping: per-hour stacks are scaled by the max stack,
  not by per-component maxima.
