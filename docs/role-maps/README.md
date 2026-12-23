# Backend role maps — Maintenance Prédictive

Five visual role maps (one per member) plus an overview matrix, built with the
Diagram Design skill at `~/diagram-design` and saved
as self-contained static HTML with inline SVG.

## Open the maps

No build step is needed. Open any file directly in a browser:

- `index.html` — 5×5 overview matrix and design rationale
- `insaf.html` — V1 Data Platform & Quality (primary)
- `alae.html` — V2 Batch Processing & MapReduce (primary)
- `yassmine.html` — V3 Warehouse, SQL & Performance (primary)
- `naoufal.html` — V4 Machine Learning (primary)
- `motee.html` — V5 Real-time Streaming & HBase (primary)

Fonts load from the approved Google Fonts stylesheet (`Instrument Serif`,
`Geist`, `Geist Mono`); offline, system fallbacks keep the pages readable.

## How to read a map

| Visual mark           | Meaning                                                                                                     |
| --------------------- | ----------------------------------------------------------------------------------------------------------- |
| Accent-bordered card  | **Primary area** — end-to-end ownership: contract, code, API, tests, artefacts, integration                 |
| White card            | **Peer slice** — one bounded piece of real work in each of the other four areas                             |
| `(new)`               | Slice to add while rebalancing from the current branch history                                              |
| Shared API kernel bar | `main.py`, `artifacts.py` and shared conventions, maintained collectively — no dedicated API/platform owner |
| Dark matrix cell      | Primary owner of that area                                                                                  |
| White matrix cell     | Peer slice in that area                                                                                     |

Every member has exactly **1 primary + 4 peer slices** and touches all five
areas. Every area has exactly **1 primary + 4 peers**. Frontend work is sliced
across all five members with the same equal pattern — see
`frontend-role-map.md` (11 views, 1 primary page + 1 secondary page + 1 dashboard
section + 1 shared component per member; app shell kept as a shared kernel).

## Allocation at a glance

| Member | Primary area | Peer slices |
|---|---|---|
| Insaf | V1 Data Platform & Quality | V2 stage orchestrator · V3 Parquet validator · V4 ML summaries · V5 HBase persistence |
| Alae | V2 Batch Processing & MapReduce | V1 Pig ETL · V3 query parser/runner · V4 Spark MLlib · V5 stream transforms |
| Yassmine | V3 Warehouse, SQL & Performance | V1 calibrated generator · V2 Spark batch scoring · V4 predictions API · V5 alerts/state APIs |
| Naoufal | V4 Machine Learning | V1 quality audit · V2 Parquet warehouse build · V3 plots + benchmark API · V5 streaming inference |
| Motee | V5 Real-time Streaming & HBase | V1 stream emitter · V2 HDFS export checks · V3 benchmark suite · V4 parity validator |

## Implementation status
All 25 slices (5 primaries + 20 peers) are implemented on `main`, each on its
member branch with the member's Git identity, merged with `--no-ff`, and covered
by `tests/test_<member>_slice.py` plus the package test suites (98 tests).

## What is new

These nine modules are planned balancing slices and are tagged `(new)` in the
maps: `tools/contracts.py`, `tools/ingest.py`, `tools/pipeline.py`,
`generator/quality_audit.py`, `warehouse/validate.py`, `ml/score_batch.py`,
`ml/parity_check.py`, `streaming/transforms.py`, `streaming/inference.py`.
Everything else named in the maps exists on `main` (or is the thin wrapper set
already present in `deploy/scripts/`).

## Design and validation

- Built with the shipped editorial skin: paper `#f5f5f5`, ink `#2d3142`,
  muted `#4f5d75`, soft `#7a8399`, accent `#eb6c36`, link `#2e5aa8`.
- Type: Instrument Serif (titles/callouts), Geist (names/prose), Geist Mono
  (files, endpoints, codes).
- One accent focal per member diagram (the primary card); no shadows, 4px grid
  geometry, accessible SVG (`role="img"`, `<title>` first, `<desc>`, unique
  prefixed ids).
- Static HTML + inline SVG, no scripts, no remote assets except the approved
  font stylesheet.
- Validated with
  `python3 ~/diagram-design/skills/diagram-design/scripts/self_check.py docs/role-maps/*.html`.
- To restyle to an organisation palette later, use the Diagram Design
  onboarding/profile flow; the HTML structure does not change.

## Honest caveat

Equality here is structural and comparable, not a promise of identical lines
or hours. Primary areas carry integration weight; peer slices are bounded.
After the rebalance is implemented, compare tracked effort by member and move a
slice if one role drifts heavier. Exact percentages are not claimed before the
work exists.
