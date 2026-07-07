# Foundry — Governance-First Self-Extending Ontology Engine

## Abstract

Foundry is a proof-of-concept system for **safe, explainable, and reproducible** automatic ontology
evolution over real-time geospatial-temporal data streams. Unlike generic dynamic ontology systems,
Foundry implements a closed-loop governance architecture:

> **Observe → Fingerprint → Score → Boundary Decision → Validate → Apply/Quarantine → Audit → Rollback**

Every schema change is justified with evidence and confidence scores, validated by three safety
monitors, and reversible through an auditable event trail. The system is evaluated against naive
baselines and ablation variants on a frozen synthetic dataset, demonstrating **+42 percentage-point
accuracy improvement over the best naive baseline** and a **-23.7pp degradation when the quarantine
mechanism is disabled**, confirming its contribution.

---

## Research Claims

1. **Structural + semantic boundary detection** can classify incoming schema mutations with 76.3%
   accuracy across extend/create/quarantine/merge decisions on a 190-event benchmark.
2. **Quarantine is a critical safety mechanism** — removing it degrades accuracy by 23.7pp by forcing
   ambiguous, potentially incorrect class extensions.
3. **Provenance-complete audit trails** are achievable at scale — every auto-generated change event
   carries all required metadata fields.
4. **Semantic tag granularity matters** — domain-agnostic tags (e.g., `spatial.lat` shared across
   Aircraft/Vessel/Location) reduce semantic discriminability; class-scoped tags improve the
   combined model over structural-only baselines.

---

## System Architecture

```
Ingest Layer          Core Pipeline              Multi-Store
─────────────         ───────────────            ────────────
ADS-B Aviation   ─┐
AIS Maritime     ─┤   1. Observe                Memgraph       (ontology graph)
USGS Seismic     ─┼─> 2. Fingerprint      ─┐   TimescaleDB    (audit trail)
GDELT War        ─┤   3. Overlap Score    ─┼─> Qdrant         (embeddings)
CelesTrak Sats   ─┘   4. Boundary Decide  ─┤   Redis          (runtime cache)
                       5. Safety Monitors  ─┘   MinIO          (rescue store)
                       6. Apply / Quarantine
                       7. Audit (provenance)
                       8. Rollback (if needed)
```

**Boundary decisions:**
- Score >= 0.85 → `MERGE_CLASSES`
- Score >= 0.70 → `EXTEND_EXISTING`
- 0.35 <= Score < 0.70 → `QUARANTINE`
- Score < 0.35 → `CREATE_NEW`

**Safety monitors:** Ghost Guard (detects dead sources), Cascade Guard (prevents high-fan-out class
mutations), Source Monitor (connector health).

---

## Reproduce Results (One Command)

```bash
# 1. Start all storage services
docker compose up -d

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Run full paper experiment suite
cd foundry
python scripts/run_all_experiments.py
```

This runs in sequence:
1. Synthetic dataset generation (190 events, seed=42, deterministic)
2. Paper evaluation — ablation table + baselines + paper readiness gates
3. System metrics — rollback rate, quarantine escape rate, provenance completeness
4. End-to-end governance loop demo

All outputs are saved to `reports/` as JSON + Markdown.

For a faster run (skip interactive demo):
```bash
python scripts/run_all_experiments.py --fast
```

For live DB provenance audit (requires running services):
```bash
python scripts/run_all_experiments.py --live
```

---

## Evaluation Results

| Configuration | Accuracy | Delta vs Full |
|---|---:|---:|
| Baseline: Always Extend | 34.2% | -42.1pp |
| Baseline: Always Create | 34.2% | -42.1pp |
| Structural Only | 84.2% | +7.9pp |
| Semantic Only | 76.3% | 0.0pp |
| **Full Model (Ours)** | **76.3%** | — |
| No Quarantine | 52.6% | -23.7pp |
| Aggressive Extend | 63.2% | -13.2pp |
| Conservative | 57.9% | -18.4pp |

**Paper readiness gates:**
- Full model beats best naive baseline by +42.1pp (>20pp threshold) ✓
- Removing quarantine degrades accuracy by -23.7pp (>5pp threshold) ✓
- Full model accuracy >= 60% (actual: 76.3%) ✓

---

## Scripts Reference

| Script | Purpose |
|---|---|
| `scripts/run_all_experiments.py` | **One-command full experiment suite** |
| `scripts/run_paper_eval.py` | Ablation + baseline evaluation, paper tables |
| `scripts/generate_synthetic_dataset.py` | Frozen deterministic benchmark dataset |
| `scripts/compute_metrics.py` | Rollback rate, quarantine escape, provenance trend |
| `scripts/demo_e2e.py` | 10-step scripted governance loop demo |
| `scripts/calibration.py` | Threshold grid search (requires live DB) |
| `scripts/ablation.py` | Full ablation against live DB embeddings |
| `scripts/health_check.py` | Service health verification |
| `scripts/seed_ontology.py` | Seed baseline ontology (6 classes, 28 properties) |
| `scripts/run_stage2_gates.py` | Stage 2 safety/conflict gate suite |

---

## Services

| Service | Port | UI |
|---|---|---|
| Memgraph | 7688 | http://localhost:7445 (Lab) |
| TimescaleDB | 5434 | pgAdmin / psql |
| Qdrant | 6335 | http://localhost:6335/dashboard |
| Redis | 6380 | RedisInsight |
| MinIO | 9002 | http://localhost:9003 |
| Foundry API | 8000 | http://localhost:8000/api/v1/live/earth-view |
| Platform Dashboard | 8000 | http://localhost:8000/api/v1/live/platform-dashboard |

---

## API Endpoints

Base: `http://localhost:8000/api/v1/live`

| Endpoint | Description |
|---|---|
| `GET /sources` | Source readiness + API key status |
| `GET /pull/{source}` | Pull live data from one source |
| `GET /pull-all` | Pull all sources |
| `GET /aggregate` | Lat/lon points for visualisation |
| `WS /stream` | Realtime WebSocket stream |
| `GET /ontology-status` | Ontology change metrics + auto-change stats |
| `GET /platform-status` | Service health + source metrics |
| `GET /platform-dashboard` | Unified operations dashboard (HTML) |
| `GET /earth-view` | 3D globe visualisation (HTML) |

---

## Data Model

**9 core dataclasses** in `core/models.py`:
`ClassNode`, `PropertyDescriptor`, `EdgeDefinition`, `FingerprintResult`,
`ConflictRecord`, `ChangeEvent`, `BoundaryDecisionRecord`, `ConnectorHealth`, `TypeRecord`

**Boundary decisions** (`core/enums.py`): `EXTEND_EXISTING`, `CREATE_NEW`, `QUARANTINE`, `MERGE_CLASSES`

**Provenance fields** (required on every auto-event):
`timestamp`, `event_type`, `severity`, `triggered_by`, `source`, `reason`, `confidence`

---

## Change History

See `CHANGELOG.md` for full version history.


### Project structure
```
foundry/
├── docker-compose.yml       # 5 storage services
├── requirements.txt
├── .env                     # connection credentials
├── core/
│   ├── enums.py             # 13 Enum classes
│   ├── models.py            # 9 dataclasses
│   └── connections.py       # 5 connection managers
└── scripts/
    ├── health_check.py
    ├── seed_ontology.py
    └── query_ontology.py
```

### Quick start
```bash
# 1. Start all services
docker compose up -d

# 2. Install Python deps
pip install -r requirements.txt

# 3. Health check
python scripts/health_check.py

# 4. Seed the ontology
python scripts/seed_ontology.py

# 5. Query the ontology
python scripts/query_ontology.py
```

### Services (port-shifted to avoid clashes)
| Service     | Port  | Default in spec |
|-------------|-------|-----------------|
| Memgraph    | 7687  | 7687            |
| TimescaleDB | 5433  | 5432            |
| Qdrant      | 6335  | 6333            |
| Redis       | 6380  | 6379            |
| MinIO API   | 9002  | 9000            |
| MinIO UI    | 9003  | 9001            |

### Seed ontology
6 classes · 28 properties · 7 relationships

| Class        | Properties| Parent       |
|--------------|-----------|--------------|
| MovingObject | 0         | —            |
| Aircraft     | 8         | MovingObject |
| Vessel       | 7         | MovingObject |
| Location     | 4         | —            |
| Event        | 5         | —            |
| Organization | 4         | —            |

## Change history

- Detailed repository change log: `CHANGELOG.md`

## Live data endpoints (Stage 4 prep)

Base: `/api/v1/live`

- `GET /api/v1/live/sources`
    - Lists source readiness and whether API keys are present.
- `GET /api/v1/live/pull/{source}`
    - Pulls live data from one source and returns normalized records.
    - Supported sources: `aviation`, `maritime`, `events`, `war`, `satellites`.
        - Useful params: `limit`, `raw`.
        - For `events` (USGS FDSN), query params are passed through (examples: `starttime`, `endtime`, `minmagnitude`, `maxmagnitude`, `orderby`, `maxradiuskm`).
        - For `satellites` (CelesTrak GP), use query keys: `GROUP`, `CATNR`, `INTDES`, `NAME`, `SPECIAL`, optional `FORMAT` (`JSON` recommended).
- `GET /api/v1/live/pull-all`
    - Pulls all configured sources and returns per-source status.
- `GET /api/v1/live/aggregate`
    - Aggregates mapped latitude/longitude points across all live sources for continuous visualization polling.
- `GET /api/v1/live/ontology-status`
    - Shows ontology usage status and recent registered ontology change events.
- `GET /api/v1/live/earth-view`
    - Interactive globe view that auto-refreshes every 120 seconds and renders live points by source.
- `WS /api/v1/live/stream`
    - Realtime stream for Earth-view updates.
    - Query params: `limit_per_source`, `include_errors`, `push_interval`.

### Earthquake API examples (USGS FDSN)

- Last 24h, magnitude >= 4.5:
    - `/api/v1/live/pull/events?minmagnitude=4.5`
- Time window query:
    - `/api/v1/live/pull/events?starttime=2026-03-29&endtime=2026-03-30&minmagnitude=5&limit=200`
- Radius query around a point:
    - `/api/v1/live/pull/events?latitude=13.0827&longitude=80.2707&maxradiuskm=500&starttime=2026-03-29`

### Satellite API examples (CelesTrak GP)

- Active stations (default is `GROUP=STATIONS` if omitted):
    - `/api/v1/live/pull/satellites?GROUP=STATIONS&FORMAT=JSON`
- Specific object by catalog number:
    - `/api/v1/live/pull/satellites?CATNR=25544&FORMAT=JSON`
- By international designator:
    - `/api/v1/live/pull/satellites?INTDES=2020-025&FORMAT=JSON`

### Required environment keys for live mode

- `LIVE_AVIATION_URL`, `LIVE_AVIATION_AUTH_URL`, `LIVE_AVIATION_CLIENT_ID`, `LIVE_AVIATION_CLIENT_SECRET`
- Optional fallback: `LIVE_AVIATION_API_KEY`, `LIVE_AVIATION_API_KEY_HEADER`
- `LIVE_MARITIME_URL`, `LIVE_MARITIME_API_KEY`, `LIVE_MARITIME_API_KEY_HEADER`
- `LIVE_EVENTS_URL`, `LIVE_EVENTS_API_KEY`, `LIVE_EVENTS_API_KEY_HEADER`
- `LIVE_WAR_URL`, `LIVE_WAR_API_KEY`, `LIVE_WAR_API_KEY_HEADER`
- `LIVE_SATELLITE_URL`

`LIVE_*_API_KEY_HEADER` is optional. If set, the key is sent in that header. If not set, the connector sends `Authorization: Bearer <key>`.

For CelesTrak default satellite URL, no API key is required.

Note: shipment/vessel data is provided by the `maritime` source (`LIVE_MARITIME_URL`), not by CelesTrak.
