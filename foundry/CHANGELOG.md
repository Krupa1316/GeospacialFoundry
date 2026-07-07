# Changelog

All notable changes to `foundry` are documented in this file.

The format is inspired by Keep a Changelog and adapted for gate-driven research milestones.

---

## [2026-03-30] — Governance Hardening + Unified Validation (G18 Added)

### Added
- **Stage 4 prep live-source API surface**:
  - `api/routers/live.py` with:
    - `GET /api/v1/live/sources`
    - `GET /api/v1/live/pull/{source}`
    - `GET /api/v1/live/pull-all`
    - `GET /api/v1/live/aggregate`
    - `GET /api/v1/live/ontology-status`
    - `GET /api/v1/live/earth-view`
  - Supports sources: `aviation`, `maritime`, `events`, `war`, `satellites`.
- **External source connector utility**: `connectors/live_sources.py`.
  - Environment-driven URL + API-key handling.
  - JSON fetch + normalization pipeline per source.
- **Earth-view UI page**: `api/static/earth_view.html`.
  - Cesium-based globe rendering.
  - Auto-refresh every 120 seconds.
  - Per-source color coding and live point counts.
  - Ontology activity panel for recent registered ontology changes.

### Changed
- **FastAPI app wiring** in `api/main.py` now includes live router at `/api/v1/live`.
- **Environment template** in `.env` now includes `LIVE_*` source URL/API key/header entries for all four live sources.
- **README live ops docs** expanded with endpoint contract and required environment keys.
- **OpenSky auth support** in `connectors/live_sources.py` now supports client-credentials token flow via:
  - `LIVE_AVIATION_AUTH_URL`
  - `LIVE_AVIATION_CLIENT_ID`
  - `LIVE_AVIATION_CLIENT_SECRET`
  - fallback to `credentials.json` (`clientId`, `clientSecret`) if env values are absent.
- **USGS earthquake integration** now targets FDSN query API (`/fdsnws/event/1/query`) with automatic `format=geojson` defaults and passthrough query filtering from `/api/v1/live/pull/events`.
- **Satellite integration** defaults to CelesTrak JSON URL with no API key requirement.
- **API launcher** `scripts/run_api.py` now runs with `reload=False` for stable non-auto-reloading runtime.
- **Realtime Earth-view transport** now uses WebSocket stream endpoint `WS /api/v1/live/stream` with polling fallback.
- **Source fetch throttling** added in `api/routers/live.py` to reduce repeated external calls (notably satellites).

### Added
- **New governance gate script**: `scripts/gate18_check.py`.
  - Runs calibration and validates stability criteria.
  - Evaluates held-out scenarios to verify decision quality outside calibration set.
  - Writes timestamped gate report: `reports/gate18_stability_*.json`.

### Changed
- **Unified experiment runner expanded** in `scripts/run_full_experiment.py`:
  - Added step `9. G18: Calibration Stability`.
  - Shifted subsequent stage numbering to preserve ordered execution.
  - Updated markdown summary output to include both **G18** and **G17** status lines.
- **Execution reliability on Windows improved** in `scripts/run_full_experiment.py`:
  - Child scripts now run with UTF-8 runtime flags/env to avoid cp1252 Unicode failures.

### Fixed
- **Stage 8 API wiring issue resolved**:
  - `api/routers/ontology.py` endpoint signatures fixed to remove invalid route-parameter typing usage.
  - `api/routers/geo.py` endpoint signatures fixed similarly.
- **Stage 8 smoke coverage added** via `scripts/api_smoke.py`:
  - Verifies app import and core routes: `/`, `/api/v1/system/health`, `/api/v1/ontology/classes`, `/api/v1/geo/stats`.

### Validation Artifacts
- Full unified pass with G18 integrated:
  - `reports/experiment_20260330_101842.json`
  - `reports/experiment_20260330_101842.md`
- G18 standalone gate outputs:
  - `reports/gate18_stability_20260330_101610.json`
  - `reports/gate18_stability_20260330_102741.json`
- Additional calibration/ablation/drift outputs generated during validation:
  - `reports/calibration_profile_20260330_*.json`
  - `reports/ablation_20260330_102945.json`
  - `reports/drift_20260330_103143.json`

---

## [2026-03-26] — Stage 2 + Stage 3 Buildout, Proof Exports, and Research Tracks

### Added — Stage 2 (Safety & Failure Gates)
- Core safety pipeline modules:
  - `core/audit.py`
  - `core/rescue.py`
  - `core/classifier.py`
  - `core/pipeline.py`
- Stage 2 simulation and gate scripts:
  - `scripts/simulate_conflict.py`
  - `scripts/simulate_rescue.py`
  - `scripts/gate3_check.py`
  - `scripts/gate4_check.py`
  - `scripts/run_stage2_gates.py`
  - `scripts/verify_stage2_state.py`
  - `scripts/export_stage2_proof.py`

### Added — Stage 3 (Boundary Intelligence + Monitors)
- Boundary subsystem:
  - `boundary/overlap.py`
  - `boundary/embedding_store.py`
  - `boundary/detector.py`
  - `boundary/merger.py`
- Monitors subsystem:
  - `monitors/ghost_guard.py`
  - `monitors/source_monitor.py`
  - `monitors/cascade_guard.py`
- Connector layer:
  - `connectors/ais.py`
- Stage 3 simulation and control scripts:
  - `scripts/ingest_ais.py`
  - `scripts/simulate_ghost.py`
  - `scripts/simulate_source_death.py`
  - `scripts/simulate_cascade.py`
  - `scripts/run_stage3_gates.py`
  - `scripts/export_stage3_proof.py`

### Added — Governance Extensions
- Provenance contract and validator:
  - `core/governance.py`
  - provenance enrichment in `core/audit.py`
- Rollback mechanics:
  - `core/rollback.py`
  - `scripts/simulate_rollback.py`
- New Stage 3 gates integrated:
  - **G15 Provenance Completeness**
  - **G16 Rollback Integrity**

### Added — Stage 7/8/9 and Track C/D/E
- Time-series + geospatial layer:
  - `core/timeseries.py`
  - `scripts/setup_hypertables.py`
  - `scripts/ingest_ais_geo.py`
- Calibration and ablation (Track C):
  - `scripts/calibration.py`
  - `scripts/ablation.py`
- Drift scenarios (Track D):
  - `connectors/ais_drift.py`
  - `scripts/run_drift_scenarios.py`
- Unified experiment flow (Track E):
  - `scripts/run_full_experiment.py`
- API surface (Stage 8):
  - `api/main.py`
  - `api/routers/ontology.py`
  - `api/routers/geo.py`
  - `api/routers/system.py`
- Orchestration scaffold (Stage 9):
  - `orchestration/flows.py`

### Changed
- Docker/service profile updated for Stage 7 stack usage (Timescale/PostGIS compatible runtime).
- `requirements.txt` expanded to include API/orchestration dependencies (e.g., FastAPI and Prefect support).
- Stage runner and proof scripts updated to UTF-8-safe subprocess/report handling.

### Fixed
- Resolved vector embedding dimensionality mismatch in boundary workflow.
- Resolved conservative scoring and threshold behavior issues affecting Stage 3 decision stability.
- Resolved Memgraph query compatibility issues in gate execution paths.
- Repaired proof export encoding and report corruption issues.

### Validation Artifacts
- Stage 2 proof exports:
  - `reports/stage2_proof_20260326_061748.md`
  - `reports/stage2_proof_20260326_062455.md`
- Stage 3 proof exports:
  - `reports/stage3_proof_20260326_084150.md`
  - `reports/stage3_proof_20260326_114327.md`
  - `reports/stage3_proof_20260326_115827.md`
- Full experiment runs:
  - `reports/experiment_20260326_174154.json`
  - `reports/experiment_20260326_182050.json`

---

## [2026-03-25] — Stage 1 Foundation

### Added
- Core system bootstrap:
  - `docker-compose.yml`
  - `requirements.txt`
  - `.env`
- Foundational models and enums:
  - `core/enums.py`
  - `core/models.py`
  - `core/connections.py`
- Baseline scripts:
  - `scripts/health_check.py`
  - `scripts/seed_ontology.py`
  - `scripts/query_ontology.py`

### Seeded Ontology Baseline
- 6 classes
- 28 properties
- 7 relationships

---

## Milestone Summary (Current)

- Stage 1: complete.
- Stage 2: complete with gate suite + proof export.
- Stage 3: complete with G15 + G16 integrated and passing.
- Stage 7: geospatial hypertables + ingest path integrated.
- Stage 8: API surface + smoke gate integrated and passing.
- Stage 9: orchestration scaffold present.
- Track C/D/E: calibration, ablation (G17), drift scenarios, and unified runner operational.
- G18: formal calibration stability gate implemented and integrated.
