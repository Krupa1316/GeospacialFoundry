# GeospatialFoundry: a self-extending ontology engine for live geospatial data

Foundry is a research prototype that keeps a knowledge graph's schema up to date as live geospatial data changes. When an aircraft, ship, earthquake or satellite feed starts sending fields it has never seen, Foundry decides whether to extend an existing class, create a new one, merge two classes, or hold the change in quarantine for review.

Every decision comes with evidence and a confidence score, passes through safety checks, and is written to an audit trail so that it can be rolled back.

```text
Observe -> Fingerprint -> Score -> Decide -> Validate -> Apply or quarantine -> Audit -> Roll back
```

## Why it exists

Live data sources change without warning. Systems that update their own schema can absorb those changes quickly, but a wrong guess spreads through everything built on top. Foundry explores a middle path: automate the clear cases, and stop on the ambiguous ones.

## Features

- **Automatic schema decisions** that combine structural overlap with meaning, using sentence embeddings
- **Quarantine** for changes that are too uncertain to apply
- **Three safety monitors:** Ghost Guard for dead sources, Cascade Guard for changes that would affect too many classes, and Source Monitor for connector health
- **Audit trail and rollback** for automatic changes
- **Live connectors** for aircraft, ships, earthquakes, conflict events and satellites
- **3D globe and operations dashboard** served by the API, with WebSocket updates

## Tech stack

| Part | Technology |
|---|---|
| Ontology graph | Memgraph |
| Audit trail | TimescaleDB |
| Embeddings | Qdrant and sentence-transformers |
| Runtime cache | Redis |
| Rescue store | MinIO |
| API | FastAPI with WebSockets |
| Globe | CesiumJS |

## How decisions are made

| Overlap score | Decision |
|---|---|
| 0.85 or higher | Merge classes |
| 0.70 to 0.85 | Extend the existing class |
| 0.35 to 0.70 | Quarantine |
| Below 0.35 | Create a new class |

## Benchmark results

Results on the project's own synthetic benchmark of 190 schema-change events. You can reproduce them offline with the command below the table.

| Configuration | Accuracy |
|---|---:|
| **Full model** | **84.2%** |
| Structural overlap only | 84.2% |
| Semantic similarity only | 84.2% |
| Aggressive extending | 63.2% |
| Conservative | 57.9% |
| Full model without quarantine | 52.6% |
| Always extend | 34.2% |
| Always create | 34.2% |

What this shows:

- Removing quarantine costs 31.6 percentage points, the clearest effect in the study.
- Combining both signals does not yet beat either one alone on this dataset.
- The data is synthetic, so accuracy on real feeds still has to be measured.

```bash
cd foundry
python scripts/run_paper_eval.py --skip-live
```

`foundry/README.md` quotes 76.3% for the full model, which comes from an earlier run. The figures above match the latest reports in [`foundry/reports`](foundry/reports).

## Getting started

You need Docker and Python. The project's own setup container uses Python 3.11.

```bash
git clone https://github.com/Krupa1316/GeospacialFoundry.git
cd GeospacialFoundry/foundry

# 1. Start the storage services
docker compose up -d

# 2. Install the Python packages
pip install -r requirements.txt

# 3. Check the services and load the starting ontology
python scripts/health_check.py
python scripts/seed_ontology.py

# 4. Start the API
python scripts/run_api.py
```

Run these from the `foundry` folder. It has its own `docker-compose.yml`, and the Python code expects the ports defined there.

Then open:

- Globe: http://localhost:8000/api/v1/live/earth-view
- Dashboard: http://localhost:8000/api/v1/live/platform-dashboard

## Live data sources

| Source | Provider | Setup |
|---|---|---|
| `events` | USGS earthquakes | No key needed |
| `satellites` | CelesTrak | No key needed |
| `aviation` | OpenSky Network | Optional login for higher limits |
| `war` | GDELT | Works from a default address, which you can override |
| `maritime` | Your choice of AIS provider | Set `LIVE_MARITIME_URL` and its key |

Example: earthquakes of magnitude 4.5 or higher

```text
http://localhost:8000/api/v1/live/pull/events?minmagnitude=4.5
```

## Main API endpoints

All of these start with `/api/v1/live`.

| Endpoint | Returns |
|---|---|
| `GET /sources` | Which sources are ready |
| `GET /pull/{source}` | Live data from one source |
| `GET /pull-all` | Live data from every source |
| `GET /ontology-status` | Recent ontology changes |
| `GET /platform-status` | Service health |
| `WS /stream` | Real-time updates |

## Project structure

| Path | Purpose |
|---|---|
| `foundry/boundary/` | Overlap scoring and boundary decisions |
| `foundry/monitors/` | Ghost Guard, Cascade Guard and Source Monitor |
| `foundry/connectors/` | Live data connectors |
| `foundry/api/` | FastAPI app, globe and dashboard |
| `foundry/scripts/` | Setup, simulations and experiments |
| `foundry/reports/` | Saved experiment results |

See [`foundry/README.md`](foundry/README.md) for the full reference and [`foundry/CHANGELOG.md`](foundry/CHANGELOG.md) for the history.

## Status

This is a proof of concept for research. The Docker setup uses default passwords, so keep it on your own machine.
