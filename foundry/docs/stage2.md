# Stage 2 Runbook — Conflict + Rescue Exit Gates

Stage 2 validates resilience and semantic classification behavior for live ontology updates.

## Preconditions

- Start services from foundry root:
  - `docker compose up -d`
- Install deps:
  - `pip install -r requirements.txt`
- Optional Tier 2 preload (faster first gate run):
  - `python -c "from sentence_transformers import SentenceTransformer; SentenceTransformer('all-MiniLM-L6-v2')"`

## Canonical Event Values

- Type conflict event persisted to PostgreSQL as:
  - `event_type = 'type_conflict'`

## Stage 2 Gates

1. **Gate 1** — All services healthy (`scripts/health_check.py`)
2. **Gate 2** — Base ontology seeded (`scripts/seed_ontology.py`)
3. **Gate 3** — Conflict simulation (`scripts/gate3_check.py`)
   - Must exit without crash
   - Must increase count of `type_conflict` rows in `ontology_change_events`
4. **Gate 4** — Rescue simulation (`scripts/gate4_check.py`)
   - Must exit without crash
   - Must write rescue objects to MinIO
   - `squawk` must route to rescue path
5. **Gate 5** — Query smoke (`scripts/query_ontology.py`)
6. **Gate 6** — Vector collection smoke (Qdrant collection reachable)
7. **Gate 7** — Final state verification (`scripts/verify_stage2_state.py`)

## Run All Gates

- `python scripts/run_stage2_gates.py`

## Expected Outcome After Pass

- Aircraft class remains live and populated
- Property semantic tags and confidence scores are present
- Spatial pairing remains present (`latitude` ↔ `longitude`)
- PostgreSQL contains full audit trail including `type_conflict`
- MinIO contains rescued payload objects for low-confidence / unknown fields
