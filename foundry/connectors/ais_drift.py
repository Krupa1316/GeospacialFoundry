"""
foundry/connectors/ais_drift.py
Track D: Noisy AIS connector variants for robustness testing.

Provides controlled drift scenarios:
  1. field_rename — renames known fields (e.g., mmsi → vessel_id)
  2. type_drift — changes field types (e.g., speed: float → string)
  3. null_flood — randomly nulls out fields
  4. field_injection — adds novel fields to records
  5. schema_shift — combination of rename + inject + drop

Each variant returns records derived from the deterministic AIS base,
so gate results are reproducible.
"""
from __future__ import annotations

import random
from copy import deepcopy
from datetime import datetime, timedelta
from typing import Any

from connectors.ais import AIS_SAMPLE_RECORDS


# ─────────────────────────────────────────────────────────────────────────────
# Field rename drift
# ─────────────────────────────────────────────────────────────────────────────

FIELD_RENAMES = {
    "mmsi": "vessel_id",
    "ship_name": "vessel_name",
    "latitude": "lat_decimal",
    "longitude": "lon_decimal",
    "speed": "sog",
    "course": "cog",
    "heading": "hdg",
    "draught": "draft_m",
    "destination": "next_port",
    "eta": "arrival_time",
}


def fetch_renamed_batch(max_records: int = 5, rename_ratio: float = 0.6,
                        seed: int = 42) -> list[dict]:
    """Returns AIS records with ~rename_ratio of fields renamed."""
    rng = random.Random(seed)
    base = deepcopy(AIS_SAMPLE_RECORDS[:max_records])
    result = []
    for rec in base:
        new_rec = {}
        for k, v in rec.items():
            if k in FIELD_RENAMES and rng.random() < rename_ratio:
                new_rec[FIELD_RENAMES[k]] = v
            else:
                new_rec[k] = v
        result.append(new_rec)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Type drift
# ─────────────────────────────────────────────────────────────────────────────

TYPE_DRIFTS = {
    "speed": lambda v: str(v) + " knots",
    "course": lambda v: str(int(v)) + "°",
    "heading": lambda v: str(int(v)),
    "draught": lambda v: f"{v}m",
    "latitude": lambda v: str(v),
    "longitude": lambda v: str(v),
    "timestamp": lambda v: datetime.fromtimestamp(v).isoformat() if isinstance(v, (int, float)) else v,
}


def fetch_type_drift_batch(max_records: int = 5, drift_ratio: float = 0.5,
                           seed: int = 42) -> list[dict]:
    """Returns AIS records with ~drift_ratio of numeric fields as strings."""
    rng = random.Random(seed)
    base = deepcopy(AIS_SAMPLE_RECORDS[:max_records])
    result = []
    for rec in base:
        new_rec = {}
        for k, v in rec.items():
            if k in TYPE_DRIFTS and rng.random() < drift_ratio:
                new_rec[k] = TYPE_DRIFTS[k](v)
            else:
                new_rec[k] = v
        result.append(new_rec)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Null flood
# ─────────────────────────────────────────────────────────────────────────────

def fetch_null_flood_batch(max_records: int = 5, null_ratio: float = 0.3,
                           seed: int = 42) -> list[dict]:
    """Returns AIS records with ~null_ratio of fields set to None."""
    rng = random.Random(seed)
    base = deepcopy(AIS_SAMPLE_RECORDS[:max_records])
    result = []
    for rec in base:
        new_rec = {}
        for k, v in rec.items():
            if rng.random() < null_ratio:
                new_rec[k] = None
            else:
                new_rec[k] = v
        result.append(new_rec)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Field injection (novel fields)
# ─────────────────────────────────────────────────────────────────────────────

INJECTED_FIELDS = {
    "imo_number": "1234567",
    "nav_accuracy": 0.85,
    "cargo_type": "containers",
    "hull_material": "steel",
    "crew_count": 22,
    "engine_rpm": 120.5,
    "fuel_level_pct": 78.3,
    "satellite_link": True,
}


def fetch_injected_batch(max_records: int = 5, inject_count: int = 3,
                         seed: int = 42) -> list[dict]:
    """Returns AIS records with inject_count novel fields added."""
    rng = random.Random(seed)
    injected_keys = list(INJECTED_FIELDS.keys())
    base = deepcopy(AIS_SAMPLE_RECORDS[:max_records])
    result = []
    for rec in base:
        chosen = rng.sample(injected_keys, min(inject_count, len(injected_keys)))
        for k in chosen:
            rec[k] = INJECTED_FIELDS[k]
        result.append(rec)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# Combined schema shift
# ─────────────────────────────────────────────────────────────────────────────

def fetch_schema_shift_batch(max_records: int = 5, seed: int = 42) -> list[dict]:
    """Combines rename + type drift + field injection for maximum chaos."""
    rng = random.Random(seed)
    base = deepcopy(AIS_SAMPLE_RECORDS[:max_records])
    result = []
    injected_keys = list(INJECTED_FIELDS.keys())

    for rec in base:
        new_rec = {}
        for k, v in rec.items():
            # 30% chance rename
            if k in FIELD_RENAMES and rng.random() < 0.3:
                k = FIELD_RENAMES[k]
            # 20% chance type drift
            if k in TYPE_DRIFTS and rng.random() < 0.2:
                v = TYPE_DRIFTS[k](v)
            # 10% chance null
            if rng.random() < 0.1:
                v = None
            new_rec[k] = v

        # Add 1-2 novel fields
        for inj_key in rng.sample(injected_keys, min(2, len(injected_keys))):
            new_rec[inj_key] = INJECTED_FIELDS[inj_key]

        # Drop 1 field
        drop_keys = [k for k in new_rec.keys() if k not in ("mmsi", "ship_name")]
        if drop_keys:
            new_rec.pop(rng.choice(drop_keys), None)

        result.append(new_rec)
    return result


# ─────────────────────────────────────────────────────────────────────────────
# All drift scenarios registry
# ─────────────────────────────────────────────────────────────────────────────

DRIFT_SCENARIOS = {
    "clean": {
        "description": "Baseline: clean AIS records (no drift)",
        "fetch": lambda n, s: deepcopy(AIS_SAMPLE_RECORDS[:n]),
    },
    "field_rename": {
        "description": "Known fields renamed (mmsi→vessel_id, etc.)",
        "fetch": fetch_renamed_batch,
    },
    "type_drift": {
        "description": "Numeric fields converted to strings with units",
        "fetch": fetch_type_drift_batch,
    },
    "null_flood": {
        "description": "30% of fields randomly set to None",
        "fetch": fetch_null_flood_batch,
    },
    "field_injection": {
        "description": "Novel fields injected (imo_number, cargo_type, etc.)",
        "fetch": fetch_injected_batch,
    },
    "schema_shift": {
        "description": "Combined rename + type drift + injection + field drop",
        "fetch": fetch_schema_shift_batch,
    },
}
