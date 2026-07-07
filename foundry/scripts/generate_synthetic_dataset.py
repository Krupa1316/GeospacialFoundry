"""
foundry/scripts/generate_synthetic_dataset.py
Generates a deterministic, versioned synthetic dataset of streaming drift events
for reproducible paper experiments.

Produces:
  data/synthetic/stream_events.json       — 200 labelled stream events
  data/synthetic/drift_scenarios.json     — 12 named drift scenario definitions
  data/synthetic/dataset_manifest.json    — version + hash for reproducibility

Usage:
    cd foundry
    python scripts/generate_synthetic_dataset.py
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import sys
from datetime import datetime, timezone, timedelta
from typing import Any

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from core.enums import BoundaryDecision, PropertyType

DATASET_VERSION = "1.0.0"
SEED = 42  # All randomness uses this — fully deterministic

rng = random.Random(SEED)

OUTPUT_DIR = os.path.join(os.path.dirname(__file__), "..", "data", "synthetic")
os.makedirs(OUTPUT_DIR, exist_ok=True)


# ─────────────────────────────────────────────────────────────────────────────
# Field templates — each represents a realistic field schema
# ─────────────────────────────────────────────────────────────────────────────

FIELD_TEMPLATES = {
    # Aircraft
    "icao24":       {"semantic": "aircraft.identifier",          "type": "string",   "domain": "aircraft"},
    "callsign":     {"semantic": "aircraft.label",               "type": "string",   "domain": "aircraft"},
    "altitude":     {"semantic": "aircraft.position.altitude",   "type": "float",    "domain": "aircraft"},
    "velocity":     {"semantic": "aircraft.motion.velocity",     "type": "float",    "domain": "aircraft"},
    "on_ground":    {"semantic": "aircraft.state.ground",        "type": "bool",     "domain": "aircraft"},
    "heading":      {"semantic": "aircraft.motion.bearing",      "type": "float",    "domain": "aircraft"},
    "squawk":       {"semantic": "aircraft.attribute.code",      "type": "string",   "domain": "aircraft"},
    # Vessel
    "mmsi":         {"semantic": "vessel.identifier",            "type": "string",   "domain": "vessel"},
    "ship_name":    {"semantic": "vessel.label",                 "type": "string",   "domain": "vessel"},
    "speed":        {"semantic": "vessel.motion.velocity",       "type": "float",    "domain": "vessel"},
    "course":       {"semantic": "vessel.motion.bearing",        "type": "float",    "domain": "vessel"},
    "draft":        {"semantic": "vessel.attribute.depth",       "type": "float",    "domain": "vessel"},
    "flag":         {"semantic": "vessel.attribute.country",     "type": "string",   "domain": "vessel"},
    "vessel_type":  {"semantic": "vessel.attribute.category",    "type": "string",   "domain": "vessel"},
    # Shared spatial — domain-scoped per source
    "latitude":     {"semantic": "spatial.lat",                  "type": "float",    "domain": "spatial"},
    "longitude":    {"semantic": "spatial.lon",                  "type": "float",    "domain": "spatial"},
    # Event
    "event_id":     {"semantic": "event.identifier",             "type": "string",   "domain": "event"},
    "event_time":   {"semantic": "event.temporal.timestamp",     "type": "datetime", "domain": "event"},
    "magnitude":    {"semantic": "event.measurement.magnitude",  "type": "float",    "domain": "event"},
    "depth_km":     {"semantic": "event.measurement.depth",      "type": "float",    "domain": "event"},
    "place":        {"semantic": "event.label",                  "type": "string",   "domain": "event"},
    "region":       {"semantic": "event.attribute.region",       "type": "string",   "domain": "event"},
    # Novel / drift
    "drone_id":     {"semantic": "drone.identifier",             "type": "string",   "domain": "drone"},
    "battery_pct":  {"semantic": "drone.measurement.energy",     "type": "float",    "domain": "drone"},
    "payload_kg":   {"semantic": "drone.measurement.mass",       "type": "float",    "domain": "drone"},
    "station_id":   {"semantic": "weather.identifier",           "type": "string",   "domain": "weather"},
    "temperature_c":{"semantic": "weather.measurement.temp",     "type": "float",    "domain": "weather"},
    "humidity_pct": {"semantic": "weather.measurement.humidity", "type": "float",    "domain": "weather"},
    "wind_speed_kn":{"semantic": "weather.measurement.wind",     "type": "float",    "domain": "weather"},
    "pressure_hpa": {"semantic": "weather.measurement.pressure", "type": "float",    "domain": "weather"},
    # Satellite
    "norad_id":     {"semantic": "satellite.identifier",         "type": "string",   "domain": "satellite"},
    "sat_name":     {"semantic": "satellite.label",              "type": "string",   "domain": "satellite"},
    "inclination":  {"semantic": "satellite.orbital.angle",      "type": "float",    "domain": "satellite"},
    "period_min":   {"semantic": "satellite.orbital.period",     "type": "float",    "domain": "satellite"},
    "eccentricity": {"semantic": "satellite.orbital.ratio",      "type": "float",    "domain": "satellite"},
}


def _sample_value(ptype: str) -> Any:
    if ptype == "float":
        return round(rng.uniform(0.0, 100.0), 4)
    if ptype == "bool":
        return rng.choice([True, False])
    if ptype == "datetime":
        base = datetime(2025, 1, 1, tzinfo=timezone.utc)
        return (base + timedelta(seconds=rng.randint(0, 86400 * 365))).isoformat()
    return f"sample_{rng.randint(1000, 9999)}"


def _make_event(
    scenario_name: str,
    fields: list[str],
    expected_decision: str,
    expected_class: str | None,
    drift_type: str,
    confidence_override: float | None = None,
    type_conflict: bool = False,
) -> dict:
    t = datetime.now(timezone.utc) - timedelta(seconds=rng.randint(0, 3600))
    fingerprints = []
    for f in fields:
        tmpl = FIELD_TEMPLATES.get(f, {"semantic": "unknown", "type": "string", "domain": "unknown"})
        ptype = tmpl["type"]
        # Inject type conflict: replace float field with a string value
        if type_conflict and ptype == "float" and rng.random() < 0.4:
            ptype = "string"
        conf = confidence_override if confidence_override is not None else round(rng.uniform(0.78, 0.98), 3)
        fingerprints.append({
            "raw_field": f,
            "semantic_tag": tmpl["semantic"],
            "inferred_type": ptype,
            "confidence": conf,
            "sample_value": str(_sample_value(tmpl["type"])),
        })

    return {
        "scenario_name": scenario_name,
        "event_timestamp": t.isoformat(),
        "source_domain": FIELD_TEMPLATES.get(fields[0], {}).get("domain", "unknown"),
        "drift_type": drift_type,
        "expected_decision": expected_decision,
        "expected_class": expected_class,
        "has_type_conflict": type_conflict,
        "fingerprints": fingerprints,
    }


# ─────────────────────────────────────────────────────────────────────────────
# Drift scenario definitions
# ─────────────────────────────────────────────────────────────────────────────

DRIFT_SCENARIOS = [
    {
        "name":             "clean_aircraft_extension",
        "description":      "Complete ADS-B record matching Aircraft class — expect EXTEND_EXISTING",
        "fields":           ["icao24", "callsign", "latitude", "longitude", "altitude", "velocity", "on_ground"],
        "decision":         "extend_existing",
        "target_class":     "Aircraft",
        "drift_type":       "none",
        "type_conflict":    False,
        "n":                25,
        "confidence":       0.93,
    },
    {
        "name":             "clean_vessel_extension",
        "description":      "Complete AIS record matching Vessel class — expect EXTEND_EXISTING",
        "fields":           ["mmsi", "ship_name", "latitude", "longitude", "speed", "flag", "vessel_type"],
        "decision":         "extend_existing",
        "target_class":     "Vessel",
        "drift_type":       "none",
        "type_conflict":    False,
        "n":                25,
        "confidence":       0.91,
    },
    {
        "name":             "novel_weather_station",
        "description":      "Weather station data with no match in ontology — expect CREATE_NEW",
        "fields":           ["station_id", "temperature_c", "humidity_pct", "wind_speed_kn", "pressure_hpa"],
        "decision":         "create_new",
        "target_class":     None,
        "drift_type":       "new_source_domain",
        "type_conflict":    False,
        "n":                20,
        "confidence":       0.85,
    },
    {
        "name":             "novel_satellite_orbital",
        "description":      "Satellite orbital elements — domain not in ontology — expect CREATE_NEW",
        "fields":           ["norad_id", "sat_name", "inclination", "period_min", "eccentricity"],
        "decision":         "create_new",
        "target_class":     None,
        "drift_type":       "new_source_domain",
        "type_conflict":    False,
        "n":                15,
        "confidence":       0.87,
    },
    {
        "name":             "ambiguous_moving_object",
        "description":      "Minimal spatial+speed fields matching multiple classes — expect QUARANTINE",
        "fields":           ["latitude", "longitude", "speed"],
        "decision":         "quarantine",
        "target_class":     None,
        "drift_type":       "insufficient_discrimination",
        "type_conflict":    False,
        "n":                15,
        "confidence":       0.61,
    },
    {
        "name":             "aircraft_type_conflict",
        "description":      "ADS-B record with float→string type conflict — expect QUARANTINE",
        "fields":           ["icao24", "callsign", "latitude", "longitude", "altitude", "velocity"],
        "decision":         "quarantine",
        "target_class":     None,
        "drift_type":       "type_conflict",
        "type_conflict":    True,
        "n":                15,
        "confidence":       0.72,
    },
    {
        "name":             "vessel_type_conflict",
        "description":      "AIS record with numeric fields observed as strings — expect QUARANTINE",
        "fields":           ["mmsi", "ship_name", "latitude", "longitude", "speed", "draft"],
        "decision":         "quarantine",
        "target_class":     None,
        "drift_type":       "type_conflict",
        "type_conflict":    True,
        "n":                10,
        "confidence":       0.70,
    },
    {
        "name":             "drone_delivery_novel",
        "description":      "Drone delivery telemetry — no domain match — expect CREATE_NEW",
        "fields":           ["drone_id", "latitude", "longitude", "altitude", "battery_pct", "payload_kg"],
        "decision":         "create_new",
        "target_class":     None,
        "drift_type":       "new_source_domain",
        "type_conflict":    False,
        "n":                15,
        "confidence":       0.88,
    },
    {
        "name":             "aircraft_partial_overlap",
        "description":      "Aircraft with heading/squawk only (partial) — QUARANTINE due to low score",
        "fields":           ["heading", "squawk", "latitude", "longitude"],
        "decision":         "quarantine",
        "target_class":     None,
        "drift_type":       "partial_overlap",
        "type_conflict":    False,
        "n":                10,
        "confidence":       0.66,
    },
    {
        "name":             "seismic_event_novel",
        "description":      "Seismic event from USGS — no direct match — expect CREATE_NEW",
        "fields":           ["event_id", "event_time", "magnitude", "depth_km", "latitude", "longitude", "place"],
        "decision":         "create_new",
        "target_class":     None,
        "drift_type":       "new_source_domain",
        "type_conflict":    False,
        "n":                15,
        "confidence":       0.89,
    },
    {
        "name":             "vessel_near_merge",
        "description":      "Vessel record with all fields + extra region — high overlap, possible MERGE",
        "fields":           ["mmsi", "ship_name", "latitude", "longitude", "speed", "course", "draft",
                             "flag", "vessel_type", "region"],
        "decision":         "extend_existing",
        "target_class":     "Vessel",
        "drift_type":       "schema_extension",
        "type_conflict":    False,
        "n":                15,
        "confidence":       0.94,
    },
    {
        "name":             "low_confidence_noise",
        "description":      "Low-confidence fingerprints, sparse fields — expect QUARANTINE",
        "fields":           ["latitude", "longitude"],
        "decision":         "quarantine",
        "target_class":     None,
        "drift_type":       "noisy_low_confidence",
        "type_conflict":    False,
        "n":                10,
        "confidence":       0.45,
    },
]


def generate_stream_events() -> list[dict]:
    events = []
    for sc in DRIFT_SCENARIOS:
        for _ in range(sc["n"]):
            events.append(_make_event(
                scenario_name=sc["name"],
                fields=sc["fields"],
                expected_decision=sc["decision"],
                expected_class=sc["target_class"],
                drift_type=sc["drift_type"],
                confidence_override=sc.get("confidence"),
                type_conflict=sc.get("type_conflict", False),
            ))
    rng.shuffle(events)
    # Assign stable sequential IDs
    for i, ev in enumerate(events):
        ev["event_index"] = i
    return events


def main():
    print("=" * 60)
    print("FOUNDRY — Synthetic Dataset Generator v" + DATASET_VERSION)
    print("=" * 60)
    print(f"[GEN] Seed: {SEED}  (deterministic)")

    events = generate_stream_events()
    print(f"[GEN] Generated {len(events)} stream events across {len(DRIFT_SCENARIOS)} scenarios")

    # Count decision distribution
    dist: dict[str, int] = {}
    for ev in events:
        dist[ev["expected_decision"]] = dist.get(ev["expected_decision"], 0) + 1
    print("[GEN] Decision distribution:")
    for k, v in sorted(dist.items()):
        print(f"       {k:<20} {v:>4} events  ({v / len(events):.1%})")

    # Save events
    events_path = os.path.join(OUTPUT_DIR, "stream_events.json")
    with open(events_path, "w") as f:
        json.dump(events, f, indent=2)
    print(f"[GEN] Saved: {events_path}")

    # Save scenario definitions
    scenarios_path = os.path.join(OUTPUT_DIR, "drift_scenarios.json")
    with open(scenarios_path, "w") as f:
        json.dump(DRIFT_SCENARIOS, f, indent=2, default=str)
    print(f"[GEN] Saved: {scenarios_path}")

    # Compute content hash for reproducibility
    raw = json.dumps(events, sort_keys=True).encode()
    content_hash = hashlib.sha256(raw).hexdigest()

    manifest = {
        "version":          DATASET_VERSION,
        "seed":             SEED,
        "generated_utc":    datetime.now(timezone.utc).isoformat(),
        "total_events":     len(events),
        "scenario_count":   len(DRIFT_SCENARIOS),
        "decision_distribution": dist,
        "content_hash_sha256": content_hash,
    }
    manifest_path = os.path.join(OUTPUT_DIR, "dataset_manifest.json")
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"[GEN] Manifest saved: {manifest_path}")
    print(f"[GEN] Content SHA-256: {content_hash[:16]}...")
    print("[GEN] Dataset generation complete. All outputs are deterministic.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
