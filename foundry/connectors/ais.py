from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timedelta


AIS_SAMPLE_RECORDS = [
    {
        "mmsi": "123456789",
        "ship_name": "OCEAN STAR",
        "latitude": 13.0827,
        "longitude": 80.2707,
        "speed": 12.5,
        "course": 245.0,
        "heading": 248.0,
        "status": "underway",
        "ship_type": "cargo",
        "flag": "IN",
        "draught": 8.5,
        "destination": "CHENNAI",
        "eta": "2026-03-28T06:00:00Z",
        "timestamp": 1742900000,
    },
    {
        "mmsi": "987654321",
        "ship_name": "BLUE TANKER",
        "latitude": 25.2744,
        "longitude": 55.2962,
        "speed": 14.1,
        "course": 178.0,
        "heading": 179.0,
        "status": "underway",
        "ship_type": "tanker",
        "flag": "AE",
        "draught": 11.0,
        "destination": "FUJAIRAH",
        "eta": "2026-03-29T09:30:00Z",
        "timestamp": 1742900300,
    },
    {
        "mmsi": "246813579",
        "ship_name": "PACIFIC QUEEN",
        "latitude": 1.2903,
        "longitude": 103.8519,
        "speed": 18.2,
        "course": 312.0,
        "heading": 310.0,
        "status": "underway",
        "ship_type": "passenger",
        "flag": "SG",
        "draught": 7.1,
        "destination": "SINGAPORE",
        "eta": "2026-03-27T18:45:00Z",
        "timestamp": 1742900600,
    },
    {
        "mmsi": "135792468",
        "ship_name": "SEA GUARD",
        "latitude": 36.2048,
        "longitude": 138.2529,
        "speed": 20.0,
        "course": 95.0,
        "heading": 98.0,
        "status": "patrol",
        "ship_type": "military",
        "flag": "JP",
        "draught": 6.2,
        "destination": "YOKOSUKA",
        "eta": "2026-03-30T03:20:00Z",
        "timestamp": 1742900900,
    },
    {
        "mmsi": "112233445",
        "ship_name": "NORTH CARRIER",
        "latitude": 51.5074,
        "longitude": -0.1278,
        "speed": 10.7,
        "course": 35.0,
        "heading": 33.0,
        "status": "moored",
        "ship_type": "cargo",
        "flag": "GB",
        "draught": 9.3,
        "destination": "ROTTERDAM",
        "eta": "2026-03-31T12:00:00Z",
        "timestamp": 1742901200,
    },
]


def fetch_ais_batch(max_records: int = 20) -> list[dict]:
    if max_records <= len(AIS_SAMPLE_RECORDS):
        return deepcopy(AIS_SAMPLE_RECORDS[:max_records])

    records: list[dict] = []
    for index in range(max_records):
        base = deepcopy(AIS_SAMPLE_RECORDS[index % len(AIS_SAMPLE_RECORDS)])
        base["mmsi"] = str(int(base["mmsi"]) + index)
        base["ship_name"] = f"{base['ship_name']} {index + 1}"
        base["latitude"] = round(float(base["latitude"]) + ((index % 5) * 0.01), 6)
        base["longitude"] = round(float(base["longitude"]) + ((index % 7) * 0.01), 6)
        base["speed"] = round(float(base["speed"]) + ((index % 3) * 0.4), 2)
        base["timestamp"] = int(base["timestamp"]) + (index * 60)
        eta_dt = datetime.fromisoformat(base["eta"].replace("Z", "+00:00")) + timedelta(minutes=index)
        base["eta"] = eta_dt.isoformat().replace("+00:00", "Z")
        records.append(base)
    return records
