from __future__ import annotations

import json
from datetime import datetime
from io import BytesIO
from typing import Any
from uuid import uuid4


def write_rescue_object(
    minio_conn,
    source_name: str,
    class_name: str,
    field_name: str,
    raw_value: Any,
    reason: str,
    record: dict[str, Any],
) -> str:
    safe_field = field_name.replace(" ", "_").replace("/", "_").lower()
    object_name = (
        f"rescue/{datetime.utcnow().strftime('%Y/%m/%d')}/"
        f"{source_name}_{class_name}_{safe_field}_{uuid4().hex}.json"
    )
    payload = {
        "source": source_name,
        "class_name": class_name,
        "field_name": field_name,
        "raw_value": raw_value,
        "reason": reason,
        "timestamp": datetime.utcnow().isoformat(),
        "record": record,
    }
    data = json.dumps(payload).encode("utf-8")
    client = minio_conn.get_client()
    client.put_object(
        bucket_name=minio_conn.bucket,
        object_name=object_name,
        data=BytesIO(data),
        length=len(data),
        content_type="application/json",
    )
    return object_name
