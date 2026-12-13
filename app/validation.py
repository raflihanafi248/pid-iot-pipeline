"""Aturan data quality untuk pesan sensor (lihat docs/data-contract.md).

Fungsi validate() mengembalikan (data_bersih, None) jika valid,
atau (None, alasan) jika ditolak. Aturan yang sama nanti dipakai ulang di Spark.
"""
import json
from datetime import datetime, timedelta, timezone

REQUIRED = ["msg_id", "sensor_id", "room", "rack", "ts", "temperature", "humidity", "battery"]
RANGES = {
    "temperature": (-10.0, 60.0),   # di luar ini mustahil untuk ruang server
    "humidity": (0.0, 100.0),
    "battery": (0, 100),
}
MAX_FUTURE = timedelta(minutes=5)


def validate(raw: bytes | str) -> tuple[dict | None, str | None]:
    try:
        msg = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None, "invalid_json"
    if not isinstance(msg, dict):
        return None, "invalid_json"

    for field in REQUIRED:
        if field not in msg:
            return None, f"missing_{field}"
        if msg[field] is None:
            return None, f"null_{field}"

    try:
        ts = datetime.fromisoformat(str(msg["ts"]))
    except ValueError:
        return None, "invalid_timestamp"
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    if ts > datetime.now(timezone.utc) + MAX_FUTURE:
        return None, "future_timestamp"

    clean = {
        "msg_id": str(msg["msg_id"]),
        "sensor_id": str(msg["sensor_id"]).strip().upper(),
        "room": str(msg["room"]).strip().upper(),
        "rack": str(msg["rack"]).strip().upper(),
        "ts": ts,
    }
    for field, (lo, hi) in RANGES.items():
        try:
            value = float(msg[field])
        except (TypeError, ValueError):
            return None, f"non_numeric_{field}"
        if not lo <= value <= hi:
            return None, f"out_of_range_{field}"
        clean[field] = int(value) if field == "battery" else round(value, 2)

    return clean, None
