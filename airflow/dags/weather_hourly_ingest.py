"""DAG batch per jam: cuaca luar ruangan (Open-Meteo) -> MinIO raw -> PostgreSQL weather_hourly.

Urutan task:
  fetch_raw  : panggil API Open-Meteo, simpan respons mentah (JSON) ke MinIO raw/weather/...
  load       : baca file mentah dari MinIO, validasi, upsert ke tabel weather_hourly

Retry 3x dengan jeda 2 menit. Jika tetap gagal, notify_failure mengirim notifikasi.
"""
import io
import json
import logging
import os
from datetime import datetime, timedelta, timezone

import requests
from airflow.sdk import dag, task
from psycopg2.extras import execute_values

from pid_helpers import RAW_BUCKET, minio_client, notify_failure, pg_connect

log = logging.getLogger("weather")

LAT = float(os.getenv("WEATHER_LAT", "-7.98"))     # Malang
LON = float(os.getenv("WEATHER_LON", "112.63"))
LOCATION = os.getenv("WEATHER_LOCATION", "Malang")
API_URL = os.getenv("WEATHER_API_URL", "https://api.open-meteo.com/v1/forecast")

DEFAULT_ARGS = {
    "owner": "kelompok-pid",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": notify_failure,
}


@dag(
    dag_id="weather_hourly_ingest",
    description="Ambil cuaca luar ruangan per jam dari Open-Meteo",
    schedule="5 * * * *",          # setiap jam, menit ke-5
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["batch", "weather", "tahap3"],
)
def weather_hourly_ingest():

    @task
    def fetch_raw() -> str:
        params = {
            "latitude": LAT, "longitude": LON,
            "hourly": "temperature_2m,relative_humidity_2m",
            "past_days": 1, "forecast_days": 1, "timezone": "UTC",
        }
        resp = requests.get(API_URL, params=params, timeout=30)
        resp.raise_for_status()             # error HTTP -> task gagal -> retry
        body = resp.content
        now = datetime.now(timezone.utc)
        key = f"weather/date={now:%Y-%m-%d}/hour={now:%H}/openmeteo-{now:%Y%m%dT%H%M%S}.json"
        minio_client().put_object(RAW_BUCKET, key, io.BytesIO(body), len(body),
                                  content_type="application/json")
        log.info("Respons mentah tersimpan di s3://%s/%s (%d byte)", RAW_BUCKET, key, len(body))
        return key

    @task
    def load(key: str) -> dict:
        obj = minio_client().get_object(RAW_BUCKET, key)
        try:
            data = json.loads(obj.read())
        finally:
            obj.close()
            obj.release_conn()

        hourly = data.get("hourly") or {}
        times = hourly.get("time") or []
        temps = hourly.get("temperature_2m") or []
        hums = hourly.get("relative_humidity_2m") or []
        if not times:
            raise ValueError("Respons Open-Meteo tidak berisi data hourly")

        now = datetime.now(timezone.utc)
        rows, rejected = [], 0
        for t, temp, hum in zip(times, temps, hums):
            ts = datetime.fromisoformat(t).replace(tzinfo=timezone.utc)
            if ts > now:
                continue                     # lewati jam yang masih prakiraan
            if temp is None or hum is None or not (-50 <= temp <= 60) or not (0 <= hum <= 100):
                rejected += 1
                continue
            rows.append((ts, LOCATION, round(temp, 2), round(hum, 2)))

        with pg_connect() as conn, conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO weather_hourly (ts, location, temperature, humidity) VALUES %s
                ON CONFLICT (ts, location) DO UPDATE
                SET temperature = EXCLUDED.temperature, humidity = EXCLUDED.humidity
            """, rows)
        result = {"loaded": len(rows), "rejected": rejected}
        log.info("weather_hourly diperbarui: %s", result)
        return result

    load(fetch_raw())


weather_hourly_ingest()
