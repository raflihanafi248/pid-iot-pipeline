"""REST API hasil pipeline (data serving) untuk aplikasi/sistem lain.

Dokumentasi interaktif (Swagger): http://localhost:8000/docs
Semua endpoint data membutuhkan header  X-API-Key: <API_KEY di .env>
"""
import os
import time
from contextlib import contextmanager
from datetime import date
from typing import Optional

import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Security
from fastapi.security import APIKeyHeader
from prometheus_client import Counter, Histogram, make_asgi_app

API_KEY = os.getenv("API_KEY", "")
api_key_header = APIKeyHeader(name="X-API-Key", auto_error=False)

app = FastAPI(
    title="IoT Server Room Monitoring API",
    description="Akses data hasil pipeline: pembacaan sensor, agregasi Spark, alert, "
                "ringkasan harian Airflow, cuaca, dan kualitas data.",
    version="1.0.0",
)


# ---------- Metrik Prometheus (/metrics) ----------
REQUESTS = Counter("pid_api_requests_total", "Jumlah request API", ["path", "status"])
REQ_LATENCY = Histogram("pid_api_request_seconds", "Waktu respons API", ["path"])
app.mount("/metrics", make_asgi_app())


@app.middleware("http")
async def metrics_middleware(request: Request, call_next):
    start = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    path = getattr(route, "path", "other")      # pakai template (/sensors/{sensor_id}/readings)
    if not request.url.path.startswith("/metrics"):
        REQUESTS.labels(path, str(response.status_code)).inc()
        REQ_LATENCY.labels(path).observe(time.perf_counter() - start)
    return response


def require_key(key: Optional[str] = Security(api_key_header)) -> None:
    if API_KEY and key != API_KEY:
        raise HTTPException(status_code=401, detail="API key tidak valid atau tidak dikirim")


@contextmanager
def db():
    conn = psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB"),
        user=os.getenv("POSTGRES_USER"),
        password=os.getenv("POSTGRES_PASSWORD"),
        connect_timeout=5,
    )
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
    finally:
        conn.close()


def query(sql: str, params: tuple = ()) -> list[dict]:
    try:
        with db() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    except psycopg2.OperationalError as e:
        raise HTTPException(status_code=503, detail=f"Database tidak tersedia: {e}") from e


@app.get("/health", tags=["status"])
def health():
    """Cek API dan koneksi database (tanpa API key, untuk monitoring)."""
    try:
        query("SELECT 1 AS ok")
        return {"status": "ok", "database": "ok"}
    except HTTPException:
        return {"status": "degraded", "database": "down"}


@app.get("/sensors/latest", tags=["sensor"], dependencies=[Depends(require_key)])
def sensors_latest():
    """Pembacaan terakhir setiap sensor."""
    return query("""
        SELECT DISTINCT ON (sensor_id) sensor_id, room, rack, ts, temperature, humidity, battery
        FROM sensor_readings ORDER BY sensor_id, ts DESC""")


@app.get("/sensors/{sensor_id}/readings", tags=["sensor"], dependencies=[Depends(require_key)])
def sensor_readings(sensor_id: str, minutes: int = Query(60, ge=1, le=1440)):
    """Riwayat pembacaan satu sensor (default 60 menit terakhir)."""
    rows = query("""
        SELECT ts, temperature, humidity, battery FROM sensor_readings
        WHERE sensor_id = %s AND ts > now() - make_interval(mins => %s)
        ORDER BY ts""", (sensor_id.upper(), minutes))
    if not rows:
        raise HTTPException(status_code=404, detail=f"Tidak ada data untuk sensor {sensor_id}")
    return rows


@app.get("/aggregates/1min", tags=["stream processing"], dependencies=[Depends(require_key)])
def aggregates_1min(sensor_id: Optional[str] = None, minutes: int = Query(60, ge=1, le=1440)):
    """Hasil windowing Spark Streaming (rata-rata/min/maks per menit)."""
    sql = """SELECT sensor_id, window_start, window_end, avg_temp, min_temp, max_temp,
                    avg_humidity, n_readings
             FROM sensor_agg_1min WHERE window_start > now() - make_interval(mins => %s)"""
    params: tuple = (minutes,)
    if sensor_id:
        sql += " AND sensor_id = %s"
        params += (sensor_id.upper(),)
    return query(sql + " ORDER BY window_start DESC, sensor_id", params)


@app.get("/alerts", tags=["stream processing"], dependencies=[Depends(require_key)])
def alerts(limit: int = Query(20, ge=1, le=500), alert_type: Optional[str] = None):
    """Alert terbaru (HIGH_TEMP, LOW_TEMP, HUMIDITY, LOW_BATTERY)."""
    sql = "SELECT sensor_id, ts, alert_type, value, message FROM sensor_alerts"
    params: tuple = ()
    if alert_type:
        sql += " WHERE alert_type = %s"
        params = (alert_type.upper(),)
    return query(sql + " ORDER BY ts DESC LIMIT %s", params + (limit,))


@app.get("/summary/daily", tags=["batch processing"], dependencies=[Depends(require_key)])
def summary_daily(day: Optional[date] = None):
    """Ringkasan harian per sensor dari DAG Airflow (default: tanggal terbaru)."""
    if day is None:
        return query("""SELECT * FROM sensor_daily_summary
                        WHERE day = (SELECT max(day) FROM sensor_daily_summary) ORDER BY sensor_id""")
    return query("SELECT * FROM sensor_daily_summary WHERE day = %s ORDER BY sensor_id", (day,))


@app.get("/weather", tags=["batch processing"], dependencies=[Depends(require_key)])
def weather(hours: int = Query(24, ge=1, le=168)):
    """Cuaca luar ruangan per jam (Open-Meteo, diambil Airflow)."""
    return query("""SELECT ts, location, temperature, humidity FROM weather_hourly
                    WHERE ts > now() - make_interval(hours => %s) ORDER BY ts""", (hours,))


@app.get("/quality", tags=["data quality"], dependencies=[Depends(require_key)])
def quality():
    """Kualitas data: valid vs ditolak (stream, 24 jam) dan laporan batch terakhir."""
    stream = query("""
        SELECT (SELECT count(*) FROM sensor_readings WHERE ts > now() - interval '24 hours') AS valid_24h,
               (SELECT count(*) FROM sensor_quarantine WHERE received_at > now() - interval '24 hours') AS rejected_24h""")[0]
    reasons = query("""SELECT reason, count(*) AS total FROM sensor_quarantine
                       WHERE received_at > now() - interval '24 hours' GROUP BY reason ORDER BY total DESC""")
    try:
        batch = query("SELECT * FROM batch_quality_report ORDER BY created_at DESC LIMIT 5")
    except psycopg2.Error:          # tabel belum ada (batch harian belum pernah jalan)
        batch = []
    return {"stream_24h": stream, "rejected_reasons_24h": reasons, "batch_reports": batch}
