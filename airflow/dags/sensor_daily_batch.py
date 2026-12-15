"""DAG batch harian: raw zone (MinIO) -> validasi & cleaning -> processed zone -> ringkasan harian.

Urutan task (masing-masing bergantung pada task sebelumnya):
  resolve_date  : tentukan tanggal yang diproses
                  (dijadwalkan -> kemarin; dijalankan manual -> hari ini, agar mudah didemokan)
  check_raw     : pastikan file mentah tanggal itu ada di MinIO (kalau tidak -> gagal, retry)
  clean         : baca semua JSONL mentah, validasi tiap baris (aturan sama dengan stream),
                  buang duplikat, simpan data bersih ke processed zone (CSV),
                  catat laporan kualitas data (sebelum vs sesudah) ke batch_quality_report.
                  Jika persentase data valid < DQ_MIN_VALID_RATIO -> task gagal (quality gate).
  aggregate     : hitung ringkasan harian per sensor -> upsert sensor_daily_summary
"""
import io
import json
import logging
import os
from collections import Counter
from datetime import datetime, timedelta, timezone

import pandas as pd
from airflow.sdk import dag, get_current_context, task
from psycopg2.extras import execute_values

from pid_helpers import PROCESSED_BUCKET, RAW_BUCKET, minio_client, notify_failure, pg_connect
from validation import validate

log = logging.getLogger("daily-batch")

HIGH_TEMP = float(os.getenv("ALERT_HIGH_TEMP", "27"))
SEND_INTERVAL_SEC = float(os.getenv("SEND_INTERVAL_SEC", "5"))
MIN_VALID_RATIO = float(os.getenv("DQ_MIN_VALID_RATIO", "0.80"))

DEFAULT_ARGS = {
    "owner": "kelompok-pid",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": notify_failure,
}

REPORT_DDL = """
CREATE TABLE IF NOT EXISTS batch_quality_report (
    run_date      DATE        NOT NULL,
    dag_run_id    TEXT        NOT NULL,
    total_raw     INTEGER     NOT NULL,
    valid         INTEGER     NOT NULL,
    invalid       INTEGER     NOT NULL,
    duplicates    INTEGER     NOT NULL,
    valid_ratio   NUMERIC(5,4),
    reasons       JSONB,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_date, dag_run_id)
)
"""


@dag(
    dag_id="sensor_daily_batch",
    description="ETL harian data sensor dari raw zone MinIO ke ringkasan harian PostgreSQL",
    schedule="30 0 * * *",          # setiap hari 00:30 UTC (07:30 WIB)
    start_date=datetime(2026, 12, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["batch", "etl", "data-quality", "tahap3"],
)
def sensor_daily_batch():

    @task
    def resolve_date() -> str:
        ctx = get_current_context()
        run_type = str(getattr(ctx.get("dag_run"), "run_type", "manual")).lower()
        today = datetime.now(timezone.utc).date()
        target = today if "manual" in run_type else today - timedelta(days=1)
        log.info("Jenis run: %s -> memproses tanggal %s", run_type, target)
        return target.isoformat()

    @task
    def check_raw(run_date: str) -> int:
        prefix = f"sensors/date={run_date}/"
        n = sum(1 for _ in minio_client().list_objects(RAW_BUCKET, prefix=prefix, recursive=True))
        if n == 0:
            raise FileNotFoundError(f"Tidak ada data mentah di s3://{RAW_BUCKET}/{prefix}")
        log.info("Ditemukan %d file mentah di s3://%s/%s", n, RAW_BUCKET, prefix)
        return n

    @task
    def clean(run_date: str) -> dict:
        client = minio_client()
        prefix = f"sensors/date={run_date}/"
        total, reasons, rows = 0, Counter(), []
        for obj in client.list_objects(RAW_BUCKET, prefix=prefix, recursive=True):
            resp = client.get_object(RAW_BUCKET, obj.object_name)
            try:
                for line in resp.read().splitlines():
                    if not line.strip():
                        continue
                    total += 1
                    record, reason = validate(line)
                    if reason:
                        reasons[reason] += 1
                    else:
                        rows.append(record)
            finally:
                resp.close()
                resp.release_conn()

        df = pd.DataFrame(rows)
        before = len(df)
        if not df.empty:
            df = df.drop_duplicates(subset="msg_id")
            # simpan hanya data milik tanggal tsb (berdasarkan waktu pengukuran)
            df["ts"] = pd.to_datetime(df["ts"], utc=True)
            df = df[df["ts"].dt.strftime("%Y-%m-%d") == run_date]
        duplicates = before - len(df) if before else 0
        if duplicates:
            reasons["duplicate_or_other_day"] += duplicates

        valid = len(df)
        ratio = valid / total if total else 0.0
        stats = {"run_date": run_date, "total_raw": total, "valid": valid,
                 "invalid": total - valid, "duplicates": duplicates,
                 "valid_ratio": round(ratio, 4), "reasons": dict(reasons)}
        log.info("Laporan kualitas data: %s", stats)

        ctx = get_current_context()
        with pg_connect() as conn, conn.cursor() as cur:
            cur.execute(REPORT_DDL)
            cur.execute("""
                INSERT INTO batch_quality_report
                    (run_date, dag_run_id, total_raw, valid, invalid, duplicates, valid_ratio, reasons)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_date, dag_run_id) DO UPDATE SET
                    total_raw = EXCLUDED.total_raw, valid = EXCLUDED.valid,
                    invalid = EXCLUDED.invalid, duplicates = EXCLUDED.duplicates,
                    valid_ratio = EXCLUDED.valid_ratio, reasons = EXCLUDED.reasons
            """, (run_date, ctx["run_id"], total, valid, total - valid, duplicates,
                  round(ratio, 4), json.dumps(dict(reasons))))

        # Processed zone: data bersih siap dianalisis ulang
        csv_bytes = df.to_csv(index=False).encode()
        key = f"sensors_clean/date={run_date}/sensors_clean.csv"
        client.put_object(PROCESSED_BUCKET, key, io.BytesIO(csv_bytes), len(csv_bytes),
                          content_type="text/csv")
        log.info("Data bersih (%d baris) tersimpan di s3://%s/%s", valid, PROCESSED_BUCKET, key)

        if ratio < MIN_VALID_RATIO:
            raise ValueError(f"Quality gate gagal: hanya {ratio:.1%} data valid "
                             f"(minimum {MIN_VALID_RATIO:.0%})")
        return stats

    @task
    def aggregate(run_date: str, stats: dict) -> int:
        client = minio_client()
        key = f"sensors_clean/date={run_date}/sensors_clean.csv"
        resp = client.get_object(PROCESSED_BUCKET, key)
        try:
            df = pd.read_csv(io.BytesIO(resp.read()))
        finally:
            resp.close()
            resp.release_conn()
        if df.empty:
            log.warning("Tidak ada data bersih untuk %s", run_date)
            return 0

        df["over_limit"] = df["temperature"] > HIGH_TEMP
        g = df.groupby("sensor_id").agg(
            avg_temp=("temperature", "mean"), min_temp=("temperature", "min"),
            max_temp=("temperature", "max"), avg_humidity=("humidity", "mean"),
            over=("over_limit", "sum"), n_readings=("temperature", "size"),
        ).reset_index()
        g["minutes_over_27"] = (g["over"] * SEND_INTERVAL_SEC / 60).round().astype(int)

        values = [(run_date, r.sensor_id, round(r.avg_temp, 2), round(r.min_temp, 2),
                   round(r.max_temp, 2), round(r.avg_humidity, 2),
                   int(r.minutes_over_27), int(r.n_readings)) for r in g.itertuples()]
        with pg_connect() as conn, conn.cursor() as cur:
            execute_values(cur, """
                INSERT INTO sensor_daily_summary
                    (day, sensor_id, avg_temp, min_temp, max_temp, avg_humidity, minutes_over_27, n_readings)
                VALUES %s
                ON CONFLICT (day, sensor_id) DO UPDATE SET
                    avg_temp = EXCLUDED.avg_temp, min_temp = EXCLUDED.min_temp,
                    max_temp = EXCLUDED.max_temp, avg_humidity = EXCLUDED.avg_humidity,
                    minutes_over_27 = EXCLUDED.minutes_over_27, n_readings = EXCLUDED.n_readings
            """, values)
        log.info("sensor_daily_summary %s: %d sensor diperbarui", run_date, len(values))
        return len(values)

    run_date = resolve_date()
    stats = clean(run_date)
    check_raw(run_date) >> stats
    aggregate(run_date, stats)


sensor_daily_batch()
