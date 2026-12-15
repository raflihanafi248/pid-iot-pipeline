"""Fungsi bantu bersama untuk semua workflow: koneksi MinIO/PostgreSQL dan notifikasi gagal."""
import logging
import os

import psycopg2
import requests
from minio import Minio

log = logging.getLogger("pid")

RAW_BUCKET = os.getenv("MINIO_BUCKET_RAW", "raw")
PROCESSED_BUCKET = os.getenv("MINIO_BUCKET_PROCESSED", "processed")


def minio_client() -> Minio:
    client = Minio(
        os.getenv("MINIO_ENDPOINT", "minio:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,
    )
    for bucket in (RAW_BUCKET, PROCESSED_BUCKET):
        if not client.bucket_exists(bucket):
            client.make_bucket(bucket)
    return client


def pg_connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    )


def send_telegram(text: str) -> bool:
    """Kirim pesan Telegram jika TELEGRAM_BOT_TOKEN & TELEGRAM_CHAT_ID diisi di .env."""
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()
    if not token or not chat_id:
        return False
    try:
        r = requests.post(f"https://api.telegram.org/bot{token}/sendMessage",
                          json={"chat_id": chat_id, "text": text}, timeout=10)
        return r.ok
    except requests.RequestException:
        return False


def notify_failure(context) -> None:
    """Dipanggil Airflow saat sebuah task GAGAL (setelah semua retry habis)."""
    ti = context.get("task_instance") or context.get("ti")
    dag_id = getattr(ti, "dag_id", "?")
    task_id = getattr(ti, "task_id", "?")
    run_id = getattr(ti, "run_id", "?")
    err = context.get("exception")
    text = (f"[PID Pipeline] TASK GAGAL\n"
            f"DAG: {dag_id}\nTask: {task_id}\nRun: {run_id}\nError: {err}")
    sent = send_telegram(text)
    log.error("NOTIFIKASI GAGAL%s:\n%s", " (terkirim ke Telegram)" if sent else "", text)
