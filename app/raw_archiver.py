"""Raw archiver: Kafka sensor.raw -> MinIO (raw zone / data lake).

Semua pesan disimpan APA ADANYA (termasuk yang rusak) dalam file JSON Lines,
dipartisi per tanggal dan jam:
    raw/sensors/date=YYYY-MM-DD/hour=HH/part-<waktu>-<id>.jsonl

Tujuannya: data asli selalu bisa dibaca ulang (reprocessing) kalau ada
kesalahan di tahap pemrosesan. Offset Kafka baru di-commit setelah file
berhasil tersimpan di MinIO, jadi kalau MinIO mati tidak ada data yang hilang.
"""
import io
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaError
from minio import Minio
from prometheus_client import Counter, Gauge

from common import env, get_logger, start_metrics

log = get_logger("raw-archiver")

ARCHIVED = Counter("pid_archiver_archived_total", "Pesan mentah yang tersimpan di MinIO")
UPLOAD_FAIL = Counter("pid_archiver_upload_failures_total", "Kegagalan upload ke MinIO")
BUFFER = Gauge("pid_archiver_buffer_messages", "Pesan yang tertahan di memori menunggu upload")

KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = env("KAFKA_TOPIC_RAW", "sensor.raw")
MINIO_ENDPOINT = env("MINIO_ENDPOINT", "minio:9000")
BUCKET = env("MINIO_BUCKET_RAW", "raw")
FLUSH_SEC = float(env("ARCHIVE_FLUSH_SEC", "60"))
FLUSH_MAX = int(env("ARCHIVE_FLUSH_MAX", "1000"))
MAX_BUFFER = 50_000   # batas aman memori kalau MinIO lama mati


def connect_minio() -> Minio:
    client = Minio(
        MINIO_ENDPOINT,
        access_key=env("MINIO_ROOT_USER"),
        secret_key=env("MINIO_ROOT_PASSWORD"),
        secure=False,
    )
    while True:
        try:
            if not client.bucket_exists(BUCKET):
                client.make_bucket(BUCKET)
                log.info("Bucket '%s' dibuat", BUCKET)
            log.info("Terhubung ke MinIO %s, bucket '%s'", MINIO_ENDPOINT, BUCKET)
            return client
        except Exception as e:  # MinIO belum siap
            log.warning("MinIO belum siap (%s), coba lagi 3 detik...", e)
            time.sleep(3)


def upload(client: Minio, lines: list[bytes]) -> str:
    now = datetime.now(timezone.utc)
    key = (f"sensors/date={now:%Y-%m-%d}/hour={now:%H}/"
           f"part-{now:%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:8]}.jsonl")
    data = b"\n".join(lines) + b"\n"
    client.put_object(BUCKET, key, io.BytesIO(data), len(data),
                      content_type="application/x-ndjson")
    return key


def main() -> None:
    start_metrics(log)
    client = connect_minio()
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "raw-archiver",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([KAFKA_TOPIC])
    log.info("Mengarsipkan topic '%s' ke MinIO setiap %.0f detik", KAFKA_TOPIC, FLUSH_SEC)

    buffer: list[bytes] = []
    last_flush = time.monotonic()
    total = 0
    try:
        while True:
            if len(buffer) < MAX_BUFFER:
                for m in consumer.consume(num_messages=500, timeout=1.0):
                    if m.error():
                        if m.error().code() != KafkaError._PARTITION_EOF:
                            log.error("Kafka error: %s", m.error())
                        continue
                    buffer.append(m.value().replace(b"\n", b" "))
            else:
                time.sleep(1)

            BUFFER.set(len(buffer))
            due = time.monotonic() - last_flush >= FLUSH_SEC or len(buffer) >= FLUSH_MAX
            if buffer and due:
                try:
                    key = upload(client, buffer)
                    consumer.commit(asynchronous=False)
                    total += len(buffer)
                    ARCHIVED.inc(len(buffer))
                    log.info("Tersimpan %d pesan -> s3://%s/%s (total %d)",
                             len(buffer), BUCKET, key, total)
                    buffer.clear()
                except Exception as e:  # MinIO mati / jaringan putus
                    UPLOAD_FAIL.inc()
                    log.error("Gagal upload ke MinIO (%s). Data ditahan (%d pesan), coba lagi.",
                              e, len(buffer))
                last_flush = time.monotonic()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
