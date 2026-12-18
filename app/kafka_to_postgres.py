"""Consumer sementara: Kafka sensor.raw -> validasi -> PostgreSQL.

- Pesan valid   -> tabel sensor_readings
- Pesan invalid -> tabel sensor_quarantine (beserta alasannya)
- Duplikat (msg_id sama) -> ditolak oleh PRIMARY KEY, dicatat ke quarantine sebagai 'duplicate'

Di tahap berikutnya peran ini diambil alih Spark Structured Streaming.
Offset Kafka baru di-commit SETELAH data tersimpan, jadi kalau Postgres mati
data tidak hilang: consumer akan membaca ulang setelah pulih.
"""
import time
from datetime import datetime, timezone

import psycopg2
from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError
from prometheus_client import Counter, Gauge, Histogram

from common import env, get_logger, start_metrics
from validation import validate

log = get_logger("consumer")

VALID = Counter("pid_consumer_valid_total", "Pesan valid yang tersimpan di PostgreSQL")
REJECTED = Counter("pid_consumer_rejected_total", "Pesan yang ditolak (quarantine)", ["reason"])
DB_ERRORS = Counter("pid_consumer_db_errors_total", "Kegagalan menulis ke PostgreSQL")
LATENCY = Histogram("pid_e2e_latency_seconds",
                    "Latensi end-to-end: waktu ukur di sensor -> tersimpan di PostgreSQL",
                    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 30, 60))
LAG = Gauge("pid_consumer_lag", "Jumlah pesan di Kafka yang belum diproses consumer")
LAST_SEEN = Gauge("pid_sensor_last_seen_timestamp", "Waktu (epoch) data valid terakhir per sensor", ["sensor_id"])

KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = env("KAFKA_TOPIC_RAW", "sensor.raw")
GROUP = env("KAFKA_CONSUMER_GROUP", "postgres-sink")

INSERT_READING = """
INSERT INTO sensor_readings (msg_id, sensor_id, room, rack, ts, temperature, humidity, battery)
VALUES (%(msg_id)s, %(sensor_id)s, %(room)s, %(rack)s, %(ts)s, %(temperature)s, %(humidity)s, %(battery)s)
ON CONFLICT (msg_id) DO NOTHING
"""
INSERT_QUARANTINE = "INSERT INTO sensor_quarantine (raw_payload, reason) VALUES (%s, %s)"


def connect_db():
    while True:
        try:
            conn = psycopg2.connect(
                host=env("POSTGRES_HOST", "localhost"),
                port=int(env("POSTGRES_PORT", "5432")),
                dbname=env("POSTGRES_DB"),
                user=env("POSTGRES_USER"),
                password=env("POSTGRES_PASSWORD"),
            )
            log.info("Terhubung ke PostgreSQL")
            return conn
        except psycopg2.OperationalError as e:
            log.warning("PostgreSQL belum siap (%s), coba lagi 3 detik...", str(e).strip())
            time.sleep(3)


def save(conn, raw: bytes, stats: dict) -> None:
    clean, reason = validate(raw)
    with conn.cursor() as cur:
        if clean is not None:
            cur.execute(INSERT_READING, clean)
            if cur.rowcount == 1:
                stats["valid"] += 1
                VALID.inc()
                LATENCY.observe(max(0.0, (datetime.now(timezone.utc) - clean["ts"]).total_seconds()))
                LAST_SEEN.labels(clean["sensor_id"]).set(clean["ts"].timestamp())
                return
            reason = "duplicate"
        cur.execute(INSERT_QUARANTINE, (raw.decode("utf-8", errors="replace"), reason))
        stats["quarantine"] += 1
        REJECTED.labels(reason).inc()
        log.info("Data ditolak: %s", reason)


def update_lag(consumer) -> None:
    try:
        total = 0
        for tp in consumer.position(consumer.assignment()):
            _, high = consumer.get_watermark_offsets(tp, timeout=2)
            if tp.offset >= 0:
                total += max(0, high - tp.offset)
        LAG.set(total)
    except Exception as e:  # metrik tidak boleh menghentikan pipeline
        log.debug("Gagal menghitung lag: %s", e)


def main() -> None:
    start_metrics(log)
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([KAFKA_TOPIC])
    conn = connect_db()
    stats = {"valid": 0, "quarantine": 0}
    log.info("Membaca topic '%s' sebagai group '%s'", KAFKA_TOPIC, GROUP)

    try:
        while True:
            msgs = consumer.consume(num_messages=200, timeout=1.0)
            if not msgs:
                continue
            try:
                for m in msgs:
                    if m.error():
                        if m.error().code() != KafkaError._PARTITION_EOF:
                            log.error("Kafka error: %s", m.error())
                        continue
                    save(conn, m.value(), stats)
                conn.commit()
                consumer.commit(asynchronous=False)   # commit offset setelah data aman di DB
                log.info("Batch %d pesan | total valid=%d quarantine=%d",
                         len(msgs), stats["valid"], stats["quarantine"])
                update_lag(consumer)
            except psycopg2.Error as e:
                DB_ERRORS.inc()
                log.error("Gagal menulis ke PostgreSQL: %s. Reconnect dan baca ulang batch.", e)
                try:
                    conn.close()
                except psycopg2.Error:
                    pass
                conn = connect_db()
                # Kembali ke offset terakhir yang sudah di-commit agar batch ini dibaca ulang
                for tp in consumer.committed(consumer.assignment()):
                    if tp.offset < 0:            # belum pernah commit -> ulang dari awal
                        tp.offset = OFFSET_BEGINNING
                    consumer.seek(tp)
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
