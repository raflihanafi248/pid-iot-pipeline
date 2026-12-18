"""Spark Structured Streaming: Kafka sensor.raw -> agregasi 1 menit + alert -> PostgreSQL.

Alur:
1. Baca pesan mentah dari Kafka (streaming, terus-menerus).
2. Parse JSON + validasi (aturan sama dengan docs/data-contract.md).
3. Buang duplikat (msg_id sama) dalam rentang watermark.
4. Windowing: rata-rata/min/maks suhu & kelembapan per sensor per 1 menit.
5. Setiap window yang sudah final:
   - disimpan ke tabel sensor_agg_1min
   - dicek terhadap batas operasional -> tabel sensor_alerts

Watermark 1 menit: data yang terlambat > 1 menit diabaikan, dan window baru
"final" (ditulis) setelah watermark melewatinya. Jadi ada jeda ~1-2 menit.
"""
import json
import os
import time
import urllib.request

import psycopg2
from psycopg2.extras import execute_values
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC_RAW", "sensor.raw")
CHECKPOINT = os.getenv("SPARK_CHECKPOINT", "/checkpoints/agg_1min")
TRIGGER = os.getenv("SPARK_TRIGGER", "30 seconds")
DEDUP = os.getenv("SPARK_DEDUP", "true").lower() == "true"

HIGH_TEMP = float(os.getenv("ALERT_HIGH_TEMP", "27"))
LOW_TEMP = float(os.getenv("ALERT_LOW_TEMP", "18"))
HUM_LOW = float(os.getenv("ALERT_HUMIDITY_LOW", "20"))
HUM_HIGH = float(os.getenv("ALERT_HUMIDITY_HIGH", "80"))
LOW_BATTERY = float(os.getenv("ALERT_LOW_BATTERY", "15"))

TELEGRAM_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
ALERT_COOLDOWN_SEC = int(os.getenv("ALERT_COOLDOWN_SEC", "600"))   # 1 notifikasi per sensor+jenis per 10 menit
_last_notified: dict = {}

PG = dict(
    host=os.getenv("POSTGRES_HOST", "postgres"),
    port=int(os.getenv("POSTGRES_PORT", "5432")),
    dbname=os.getenv("POSTGRES_DB"),
    user=os.getenv("POSTGRES_USER"),
    password=os.getenv("POSTGRES_PASSWORD"),
)

SCHEMA = T.StructType([
    T.StructField("msg_id", T.StringType()),
    T.StructField("sensor_id", T.StringType()),
    T.StructField("room", T.StringType()),
    T.StructField("rack", T.StringType()),
    T.StructField("ts", T.StringType()),
    T.StructField("temperature", T.DoubleType()),
    T.StructField("humidity", T.DoubleType()),
    T.StructField("battery", T.DoubleType()),
])

UPSERT_AGG = """
INSERT INTO sensor_agg_1min
    (sensor_id, window_start, window_end, avg_temp, min_temp, max_temp, avg_humidity, n_readings)
VALUES %s
ON CONFLICT (sensor_id, window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end, avg_temp = EXCLUDED.avg_temp,
    min_temp = EXCLUDED.min_temp, max_temp = EXCLUDED.max_temp,
    avg_humidity = EXCLUDED.avg_humidity, n_readings = EXCLUDED.n_readings
"""
INSERT_ALERT = """
INSERT INTO sensor_alerts (sensor_id, ts, alert_type, value, message)
VALUES %s
ON CONFLICT (sensor_id, ts, alert_type) DO NOTHING
"""


def log(msg: str) -> None:
    print(f"[spark-streaming] {msg}", flush=True)


def prepare_db() -> None:
    """Pastikan tabel alert punya kunci unik, supaya batch yang diulang tidak dobel."""
    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        cur.execute("""CREATE UNIQUE INDEX IF NOT EXISTS uq_alerts_sensor_ts_type
                       ON sensor_alerts (sensor_id, ts, alert_type)""")
    log("Tabel PostgreSQL siap")


def build_alerts(r) -> list[tuple]:
    alerts = []
    sid, ts = r["sensor_id"], r["window_end"]
    if r["max_temp"] > HIGH_TEMP:
        alerts.append((sid, ts, "HIGH_TEMP", r["max_temp"],
                       f"Suhu maks {r['max_temp']:.2f}°C > batas {HIGH_TEMP}°C"))
    if r["min_temp"] < LOW_TEMP:
        alerts.append((sid, ts, "LOW_TEMP", r["min_temp"],
                       f"Suhu min {r['min_temp']:.2f}°C < batas {LOW_TEMP}°C"))
    if not HUM_LOW <= r["avg_humidity"] <= HUM_HIGH:
        alerts.append((sid, ts, "HUMIDITY", r["avg_humidity"],
                       f"Kelembapan rata-rata {r['avg_humidity']:.1f}% di luar {HUM_LOW}-{HUM_HIGH}%"))
    if r["min_battery"] < LOW_BATTERY:
        alerts.append((sid, ts, "LOW_BATTERY", r["min_battery"],
                       f"Baterai sensor {r['min_battery']:.0f}% < {LOW_BATTERY:.0f}%"))
    return alerts


def notify_telegram(alerts: list[tuple]) -> None:
    """Kirim alert suhu ke Telegram, dengan jeda (cooldown) agar tidak spam."""
    now = time.time()
    fresh = [a for a in alerts if now - _last_notified.get((a[0], a[2]), 0) > ALERT_COOLDOWN_SEC]
    if not fresh or not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return
    lines = [f"- {a[0]} {a[2]}: {a[4]}" for a in fresh[:10]]
    text = "⚠️ [Ruang Server] Alert sensor\n" + "\n".join(lines)
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
        data=json.dumps({"chat_id": TELEGRAM_CHAT_ID, "text": text}).encode(),
        headers={"Content-Type": "application/json"})
    try:
        urllib.request.urlopen(req, timeout=10)
        for a in fresh:
            _last_notified[(a[0], a[2])] = now
        log(f"Telegram: {len(fresh)} alert dikirim")
    except Exception as e:  # gagal kirim notifikasi tidak boleh menghentikan streaming
        log(f"Telegram gagal: {e}")


def write_batch(df, batch_id: int) -> None:
    rows = df.collect()          # per batch hanya belasan baris (1 per sensor per menit)
    if not rows:
        return
    agg_values, alert_values = [], []
    for r in rows:
        agg_values.append((r["sensor_id"], r["window_start"], r["window_end"], r["avg_temp"],
                           r["min_temp"], r["max_temp"], r["avg_humidity"], r["n_readings"]))
        alert_values.extend(build_alerts(r))

    with psycopg2.connect(**PG) as conn, conn.cursor() as cur:
        execute_values(cur, UPSERT_AGG, agg_values)
        if alert_values:
            execute_values(cur, INSERT_ALERT, alert_values)
    log(f"Batch {batch_id}: {len(agg_values)} window ditulis, {len(alert_values)} alert")
    for a in alert_values:
        log(f"  ALERT {a[2]} {a[0]} @ {a[1]}: {a[4]}")
    if alert_values:
        notify_telegram(alert_values)


def main() -> None:
    prepare_db()
    spark = (SparkSession.builder
             .appName("sensor-stream-1min")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA)
           .option("subscribe", TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())

    parsed = (raw
              .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d"))
              .select("d.*")
              .withColumn("event_ts", F.to_timestamp("ts")))

    # Validasi: sama dengan aturan di docs/data-contract.md
    clean = (parsed
             .filter(F.col("msg_id").isNotNull()
                     & F.col("sensor_id").isNotNull()
                     & F.col("event_ts").isNotNull()
                     & F.col("temperature").between(-10, 60)
                     & F.col("humidity").between(0, 100)
                     & F.col("battery").between(0, 100))
             .withColumn("sensor_id", F.upper(F.trim("sensor_id")))
             .withWatermark("event_ts", "1 minute"))

    if DEDUP:
        clean = clean.dropDuplicatesWithinWatermark(["msg_id"])

    agg = (clean
           .groupBy(F.window("event_ts", "1 minute"), "sensor_id")
           .agg(F.round(F.avg("temperature"), 2).alias("avg_temp"),
                F.round(F.min("temperature"), 2).alias("min_temp"),
                F.round(F.max("temperature"), 2).alias("max_temp"),
                F.round(F.avg("humidity"), 2).alias("avg_humidity"),
                F.min("battery").alias("min_battery"),
                F.count("*").cast("int").alias("n_readings"))
           .select("sensor_id",
                   F.col("window.start").alias("window_start"),
                   F.col("window.end").alias("window_end"),
                   "avg_temp", "min_temp", "max_temp", "avg_humidity",
                   "min_battery", "n_readings"))

    query = (agg.writeStream
             .outputMode("append")
             .foreachBatch(write_batch)
             .option("checkpointLocation", CHECKPOINT)
             .trigger(processingTime=TRIGGER)
             .start())
    log(f"Streaming berjalan: topic '{TOPIC}', window 1 menit, trigger {TRIGGER}, dedup={DEDUP}")
    query.awaitTermination()


if __name__ == "__main__":
    main()
