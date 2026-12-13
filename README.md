# IoT Sensor Monitoring Ruang Server — End-to-End Data Pipeline

Tugas Akhir mata kuliah Pemrosesan dan Infrastruktur Data (PID).

Sistem ini memantau suhu dan kelembapan di setiap rak ruang server secara real-time,
mendeteksi kondisi berbahaya, dan menyimpan data historis untuk analisis.

## Status pengembangan

- [x] Tahap 1 — Walking skeleton: generator → MQTT → Kafka → validasi → PostgreSQL
- [x] Tahap 2 — MinIO (raw zone) + Spark Structured Streaming (window 1 menit, alert)
- [ ] Tahap 3 — Batch: Open-Meteo ingestor + Spark batch harian + Airflow
- [ ] Tahap 4 — Grafana dashboard + FastAPI
- [ ] Tahap 5 — Prometheus monitoring, alert Telegram, security
- [ ] Tahap 6 — Pengujian

## Arsitektur saat ini (Tahap 1–2)

```
generator.py ──MQTT──> Mosquitto ──> mqtt_to_kafka.py ──> Kafka [sensor.raw]
                                                              │
        ┌──────────────────────────┬──────────────────────────┤
        │                          │                          │
 raw_archiver.py           kafka_to_postgres.py      Spark Structured Streaming
 (apa adanya)              (validasi per pesan)      (validasi, dedup, window 1 menit)
        │                          │                          │
   MinIO bucket raw       sensor_readings              sensor_agg_1min
   (raw zone)             sensor_quarantine            sensor_alerts
                          └──────────── PostgreSQL (processed) ───────────┘
```

Tiga consumer membaca topic Kafka yang sama secara independen (consumer group berbeda):
- **raw-archiver**: menyimpan data mentah ke MinIO untuk arsip dan reprocessing.
- **consumer**: menyimpan setiap pembacaan yang valid; data rusak ke quarantine.
- **spark-streaming**: menghitung agregasi per menit dan membuat alert.

## Struktur folder

```
.
├── docker-compose.yml     # semua service
├── .env.example           # contoh konfigurasi (salin ke .env)
├── app/                   # kode Python (satu image untuk generator, bridge, consumer)
│   ├── generator.py       # simulator 12 sensor, menyisipkan data rusak
│   ├── mqtt_to_kafka.py   # bridge MQTT → Kafka
│   ├── kafka_to_postgres.py  # consumer + validasi → PostgreSQL
│   ├── raw_archiver.py    # Kafka → MinIO (raw zone)
│   ├── validation.py      # aturan data quality
│   └── common.py
├── spark/
│   ├── Dockerfile         # image Spark 3.5.8 + konektor Kafka
│   └── stream_job.py      # Spark Structured Streaming
├── mosquitto/             # konfigurasi broker MQTT
├── sql/init.sql           # skema database
└── docs/data-contract.md  # format data, aturan validasi, daftar tabel
```

## Kebutuhan

- Docker Desktop (Mac/Windows) atau Docker Engine + Compose v2 (Linux)
- Alokasi RAM Docker minimal 4 GB (Spark dibatasi 1 GB, Kafka 512 MB)

## Cara menjalankan

```bash
# 1. Siapkan konfigurasi
cp .env.example .env
#    lalu ubah POSTGRES_PASSWORD di file .env

# 2. Jalankan semua service
docker compose up -d --build

# 3. Cek semua service berjalan
docker compose ps
```

## Cara mengecek pipeline berjalan

```bash
# Log tiap komponen
docker compose logs -f generator
docker compose logs -f bridge
docker compose logs -f consumer

# Lihat isi topic Kafka (Ctrl+C untuk berhenti)
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic sensor.raw --max-messages 5

# Masuk ke PostgreSQL
docker exec -it postgres psql -U pipeline -d iot_monitoring
```

Query yang berguna di dalam `psql`:

```sql
-- Jumlah data valid vs ditolak
SELECT 'valid' AS status, count(*) FROM sensor_readings
UNION ALL
SELECT 'quarantine', count(*) FROM sensor_quarantine;

-- Alasan penolakan (bukti data quality)
SELECT reason, count(*) FROM sensor_quarantine GROUP BY reason ORDER BY 2 DESC;

-- Data terbaru per sensor
SELECT DISTINCT ON (sensor_id) sensor_id, ts, temperature, humidity
FROM sensor_readings ORDER BY sensor_id, ts DESC;
```

## Tahap 2: MinIO dan Spark Streaming

```bash
# Lihat log Spark (tunggu 1–2 menit sampai window pertama selesai)
docker compose logs -f spark-streaming

# Lihat log pengarsipan ke MinIO
docker compose logs -f raw-archiver
```

Antarmuka web:
- MinIO console: http://localhost:9001 (login dengan `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` dari `.env`),
  buka bucket `raw` → `sensors/`
- Spark UI: http://localhost:4040 → tab **Structured Streaming**

Query hasil Spark di `psql`:

```sql
-- Agregasi per menit terbaru
SELECT sensor_id, window_start, avg_temp, max_temp, avg_humidity, n_readings
FROM sensor_agg_1min ORDER BY window_start DESC, sensor_id LIMIT 12;

-- Alert terbaru
SELECT sensor_id, ts, alert_type, value, message
FROM sensor_alerts ORDER BY ts DESC LIMIT 10;
```

Catatan: window ditulis setelah "final", yaitu sekitar 1–2 menit setelah menit tersebut berakhir
(efek watermark 1 menit). Ini sengaja, supaya data yang datang sedikit terlambat tetap terhitung.

Jika Spark gagal start dengan error terkait `dropDuplicatesWithinWatermark`,
tambahkan `SPARK_DEDUP=false` di `.env` lalu `docker compose up -d spark-streaming`.

## Skenario kegagalan sederhana (bisa didemokan)

```bash
docker compose stop postgres     # consumer error, data tertahan di Kafka
docker compose start postgres    # consumer reconnect, data yang tertahan masuk semua
```

```bash
docker compose stop minio        # raw-archiver gagal upload, data ditahan di memori
docker compose start minio       # upload berikutnya berhasil, tidak ada data hilang

docker compose restart spark-streaming   # Spark melanjutkan dari checkpoint, tidak mengulang dari awal
```

Karena offset Kafka baru di-commit setelah data tersimpan (dan Spark memakai checkpoint), tidak ada data yang hilang.

## Menghentikan

```bash
docker compose down        # hentikan service, data Postgres tetap ada
docker compose down -v     # hentikan dan hapus semua data
```
