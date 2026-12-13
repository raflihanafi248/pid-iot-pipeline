# IoT Sensor Monitoring Ruang Server — End-to-End Data Pipeline

Tugas Akhir mata kuliah Pemrosesan dan Infrastruktur Data (PID).

Sistem ini memantau suhu dan kelembapan di setiap rak ruang server secara real-time,
mendeteksi kondisi berbahaya, dan menyimpan data historis untuk analisis.

## Status pengembangan

- [x] Tahap 1 — Walking skeleton: generator → MQTT → Kafka → validasi → PostgreSQL
- [ ] Tahap 2 — MinIO (raw zone) + Spark Structured Streaming (window, alert)
- [ ] Tahap 3 — Batch: Open-Meteo ingestor + Spark batch harian + Airflow
- [ ] Tahap 4 — Grafana dashboard + FastAPI
- [ ] Tahap 5 — Prometheus monitoring, alert Telegram, security
- [ ] Tahap 6 — Pengujian

## Arsitektur saat ini (Tahap 1)

```
generator.py ──MQTT──> Mosquitto ──> mqtt_to_kafka.py ──> Kafka [sensor.raw]
                                                              │
                                         kafka_to_postgres.py (validasi)
                                                              │
                                     ┌────────────────────────┴───────────┐
                               sensor_readings                    sensor_quarantine
                               (data valid)                       (data ditolak + alasan)
```

## Struktur folder

```
.
├── docker-compose.yml     # semua service
├── .env.example           # contoh konfigurasi (salin ke .env)
├── app/                   # kode Python (satu image untuk generator, bridge, consumer)
│   ├── generator.py       # simulator 12 sensor, menyisipkan data rusak
│   ├── mqtt_to_kafka.py   # bridge MQTT → Kafka
│   ├── kafka_to_postgres.py  # consumer + validasi → PostgreSQL
│   ├── validation.py      # aturan data quality
│   └── common.py
├── mosquitto/             # konfigurasi broker MQTT
├── sql/init.sql           # skema database
└── docs/data-contract.md  # format data, aturan validasi, daftar tabel
```

## Kebutuhan

- Docker Desktop (Mac/Windows) atau Docker Engine + Compose v2 (Linux)
- Alokasi RAM Docker minimal 4 GB untuk tahap ini (8 GB setelah Spark & Airflow ditambahkan)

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

## Skenario kegagalan sederhana (bisa didemokan)

```bash
docker compose stop postgres     # consumer error, data tertahan di Kafka
docker compose start postgres    # consumer reconnect, data yang tertahan masuk semua
```

Karena offset Kafka baru di-commit setelah data tersimpan, tidak ada data yang hilang.

## Menghentikan

```bash
docker compose down        # hentikan service, data Postgres tetap ada
docker compose down -v     # hentikan dan hapus semua data
```
