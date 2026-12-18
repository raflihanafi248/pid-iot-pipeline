# Kontrak Data — IoT Sensor Monitoring Ruang Server

Dokumen ini adalah kesepakatan bersama kelompok. Semua komponen (generator, bridge,
Spark, Airflow, dashboard) wajib mengikuti format di sini. Kalau mau mengubah,
diskusikan dulu dengan kelompok.

## 1. Sumber data

| Sumber | Jenis | Frekuensi | Keterangan |
|---|---|---|---|
| Sensor IoT (simulator Python) | Streaming | Setiap 5 detik per sensor | 3 ruang × 4 rak = 12 sensor |
| Open-Meteo API | Batch | Setiap 1 jam (Airflow) | Suhu & kelembapan luar ruangan, Malang |

## 2. Format pesan sensor (JSON)

```json
{
  "msg_id": "6f1c2a7e-3b0d-4c55-9a1e-0f3c2b9d8e11",
  "sensor_id": "SRV1-R01",
  "room": "SRV1",
  "rack": "R01",
  "ts": "2026-12-13T14:05:10.123456+00:00",
  "temperature": 24.37,
  "humidity": 48.12,
  "battery": 92
}
```

| Field | Tipe | Satuan / format | Keterangan |
|---|---|---|---|
| msg_id | string (UUID) | — | Unik per pesan, dipakai mendeteksi duplikat |
| sensor_id | string | `ROOM-RACK` | Identitas sensor |
| room | string | `SRV1`..`SRV3` | Ruang server |
| rack | string | `R01`..`R04` | Rak di dalam ruangan |
| ts | string | ISO 8601, UTC | Waktu pengukuran |
| temperature | float | °C | Suhu udara di rak |
| humidity | float | % | Kelembapan relatif |
| battery | int | % | Baterai sensor |

## 3. Jalur dan topic

| Tahap | Nama |
|---|---|
| MQTT topic | `serverroom/sensors` |
| Kafka topic data mentah | `sensor.raw` (3 partisi) |
| Kafka consumer group (sementara) | `postgres-sink` |

## 4. Aturan data quality

| Kode alasan | Aturan | Tindakan |
|---|---|---|
| `invalid_json` | Pesan bukan JSON yang valid | Quarantine |
| `missing_<field>` | Field wajib tidak ada | Quarantine |
| `null_<field>` | Field wajib bernilai null | Quarantine |
| `invalid_timestamp` | `ts` tidak bisa dibaca sebagai ISO 8601 | Quarantine |
| `future_timestamp` | `ts` lebih dari 5 menit di masa depan | Quarantine |
| `non_numeric_<field>` | temperature/humidity/battery bukan angka | Quarantine |
| `out_of_range_temperature` | Suhu di luar −10..60 °C | Quarantine |
| `out_of_range_humidity` | Kelembapan di luar 0..100 % | Quarantine |
| `out_of_range_battery` | Baterai di luar 0..100 % | Quarantine |
| `duplicate` | `msg_id` sudah pernah disimpan | Quarantine |

Transformasi pada data valid: `sensor_id`, `room`, `rack` di-trim dan dijadikan huruf besar;
angka dibulatkan 2 desimal; `ts` disimpan sebagai `TIMESTAMPTZ`.

Catatan: suhu 28–60 °C tetap **valid** (datanya benar, hanya kondisinya berbahaya).
Kondisi ini ditangani sebagai **alert**, bukan data rusak.

## 5. Batas operasional (untuk alert)

| Kondisi | Batas | Tipe alert |
|---|---|---|
| Suhu terlalu tinggi | > 27 °C | `HIGH_TEMP` |
| Suhu terlalu rendah | < 18 °C | `LOW_TEMP` |
| Kelembapan di luar normal | < 20 % atau > 80 % | `HUMIDITY` |
| Baterai lemah | < 15 % | `LOW_BATTERY` |
| Sensor tidak mengirim data | > 1 menit | `SENSOR_OFFLINE` (tahap 4, alert Grafana) |

## 6. Tabel PostgreSQL (data processed)

Lihat `sql/init.sql` untuk definisi lengkap.

| Tabel | Diisi oleh | Isi |
|---|---|---|
| `sensor_readings` | Stream (consumer → Spark Streaming) | Data sensor yang lolos validasi |
| `sensor_quarantine` | Stream | Data yang ditolak + alasannya |
| `sensor_agg_1min` | Spark Streaming (window 1 menit) | Rata-rata/min/maks per sensor per menit |
| `sensor_daily_summary` | DAG `sensor_daily_batch` (Airflow, harian) | Ringkasan harian per sensor |
| `weather_hourly` | DAG `weather_hourly_ingest` (Airflow, per jam) | Cuaca luar ruangan |
| `batch_quality_report` | DAG `sensor_daily_batch` (Airflow, harian) | Jumlah data sebelum/sesudah cleaning + alasan penolakan |
| `sensor_alerts` | Spark Streaming | Riwayat alert |

Alert `HIGH_TEMP`, `LOW_TEMP`, `HUMIDITY`, `LOW_BATTERY` dihitung Spark Streaming dari
window 1 menit (`ts` alert = akhir window). Satu alert per sensor per window per jenis.

## 7. Raw zone (MinIO)

| Bucket | Path | Isi | Diisi oleh |
|---|---|---|---|
| `raw` | `sensors/date=YYYY-MM-DD/hour=HH/part-*.jsonl` | Semua pesan sensor apa adanya (termasuk yang rusak), 1 baris = 1 pesan | `raw_archiver.py`, setiap 60 detik |
| `raw` | `weather/date=YYYY-MM-DD/hour=HH/openmeteo-*.json` | Respons mentah Open-Meteo | DAG `weather_hourly_ingest` |
| `processed` | `sensors_clean/date=YYYY-MM-DD/sensors_clean.csv` | Data sensor yang sudah divalidasi & bebas duplikat | DAG `sensor_daily_batch` |

Partisi per tanggal/jam memudahkan Spark batch membaca data satu hari saja.

## 8. Workflow Airflow (tahap 3)

| DAG | Jadwal (UTC) | Task (berurutan) | Retry | Saat gagal |
|---|---|---|---|---|
| `weather_hourly_ingest` | `5 * * * *` (tiap jam) | `fetch_raw` → `load` | 3x, jeda 2 menit | `notify_failure` (log + Telegram jika diisi) |
| `sensor_daily_batch` | `30 0 * * *` (07:30 WIB) | `resolve_date` → `check_raw` → `clean` → `aggregate` | 2x, jeda 1 menit | `notify_failure` |

Quality gate: `sensor_daily_batch` gagal jika data valid < `DQ_MIN_VALID_RATIO` (default 80%).
Run manual memproses **hari ini**; run terjadwal memproses **kemarin**.

## 9. Penyajian data (tahap 4)

| Konsumen | Akses | Autentikasi |
|---|---|---|
| Grafana dashboard | Query SQL langsung ke PostgreSQL (read) | Login admin Grafana (`.env`) |
| FastAPI REST API | Endpoint JSON (lihat README) | Header `X-API-Key` (`.env`) |

Waktu disimpan dalam UTC; Grafana menampilkannya sesuai zona waktu browser (WIB).

## 10. Monitoring & security (tahap 5)

| Komponen | Endpoint metrik | Catatan |
|---|---|---|
| generator, bridge, consumer, raw-archiver | `:8001/metrics` (jaringan internal) | prometheus_client |
| api | `:8000/metrics/` | jumlah & waktu respons request |
| minio | `:9000/minio/v2/metrics/cluster` | metrik bawaan MinIO |

| User/akun | Dipakai oleh | Hak akses |
|---|---|---|
| `POSTGRES_USER` (pipeline) | consumer, Spark, Airflow | baca & tulis |
| `DB_READONLY_USER` (readonly) | Grafana, REST API | hanya `SELECT` |
| `MQTT_USERNAME` | generator, bridge | publish/subscribe MQTT |
