-- Skema database processed (PostgreSQL)
-- Data mentah (raw) nantinya disimpan di MinIO; tabel di sini berisi data yang sudah divalidasi/diolah.

-- 1. Data sensor yang lolos validasi (diisi stream: consumer sekarang, Spark Streaming nanti)
CREATE TABLE IF NOT EXISTS sensor_readings (
    msg_id       UUID PRIMARY KEY,              -- id unik pesan, dipakai untuk deteksi duplikat
    sensor_id    VARCHAR(20)  NOT NULL,         -- contoh: SRV1-R01
    room         VARCHAR(10)  NOT NULL,         -- contoh: SRV1
    rack         VARCHAR(10)  NOT NULL,         -- contoh: R01
    ts           TIMESTAMPTZ  NOT NULL,         -- waktu pengukuran di sensor
    temperature  NUMERIC(5,2) NOT NULL,         -- derajat Celsius
    humidity     NUMERIC(5,2) NOT NULL,         -- persen
    battery      SMALLINT     NOT NULL,         -- persen
    ingested_at  TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_readings_sensor_ts ON sensor_readings (sensor_id, ts DESC);
CREATE INDEX IF NOT EXISTS idx_readings_ts ON sensor_readings (ts DESC);

-- 2. Data yang gagal validasi (tidak dibuang, disimpan sebagai bukti data quality)
CREATE TABLE IF NOT EXISTS sensor_quarantine (
    id           BIGSERIAL PRIMARY KEY,
    raw_payload  TEXT        NOT NULL,          -- pesan asli apa adanya
    reason       VARCHAR(100) NOT NULL,         -- alasan ditolak
    received_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_quarantine_reason ON sensor_quarantine (reason);

-- 3. Agregasi per menit per sensor (diisi Spark Structured Streaming, windowing)
CREATE TABLE IF NOT EXISTS sensor_agg_1min (
    sensor_id     VARCHAR(20)  NOT NULL,
    window_start  TIMESTAMPTZ  NOT NULL,
    window_end    TIMESTAMPTZ  NOT NULL,
    avg_temp      NUMERIC(5,2),
    min_temp      NUMERIC(5,2),
    max_temp      NUMERIC(5,2),
    avg_humidity  NUMERIC(5,2),
    n_readings    INTEGER,
    PRIMARY KEY (sensor_id, window_start)
);

-- 4. Ringkasan harian per sensor (diisi Spark batch, dijadwal Airflow)
CREATE TABLE IF NOT EXISTS sensor_daily_summary (
    day             DATE        NOT NULL,
    sensor_id       VARCHAR(20) NOT NULL,
    avg_temp        NUMERIC(5,2),
    min_temp        NUMERIC(5,2),
    max_temp        NUMERIC(5,2),
    avg_humidity    NUMERIC(5,2),
    minutes_over_27 INTEGER,                    -- berapa menit suhu di atas batas aman
    n_readings      INTEGER,
    PRIMARY KEY (day, sensor_id)
);

-- 5. Cuaca luar ruangan per jam (diisi batch ingestor dari Open-Meteo)
CREATE TABLE IF NOT EXISTS weather_hourly (
    ts           TIMESTAMPTZ  NOT NULL,
    location     VARCHAR(50)  NOT NULL,
    temperature  NUMERIC(5,2),
    humidity     NUMERIC(5,2),
    PRIMARY KEY (ts, location)
);

-- 6. Riwayat alert (suhu kritis, sensor mati, dll.)
CREATE TABLE IF NOT EXISTS sensor_alerts (
    id          BIGSERIAL PRIMARY KEY,
    sensor_id   VARCHAR(20) NOT NULL,
    ts          TIMESTAMPTZ NOT NULL,
    alert_type  VARCHAR(30) NOT NULL,           -- contoh: HIGH_TEMP
    value       NUMERIC(6,2),
    message     TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- Satu alert per sensor per window per jenis (mencegah alert dobel saat batch diulang)
CREATE UNIQUE INDEX IF NOT EXISTS uq_alerts_sensor_ts_type ON sensor_alerts (sensor_id, ts, alert_type);

-- 7. Laporan kualitas data batch harian (diisi DAG sensor_daily_batch di Airflow)
CREATE TABLE IF NOT EXISTS batch_quality_report (
    run_date      DATE        NOT NULL,
    dag_run_id    TEXT        NOT NULL,
    total_raw     INTEGER     NOT NULL,   -- jumlah baris mentah (sebelum)
    valid         INTEGER     NOT NULL,   -- jumlah baris bersih (sesudah)
    invalid       INTEGER     NOT NULL,
    duplicates    INTEGER     NOT NULL,
    valid_ratio   NUMERIC(5,4),
    reasons       JSONB,                  -- rincian alasan penolakan
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_date, dag_run_id)
);
