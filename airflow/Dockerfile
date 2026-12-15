FROM apache/airflow:3.2.2-python3.12

# Library tambahan untuk DAG: akses MinIO (raw/processed zone).
# pandas, psycopg2 dan requests sudah ada di image resmi Airflow.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "minio>=7.2,<8"
