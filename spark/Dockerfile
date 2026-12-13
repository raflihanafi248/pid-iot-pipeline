FROM spark:3.5.8-scala2.12-java17-python3-ubuntu

USER root
ENV PYTHONUNBUFFERED=1

# Library untuk menulis ke PostgreSQL dengan upsert (aman dijalankan ulang)
RUN pip3 install --no-cache-dir psycopg2-binary==2.9.10

# Unduh konektor Kafka untuk Spark sekali saat build,
# supaya container tidak perlu mengunduh setiap kali dijalankan.
RUN echo "pass" > /tmp/noop.py && \
    /opt/spark/bin/spark-submit \
      --conf spark.jars.ivy=/opt/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 \
      /tmp/noop.py && \
    rm /tmp/noop.py

WORKDIR /opt/jobs
