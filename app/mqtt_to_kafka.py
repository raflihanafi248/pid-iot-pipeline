"""Bridge: meneruskan setiap pesan MQTT ke Kafka topic sensor.raw apa adanya (tanpa diubah).

MQTT cocok untuk perangkat IoT (ringan), Kafka cocok sebagai penyangga data
yang tahan lama dan bisa dibaca ulang oleh beberapa consumer (Spark, arsip MinIO, dll.).
"""
import time
import uuid

import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge

from common import env, get_logger, mqtt_auth, start_metrics

log = get_logger("bridge")

MQTT_HOST = env("MQTT_HOST", "localhost")
MQTT_PORT = int(env("MQTT_PORT", "1883"))
MQTT_TOPIC = env("MQTT_TOPIC", "serverroom/sensors")
KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = env("KAFKA_TOPIC_RAW", "sensor.raw")

producer = Producer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "acks": "all",
    "linger.ms": 50,
})
stats = {"forwarded": 0, "failed": 0}
FORWARDED = Counter("pid_bridge_forwarded_total", "Pesan MQTT yang berhasil masuk Kafka")
FAILED = Counter("pid_bridge_failed_total", "Pesan yang gagal dikirim ke Kafka")
MQTT_UP = Gauge("pid_bridge_mqtt_connected", "1 jika bridge terhubung ke broker MQTT")


def delivery_report(err, msg):
    if err is not None:
        stats["failed"] += 1
        FAILED.inc()
        log.error("Gagal kirim ke Kafka: %s", err)
    else:
        stats["forwarded"] += 1
        FORWARDED.inc()
        if stats["forwarded"] % 100 == 0:
            log.info("Diteruskan ke Kafka: %d pesan (gagal: %d)", stats["forwarded"], stats["failed"])


def on_connect(client, userdata, flags, reason_code, properties):
    log.info("Terhubung ke MQTT (%s), subscribe '%s'", reason_code, MQTT_TOPIC)
    MQTT_UP.set(1 if not reason_code.is_failure else 0)
    client.subscribe(MQTT_TOPIC, qos=1)


def on_disconnect(client, userdata, flags, reason_code, properties):
    MQTT_UP.set(0)
    log.warning("Terputus dari MQTT (%s), paho akan mencoba menyambung ulang", reason_code)


def on_message(client, userdata, msg):
    # Payload diteruskan mentah supaya data rusak tetap sampai ke tahap validasi
    producer.produce(KAFKA_TOPIC, value=msg.payload, callback=delivery_report)
    producer.poll(0)


def main() -> None:
    start_metrics(log)
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"bridge-{uuid.uuid4().hex[:6]}")
    mqtt_auth(client)
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            break
        except OSError as e:
            log.warning("MQTT belum siap (%s), coba lagi 3 detik...", e)
            time.sleep(3)
    try:
        client.loop_forever()
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
