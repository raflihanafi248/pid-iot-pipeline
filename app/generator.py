"""Simulator sensor IoT ruang server.

Setiap SEND_INTERVAL_SEC detik, setiap sensor (1 per rak) mengirim satu pesan JSON ke MQTT.
Sebagian kecil pesan (BAD_DATA_RATE) sengaja dirusak untuk menguji data quality:
null, nilai mustahil, timestamp salah, field hilang, dan pesan duplikat.
"""
import json
import math
import random
import time
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from prometheus_client import Counter

from common import env, get_logger, mqtt_auth, start_metrics

log = get_logger("generator")

MSG_SENT = Counter("pid_generator_messages_total", "Pesan yang dikirim generator", ["type"])

MQTT_HOST = env("MQTT_HOST", "localhost")
MQTT_PORT = int(env("MQTT_PORT", "1883"))
MQTT_TOPIC = env("MQTT_TOPIC", "serverroom/sensors")
ROOMS = env("ROOMS", "SRV1,SRV2,SRV3").split(",")
RACKS_PER_ROOM = int(env("RACKS_PER_ROOM", "4"))
INTERVAL = float(env("SEND_INTERVAL_SEC", "5"))
BAD_RATE = float(env("BAD_DATA_RATE", "0.05"))

# Setiap rak punya karakter sendiri: ada yang lebih panas dari rak lain.
SENSORS = []
for room in ROOMS:
    for i in range(1, RACKS_PER_ROOM + 1):
        rack = f"R{i:02d}"
        SENSORS.append({
            "sensor_id": f"{room}-{rack}",
            "room": room,
            "rack": rack,
            "temp_offset": random.uniform(-1.5, 2.5),
            "battery": random.randint(70, 100),
        })


def normal_reading(sensor: dict) -> dict:
    now = datetime.now(timezone.utc)
    hour = now.hour + now.minute / 60
    # Pola harian: siang lebih panas (puncak ~14.00 WIB = 07.00 UTC)
    daily = 2.0 * math.sin((hour - 1) / 24 * 2 * math.pi)
    temp = 23.0 + sensor["temp_offset"] + daily + random.gauss(0, 0.3)
    # Sesekali satu rak "AC bermasalah" -> suhu melonjak (untuk memicu alert)
    if random.random() < 0.01:
        temp += random.uniform(5, 9)
    humidity = 50.0 - (temp - 23.0) * 1.5 + random.gauss(0, 1.0)
    if random.random() < 0.02:
        sensor["battery"] = max(0, sensor["battery"] - 1)
    return {
        "msg_id": str(uuid.uuid4()),
        "sensor_id": sensor["sensor_id"],
        "room": sensor["room"],
        "rack": sensor["rack"],
        "ts": now.isoformat(),
        "temperature": round(temp, 2),
        "humidity": round(min(max(humidity, 0), 100), 2),
        "battery": sensor["battery"],
    }


def corrupt(msg: dict) -> tuple[dict, str]:
    kind = random.choice(["null_temp", "impossible_temp", "bad_ts", "missing_field", "bad_humidity"])
    msg = dict(msg)
    if kind == "null_temp":
        msg["temperature"] = None
    elif kind == "impossible_temp":
        msg["temperature"] = random.choice([-50.0, 150.0])
    elif kind == "bad_ts":
        msg["ts"] = "bukan-tanggal"
    elif kind == "missing_field":
        msg.pop("sensor_id")
    elif kind == "bad_humidity":
        msg["humidity"] = 140.0
    return msg, kind


def connect() -> mqtt.Client:
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f"generator-{uuid.uuid4().hex[:6]}")
    mqtt_auth(client)
    while True:
        try:
            client.connect(MQTT_HOST, MQTT_PORT, keepalive=30)
            client.loop_start()
            log.info("Terhubung ke MQTT %s:%s", MQTT_HOST, MQTT_PORT)
            return client
        except OSError as e:
            log.warning("MQTT belum siap (%s), coba lagi 3 detik...", e)
            time.sleep(3)


def main() -> None:
    start_metrics(log)
    client = connect()
    log.info("Mengirim data %d sensor setiap %.1f detik ke topic '%s'", len(SENSORS), INTERVAL, MQTT_TOPIC)
    last_msg = None
    sent = 0
    while True:
        for sensor in SENSORS:
            msg = normal_reading(sensor)
            r = random.random()
            kind_label = "normal"
            if r < BAD_RATE / 2:
                msg, kind = corrupt(msg)
                log.info("Menyisipkan data rusak (%s) untuk %s", kind, sensor["sensor_id"])
                kind_label = "corrupt"
            elif r < BAD_RATE and last_msg is not None:
                msg = last_msg  # kirim ulang pesan yang sama -> duplikat
                log.info("Menyisipkan pesan duplikat msg_id=%s", msg.get("msg_id"))
                kind_label = "duplicate"
            client.publish(MQTT_TOPIC, json.dumps(msg), qos=1)
            MSG_SENT.labels(kind_label).inc()
            last_msg = msg
            sent += 1
        if sent % (len(SENSORS) * 12) == 0:
            log.info("Total pesan terkirim: %d", sent)
        time.sleep(INTERVAL)


if __name__ == "__main__":
    main()
