"""Fungsi bersama: konfigurasi, logging, metrik Prometheus, dan koneksi MQTT."""
import logging
import os

from prometheus_client import start_http_server

METRICS_PORT = int(os.getenv("METRICS_PORT", "8001"))


def env(name: str, default: str | None = None) -> str:
    value = os.getenv(name, default)
    if value is None:
        raise RuntimeError(f"Environment variable {name} belum di-set (cek file .env)")
    return value


def get_logger(service: str) -> logging.Logger:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format=f"%(asctime)s | %(levelname)s | {service} | %(message)s",
    )
    return logging.getLogger(service)


def start_metrics(log: logging.Logger) -> None:
    """Buka endpoint /metrics (port 8001, hanya di jaringan Docker) untuk di-scrape Prometheus."""
    start_http_server(METRICS_PORT)
    log.info("Metrik Prometheus tersedia di :%d/metrics", METRICS_PORT)


def mqtt_auth(client) -> None:
    """Pasang username/password MQTT jika diatur di .env (broker menolak koneksi anonim)."""
    user = os.getenv("MQTT_USERNAME")
    if user:
        client.username_pw_set(user, os.getenv("MQTT_PASSWORD", ""))
