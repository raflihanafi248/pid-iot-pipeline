"""Fungsi bersama: konfigurasi dan logging."""
import logging
import os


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
