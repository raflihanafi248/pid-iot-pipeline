"""Alert notifier: meneruskan alert Prometheus ke Telegram.

Setiap ALERT_POLL_SEC detik, service ini membaca daftar alert yang sedang aktif dari
Prometheus (aturan di prometheus/alerts.yml), lalu mengirim pesan Telegram ketika
sebuah alert mulai FIRING dan ketika sudah RESOLVED (pulih).

Jika TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID kosong, pesan hanya ditulis ke log.
"""
import os
import time

import requests

from common import env, get_logger

log = get_logger("alert-notifier")

PROM_URL = env("PROMETHEUS_URL", "http://prometheus:9090")
POLL_SEC = float(env("ALERT_POLL_SEC", "30"))
TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()


def send(text: str) -> None:
    if not TOKEN or not CHAT_ID:
        log.warning("Telegram belum diatur, notifikasi hanya di log:\n%s", text)
        return
    try:
        r = requests.post(f"https://api.telegram.org/bot{TOKEN}/sendMessage",
                          json={"chat_id": CHAT_ID, "text": text}, timeout=10)
        if r.ok:
            log.info("Notifikasi Telegram terkirim: %s", text.splitlines()[0])
        else:
            log.error("Telegram menolak pesan: %s %s", r.status_code, r.text[:200])
    except requests.RequestException as e:
        log.error("Gagal menghubungi Telegram: %s", e)


def firing_alerts() -> dict[str, dict]:
    r = requests.get(f"{PROM_URL}/api/v1/alerts", timeout=10)
    r.raise_for_status()
    result = {}
    for a in r.json()["data"]["alerts"]:
        if a.get("state") != "firing":
            continue
        labels = a.get("labels", {})
        key = labels.get("alertname", "?") + "|" + "|".join(
            f"{k}={v}" for k, v in sorted(labels.items()) if k != "alertname")
        result[key] = a
    return result


def describe(alert: dict) -> str:
    labels, ann = alert.get("labels", {}), alert.get("annotations", {})
    severity = labels.get("severity", "warning").upper()
    return f"{labels.get('alertname', '?')} [{severity}]\n{ann.get('summary', '')}"


def main() -> None:
    log.info("Memantau alert Prometheus di %s setiap %.0f detik (Telegram %s)",
             PROM_URL, POLL_SEC, "aktif" if TOKEN and CHAT_ID else "belum diatur")
    active: dict[str, dict] = {}
    while True:
        try:
            current = firing_alerts()
            for key in current.keys() - active.keys():
                send("🔴 [PID Pipeline] ALERT AKTIF\n" + describe(current[key]))
            for key in active.keys() - current.keys():
                send("🟢 [PID Pipeline] PULIH\n" + describe(active[key]))
            active = current
        except requests.RequestException as e:
            log.warning("Prometheus belum bisa dihubungi (%s)", e)
        time.sleep(POLL_SEC)


if __name__ == "__main__":
    main()
