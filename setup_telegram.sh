#!/bin/bash
# =====================================================================
# Setup notifikasi Telegram untuk PID IoT Pipeline (otomatis)
#
# Yang dilakukan skrip ini:
#   1. Meminta token bot (dari @BotFather)
#   2. Mencari chat id kamu secara otomatis
#   3. Menulis TELEGRAM_BOT_TOKEN & TELEGRAM_CHAT_ID ke file .env
#   4. Mengirim pesan tes ke Telegram
#   5. Menyalakan ulang service yang mengirim notifikasi
#
# Cara pakai (di folder proyek):   bash setup_telegram.sh
# Sebelumnya: buat bot di @BotFather, buka bot-mu, tekan Start, kirim "halo".
# =====================================================================
set -e

ENV_FILE=".env"

if [ ! -f "$ENV_FILE" ]; then
  echo "File .env tidak ditemukan. Jalankan dulu: cp .env.example .env"
  exit 1
fi

echo "=== Setup Notifikasi Telegram ==="
echo "Tempel token bot dari @BotFather lalu tekan Enter"
echo "(token tidak akan terlihat saat ditempel, itu normal):"
read -r -s TOKEN
echo
TOKEN="$(echo "$TOKEN" | tr -d '[:space:]')"

if [ -z "$TOKEN" ]; then
  echo "Token kosong. Dibatalkan."
  exit 1
fi

# --- Cek token valid ---
ME=$(curl -s "https://api.telegram.org/bot${TOKEN}/getMe")
if ! echo "$ME" | grep -q '"ok":true'; then
  echo "Token tidak valid. Cek lagi token dari @BotFather."
  exit 1
fi
BOT_NAME=$(echo "$ME" | grep -oE '"username":"[^"]+"' | head -1 | cut -d'"' -f4)
echo "Token valid. Bot: @${BOT_NAME}"

# --- Cari chat id ---
find_chat_id() {
  curl -s "https://api.telegram.org/bot${TOKEN}/getUpdates" \
    | grep -oE '"chat":\{"id":-?[0-9]+' | tail -1 | grep -oE -- '-?[0-9]+$'
}

CHAT_ID=$(find_chat_id || true)
while [ -z "$CHAT_ID" ]; do
  echo
  echo "Chat id belum ditemukan."
  echo "Buka Telegram -> cari @${BOT_NAME} -> tekan Start -> kirim pesan 'halo'."
  echo "Sudah? Tekan Enter untuk mencoba lagi (atau Ctrl+C untuk batal)."
  read -r _
  CHAT_ID=$(find_chat_id || true)
done
echo "Chat id ditemukan: ${CHAT_ID}"

# --- Tulis ke .env (baris lama diganti, atau ditambahkan jika belum ada) ---
set_env() {
  local key="$1" value="$2"
  if grep -q "^${key}=" "$ENV_FILE"; then
    KEY="$key" VALUE="$value" perl -pi -e 's/^\Q$ENV{KEY}\E=.*/$ENV{KEY}=$ENV{VALUE}/' "$ENV_FILE"
  else
    echo "${key}=${value}" >> "$ENV_FILE"
  fi
}
set_env TELEGRAM_BOT_TOKEN "$TOKEN"
set_env TELEGRAM_CHAT_ID "$CHAT_ID"
echo "TELEGRAM_BOT_TOKEN dan TELEGRAM_CHAT_ID tersimpan di .env"

# --- Kirim pesan tes ---
RESP=$(curl -s -X POST "https://api.telegram.org/bot${TOKEN}/sendMessage" \
  -d chat_id="${CHAT_ID}" \
  --data-urlencode text="✅ [PID Pipeline] Notifikasi Telegram aktif. Alert sistem akan dikirim ke chat ini.")
if echo "$RESP" | grep -q '"ok":true'; then
  echo "Pesan tes terkirim. Cek Telegram di HP kamu."
else
  echo "Gagal mengirim pesan tes: $RESP"
  exit 1
fi

# --- Nyalakan ulang service pengirim notifikasi ---
echo
echo "Menyalakan ulang alert-notifier, spark-streaming, dan airflow..."
docker compose up -d --force-recreate alert-notifier spark-streaming airflow

echo
echo "Menunggu Airflow siap (sekitar 60 detik)..."
sleep 60
echo
echo "=== SELESAI ==="
docker compose logs alert-notifier --tail 2
echo
echo "Password login Airflow yang baru (user: admin):"
docker exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated 2>/dev/null \
  || echo "(Airflow belum siap, coba lagi sebentar: docker exec airflow cat /opt/airflow/simple_auth_manager_passwords.json.generated)"
echo
echo "Jangan lupa: di http://localhost:8080 aktifkan lagi kedua DAG (tombol geser)."
