#!/usr/bin/env bash
# QC после выкладки: ждёт новую версию на Amvera и проверяет, что remind и мост живы.
# Запуск: scripts/qc.sh 2026.12.04-4  [URL]   (нужен доступ к Amvera — из России)
set -uo pipefail
want="${1:?укажите ожидаемую версию}"
url="${2:-https://remind-ankori.msk1.amvera.tech}"
for i in $(seq 1 40); do                      # до 20 минут
  body=$(curl -s -m 10 "$url/bridge/health") && echo "$body" | grep -q "\"version\":\"$want\"" && break
  sleep 30
done
echo "$body" | grep -q "\"version\":\"$want\"" || { echo "QC: версия $want не поднялась"; exit 1; }
t=$(curl -s -o /dev/null -m 10 -w "%{time_total}" "$url/login")
echo "QC: версия $want, страница входа за ${t} с"
echo "$body"
awk "BEGIN{exit !($t < 3)}" || { echo "QC: remind отвечает медленно"; exit 1; }
echo "QC пройден. Вручную: вкладка моста, очередь 0, тестовое сообщение и его удаление."
