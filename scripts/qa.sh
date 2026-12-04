#!/usr/bin/env bash
# QA перед релизом: запускать до отправки в main. Любая ошибка — релиз не выкладывается.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "== 1. Версия моста повышена =="
git fetch -q origin main || true
if git rev-parse -q --verify origin/main >/dev/null && ! git diff --quiet origin/main -- . ':!tests' ':!scripts' ':!.github' ':!RELEASE.md'; then
  new=$(grep -oP '^VERSION = "\K[^"]+' bridge.py)
  old=$(git show origin/main:bridge.py | grep -oP '^VERSION = "\K[^"]+')
  [ "$new" != "$old" ] || { echo "ОШИБКА: код изменён, а VERSION осталась $old"; exit 1; }
  echo "версия $old -> $new"
fi

echo "== 2. Автотесты =="
python -m pytest -q tests

echo "QA пройден"
