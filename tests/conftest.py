"""Общая настройка тестов: временный /data, фиктивные токены, мост без фоновых потоков."""
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA = tempfile.mkdtemp(prefix="remind-qa-")
os.environ.update(
    DATA_DIR=DATA,
    ADMIN_PASSWORD="qa-pass",
    TOKEN="123456:QA-FAKE-TOKEN",
    SESSION_COOKIE_SECURE="0",
    DELETE_TIMEOUT_SEC="2",
    DELETE_CHECK_SEC="1",
    TG_CHAT_ID="-100123",
)
os.environ.pop("EXPRESS_CHAT_NAME", None)     # мост не запускает браузер и Telegram в тестах
sys.path.insert(0, str(ROOT))
os.chdir(ROOT)

import lowmem  # noqa: E402

lowmem.lazy_aiogram()
