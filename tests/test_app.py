"""remind: вход на 90 дней, хеш пароля в cookie, страницы и эндпоинты моста отвечают быстро."""
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import pytest


@pytest.fixture(scope="module")
def app_mod():
    import app as remind
    import bridge
    if "bridge_health" not in remind.app.view_functions:
        bridge.register(remind.app)
    return remind


@pytest.fixture()
def client(app_mod):
    return app_mod.app.test_client()


def _login(client, pw="qa-pass"):
    return client.post("/login", data={"password": pw})


def test_wrong_password_rejected(client):
    r = _login(client, "wrong")
    assert "Неверный пароль" in r.get_data(as_text=True)
    assert client.get("/").status_code == 302


def test_login_lasts_90_days(client):
    r = _login(client)
    assert r.status_code == 302
    cookie = r.headers["Set-Cookie"]
    assert "HttpOnly" in cookie
    exp = parsedate_to_datetime(cookie.split("Expires=")[1].split(";")[0])
    days = (exp - datetime.now(timezone.utc)).days
    assert 88 <= days <= 90, days
    assert "qa-pass" not in cookie
    assert client.get("/").status_code == 200


def test_secret_key_persisted(app_mod):
    key = Path(app_mod.os.environ["DATA_DIR"]) / "flask_secret_key"
    assert key.exists() and key.read_bytes() == app_mod.app.secret_key


def test_password_change_logs_out(app_mod, client):
    _login(client)
    assert client.get("/").status_code == 200
    old = app_mod.ADMIN_PASSWORD
    try:
        app_mod.ADMIN_PASSWORD = "new-pass"
        assert client.get("/").status_code == 302
    finally:
        app_mod.ADMIN_PASSWORD = old


def test_bridge_health_fast(client):
    t = time.time()
    r = client.get("/bridge/health")
    assert r.status_code == 200 and time.time() - t < 1.0
    assert r.get_json()["version"]


def test_bridge_status_requires_login(client):
    assert client.get("/bridge/status").status_code == 401
    _login(client)
    r = client.get("/bridge/status")
    assert r.status_code == 200
    d = r.get_json()
    for k in ("version", "pending", "undelivered", "events"):
        assert k in d
