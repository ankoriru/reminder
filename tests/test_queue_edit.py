"""Очередь: предел 8 ч; правки сообщений, которые ещё не дошли до eXpress."""
import asyncio
import time
from types import SimpleNamespace

import pytest

import bridge


@pytest.fixture(autouse=True)
def clean(monkeypatch):
    bridge._map.clear()
    bridge.outbox[:] = []
    bridge.failed.clear()
    bridge.events.clear()
    for name in ("save_outbox", "save_failed"):
        monkeypatch.setattr(bridge, name, lambda: None)
    monkeypatch.setattr(bridge, "_remember", _fake_remember)

    async def ready():
        return None
    monkeypatch.setattr(bridge, "_ready", ready)
    yield


def _fake_remember(mid, **kw):
    rec = bridge._map.setdefault(str(mid), {})
    rec.update({a: b for a, b in kw.items() if b is not None})


def _run_worker(seconds, until=lambda: False):
    async def go():
        bridge._wake = asyncio.Event()
        w = asyncio.create_task(bridge.outbox_worker())
        t0 = time.time()
        while time.time() - t0 < seconds and not until():
            await asyncio.sleep(0.05)
        w.cancel()
    asyncio.run(go())


# ---------- предел 8 часов ----------

def test_stale_items_dropped_from_queue_and_failed(monkeypatch):
    called = []

    async def send(item):
        called.append(item["tg"])
        bridge._done(item, True, "ok")
    monkeypatch.setattr(bridge, "deliver_send", send)
    old = time.time() - 9 * 3600
    bridge.outbox[:] = [{"kind": "send", "tg": 1, "t": old, "t0": old, "text": "a"},
                        {"kind": "send", "tg": 2, "t": time.time(), "text": "b"}]
    bridge.failed[:] = [{"kind": "send", "tg": 3, "t0": old, "fid": "x", "failed_at": "", "reason": ""}]
    _run_worker(2, until=lambda: called)
    assert called == [2], "старое сообщение не должно отправляться"
    assert not bridge.failed
    assert any("не доставлено за 8 ч" in e for e in bridge.events)


def test_waiting_item_removed_when_8h_pass(monkeypatch):
    """Даже если eXpress недоступен (нет входа), очередь не стоит дольше 8 ч."""
    monkeypatch.setattr(bridge, "MAX_AGE", 1.0)
    sent = []

    async def hang_or_send(item):
        if item["tg"] == 1:
            await asyncio.sleep(3600)
        sent.append(item["tg"])
        bridge._done(item, True, "ok")
    monkeypatch.setattr(bridge, "deliver_send", hang_or_send)
    now = time.time()
    bridge.outbox[:] = [{"kind": "send", "tg": 1, "t": now, "t0": now, "text": "a"},
                        {"kind": "send", "tg": 2, "t": now + 5, "t0": now + 5, "text": "b"}]
    _run_worker(4, until=lambda: sent)
    assert sent == [2]
    assert not any(it["tg"] == 1 for it in bridge.outbox + bridge.failed)


def test_resend_skips_stale():
    old = time.time() - 9 * 3600
    bridge.failed[:] = [{"kind": "send", "tg": 5, "t0": old, "text": "a", "fid": "f",
                         "failed_at": "", "reason": ""}]
    bridge._wake = asyncio.Event()
    bridge.resend("f")
    assert not bridge.outbox and not bridge.failed


# ---------- правки ----------

def _tg_edit(mid, text):
    return SimpleNamespace(chat=SimpleNamespace(id=bridge.TG_CHAT_ID), message_id=mid, text=text, caption=None,
                           sender_chat=None, from_user=SimpleNamespace(first_name="Андрей", last_name="К",
                                                                       username=None))


def test_edit_of_queued_message_updates_queue(monkeypatch):
    bridge._map["10"] = {"head": "Андрей К:", "text": "старый", "queued": True}
    head_item = {"kind": "send", "tg": 9, "text": "Андрей К:\nдругое", "stage": "new"}
    item = {"kind": "send", "tg": 10, "text": "Андрей К:\nстарый", "stage": "new", "t": 1}
    bridge.outbox[:] = [head_item, item]
    asyncio.run(bridge.on_edit(_tg_edit(10, "новый")))
    assert item["text"] == "Андрей К:\nновый"
    assert [it["kind"] for it in bridge.outbox] == ["send", "send"], "отдельная правка не нужна"


def test_edit_of_failed_message_updates_failed_list():
    bridge._map["11"] = {"head": "Андрей К:", "text": "старый", "queued": True}
    bridge.failed[:] = [{"kind": "send", "tg": 11, "text": "Андрей К:\nстарый", "fid": "f",
                         "failed_at": "", "reason": ""}]
    asyncio.run(bridge.on_edit(_tg_edit(11, "новый")))
    assert bridge.failed[0]["text"] == "Андрей К:\nновый"
    assert not bridge.outbox


def test_send_marks_copy_delivered_only_after_confirmation(monkeypatch):
    item = {"kind": "send", "tg": 12, "text": "Андрей К:\nx", "t": time.time(), "tries": 0,
            "stage": "new", "who": "Андрей К"}

    async def post(it):
        it["ex"] = "e12"

    async def status_local(ex_id, sec):
        return "local"
    monkeypatch.setattr(bridge.ex, "post", post)
    monkeypatch.setattr(bridge.ex, "wait_status", status_local)
    monkeypatch.setattr(bridge, "DELIVERY_TIMEOUT", 0)
    asyncio.run(bridge.deliver_send(item))
    assert bridge._map["12"]["ex"] == "e12" and bridge._map["12"]["ok"] is False
    assert not bridge._delivered(bridge._map["12"])


def test_edit_of_undelivered_copy_resends_new_text(monkeypatch):
    """Копия набрана в eXpress, но не отправлена: правка не ищет «Изменить», а отправляет новый текст."""
    bridge._map["13"] = {"head": "Андрей К:", "ex": "e13", "ok": False, "queued": True}
    deleted, posted = [], []

    async def status(ex_id):
        return "local"

    async def delete(ex_id):
        deleted.append(ex_id)
        return True

    async def edit(*a):
        raise AssertionError("неотправленное сообщение нельзя править")

    async def send(item):
        posted.append(item["text"])
        item["ex"] = "e13b"
    monkeypatch.setattr(bridge.ex, "status", status)
    monkeypatch.setattr(bridge.ex, "delete", delete)
    monkeypatch.setattr(bridge.ex, "edit", edit)
    monkeypatch.setattr(bridge, "deliver_send", send)
    asyncio.run(bridge.deliver_edit({"kind": "edit", "tg": 13, "author": "Андрей К", "body": "новый",
                                     "old": "старый", "t": time.time()}))
    assert deleted == ["e13"]
    assert posted == ["Андрей К:\nновый"]


def test_edit_without_menu_item_falls_back_to_new_message(monkeypatch):
    bridge._map["14"] = {"head": "Андрей К:", "ex": "e14", "ok": True, "queued": True}
    posted = []

    async def edit(ex_id, text):
        return "noedit"

    async def send(item):
        posted.append(item["text"])
        item["ex"] = "e14b"
    monkeypatch.setattr(bridge.ex, "edit", edit)
    monkeypatch.setattr(bridge, "deliver_send", send)
    asyncio.run(bridge.deliver_edit({"kind": "edit", "tg": 14, "author": "Андрей К", "body": "новый",
                                     "old": "старый", "t": time.time()}))
    assert posted and posted[0].startswith("Андрей К (изменено):") and posted[0].endswith("новый")


def test_delete_before_delivery_removes_from_queue(monkeypatch):
    bridge._map["15"] = {"head": "Андрей К:"}
    bridge.outbox[:] = [{"kind": "delete", "tg": 15},
                        {"kind": "send", "tg": 15, "text": "x", "stage": "new"}]
    asyncio.run(bridge.deliver_delete(bridge.outbox[0]))
    assert [it["kind"] for it in bridge.outbox] == ["delete"]
