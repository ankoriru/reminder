"""Мост: обнаружение удалений в Telegram и то, что удаление не держит очередь."""
import asyncio
import time

import pytest
from aiogram.exceptions import TelegramBadRequest
from aiogram.methods import ForwardMessage

import bridge


def _bad(msg):
    return TelegramBadRequest(ForwardMessage(chat_id=1, from_chat_id=1, message_id=1), msg)


class R:
    def __init__(self, i):
        self.message_id = i


class FakeBot:
    def __init__(self, alive, protected=()):
        self.alive, self.prot, self.removed = set(alive), set(protected), []

    async def forward_messages(self, chat, frm, ids, disable_notification=True):
        if self.prot & set(ids):
            raise _bad("Bad Request: message can't be forwarded")
        ok = [i for i in ids if i in self.alive]
        if not ok:
            raise _bad("Bad Request: messages to forward not found")
        return [R(1000 + i) for i in ok]

    async def forward_message(self, chat, frm, i, disable_notification=True):
        if i in self.prot:
            raise _bad("Bad Request: message can't be forwarded")
        if i not in self.alive:
            raise _bad("Bad Request: message to forward not found")
        return R(1000 + i)

    async def delete_messages(self, chat, ids):
        self.removed += ids


@pytest.mark.parametrize("alive,prot,ids,gone", [
    ({1, 3}, (), [1, 2, 3], [2]),        # удалено одно из нескольких
    (set(), (), [5], [5]),               # удалено единственное — Telegram отвечает ошибкой на всю пачку
    (set(), (), [5, 6], [5, 6]),         # удалены все
    ({1}, (2,), [1, 2], []),             # защищённый контент — не считать удалением
    ({1, 2}, (), [1, 2], []),            # ничего не удалено
])
def test_probe(alive, prot, ids, gone):
    bridge.bot = FakeBot(alive, prot)
    assert asyncio.run(bridge._probe(9, ids)) == gone
    # все копии в служебном чате убраны
    assert set(bridge.bot.removed) == {1000 + i for i in alive if i in ids}


def test_deletion_watch_works_without_express_login(monkeypatch):
    bridge.state["logged_in"] = False
    bridge._map.clear()
    bridge._map["77"] = {"ts": int(time.time()), "ex": "e77"}
    queued = []
    monkeypatch.setattr(bridge, "_service_chat", lambda: 9)
    monkeypatch.setattr(bridge, "enqueue", queued.append)
    monkeypatch.setattr(bridge, "_remember", lambda *a, **k: None)

    async def probe(service, ids):
        return [i for i in ids if i == 77]
    monkeypatch.setattr(bridge, "_probe", probe)

    async def run():
        t = asyncio.create_task(bridge.deletion_watch())
        await asyncio.sleep(1.5)
        t.cancel()
    asyncio.run(run())
    assert queued and queued[0] == {"kind": "delete", "tg": 77}


def test_stuck_delete_does_not_block_queue(monkeypatch):
    """Удаление, которое висит, прерывается по DELETE_TIMEOUT, и следующее сообщение уходит."""
    bridge._map.clear()
    bridge._map["1"] = {"ex": "e1"}
    bridge.failed.clear()
    sent = []

    async def ready():
        return None

    async def hang(ex_id):
        await asyncio.sleep(60)

    async def send(item):
        sent.append(item["tg"])
        bridge._done(item, True, "test")

    monkeypatch.setattr(bridge, "_ready", ready)
    monkeypatch.setattr(bridge.ex, "delete", hang)
    monkeypatch.setattr(bridge, "deliver_send", send)
    monkeypatch.setattr(bridge, "save_outbox", lambda: None)
    monkeypatch.setattr(bridge, "save_failed", lambda: None)

    async def run():
        bridge._wake = asyncio.Event()
        bridge.outbox[:] = [{"kind": "delete", "tg": 1, "t": time.time()},
                            {"kind": "send", "tg": 2, "t": time.time(), "text": "x"}]
        w = asyncio.create_task(bridge.outbox_worker())
        t0 = time.time()
        while 2 not in sent and time.time() - t0 < 10:
            await asyncio.sleep(0.1)
        w.cancel()
        return time.time() - t0
    took = asyncio.run(run())
    assert sent == [2], "отправка ждёт за зависшим удалением"
    assert took < bridge.DELETE_TIMEOUT + 3
    assert any(f["kind"] == "delete" for f in bridge.failed)
