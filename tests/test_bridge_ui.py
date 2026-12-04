"""Удаление в eXpress на макетах страницы: разные варианты кнопки подтверждения и быстрый отказ."""
import asyncio
import time

import pytest

import bridge

pw_api = pytest.importorskip("playwright.async_api")


def page_html(variant):
    bar = {
        "text": '<div class="selection-bar"><button class="sel-btn">Удалить 1</button></div>',
        "icon": '<div class="footer"><div role="button" aria-label="Удалить" class="ic" '
                'style="width:20px;height:20px"></div></div>',
        "direct": "",
        "broken": '<div class="selection-bar"><button class="sel-btn">Убрать</button></div>',
    }[variant]
    after_menu = "openModal()" if variant == "direct" else "show('bar')"
    return f"""<html><body>
<div class="chat-message" id="m1"><div class="chat-message__bubble chat-message__bubble--my">привет
<span class="chat-message__status chat-message__status--read"></span></div></div>
<div id="menu" style="display:none"><div class="message-menu__root-item">Ответить</div>
<div class="message-menu__root-item">Удалить</div></div>
<div id="bar" style="display:none">{bar}</div>
<div id="modal" style="display:none"><label><input type=checkbox id=cb> Удалить у всех</label>
<button class="button--contained--negative">Удалить</button></div>
<script>
const show = id => document.getElementById(id).style.display = 'block';
document.querySelector('.chat-message__bubble').addEventListener('contextmenu', e => {{ e.preventDefault(); show('menu'); }});
const openModal = () => {{ const m = document.getElementById('modal'); m.className = 'ReactModal__Content'; m.style.display = 'block'; }};
document.querySelectorAll('.message-menu__root-item')[1].onclick = () => {{
  document.getElementById('menu').style.display = 'none'; {after_menu}; }};
document.querySelectorAll('#bar [class]').forEach(b => {{ if (!/Убрать/.test(b.textContent)) b.onclick = openModal; }});
document.querySelector('.button--contained--negative').onclick = () => {{
  if (document.getElementById('cb').checked)
    document.querySelector('.chat-message__bubble').classList.add('chat-message__bubble--deleted'); }};
</script></body></html>"""


async def _delete(variant):
    async with pw_api.async_playwright() as pw:
        try:
            b = await pw.chromium.launch()
        except Exception as e:
            pytest.skip(f"Chromium недоступен: {e}")
        page = await b.new_page()
        await page.set_content(page_html(variant))
        ex = bridge.ex
        ex.page = page

        async def yes():
            return True

        async def nothing():
            return None
        ex.awake, ex.check_login, ex.open_chat = nothing, yes, nothing
        bridge.state["logged_in"] = True
        t = time.time()
        r = await ex.delete("m1")
        took = time.time() - t
        await b.close()
        return r, took


@pytest.mark.parametrize("variant", ["text", "icon", "direct"])
def test_delete_variants(variant):
    r, _ = asyncio.run(_delete(variant))
    assert r is True


def test_delete_fails_fast_and_logs_diagnostics():
    bridge.events.clear()
    r, took = asyncio.run(_delete("broken"))
    assert r is False
    assert took < 15, f"неудачное удаление заняло {took:.1f} с"
    assert any("Видно на странице" in e for e in bridge.events)


async def _edit_on(variant):
    async with pw_api.async_playwright() as pw:
        try:
            b = await pw.chromium.launch()
        except Exception as e:
            pytest.skip(f"Chromium недоступен: {e}")
        page = await b.new_page()
        await page.set_content(page_html(variant))
        ex = bridge.ex
        ex.page = page

        async def yes():
            return True

        async def nothing():
            return None
        ex.awake, ex.check_login, ex.open_chat = nothing, yes, nothing
        bridge.state["logged_in"] = True
        r = await ex.edit("m1", "Андрей К:\nновый")
        await b.close()
        return r


def test_edit_reports_missing_menu_item():
    """В меню нет «Изменить» (неотправленное или старое сообщение) — мост это различает."""
    assert asyncio.run(_edit_on("text")) == "noedit"
