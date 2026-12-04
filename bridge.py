"""Мост (модуль внутри remind): Telegram-группа -> групповой чат публичного eXpress через веб-версию corp.express.

Один процесс asyncio:
  * aiogram читает Telegram-группу (long polling, сообщения обрабатываются строго по очереди);
  * Playwright держит открытую веб-версию eXpress с постоянным профилем в /data;
  * aiohttp отдаёт защищённую паролем страницу статуса с живым скриншотом (для входа по QR).
"""
import asyncio, base64, hmac, json, logging, os, re, tempfile, time
from collections import OrderedDict, deque
from pathlib import Path

from aiogram import Bot, Dispatcher
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command
from aiogram.client.session.aiohttp import AiohttpSession
from aiogram.client.telegram import TelegramAPIServer
from aiogram.types import Message
from playwright.async_api import async_playwright, TimeoutError as PWTimeout

VERSION = "2026.12.04-5"
IDLE_SEC = int(os.getenv("BROWSER_IDLE_SEC", "20"))    # браузер закрывается после простоя
AWAKE_MAX = int(os.getenv("BROWSER_AWAKE_MAX_SEC", "180"))  # дольше подряд браузер не работает
COOLDOWN = int(os.getenv("BROWSER_COOLDOWN_SEC", "120"))    # пауза после принудительного закрытия
MEM_GUARD_PCT = int(os.getenv("MEM_GUARD_PCT", "90"))        # при такой доле лимита памяти браузер убивается
MEM_PSI_PCT = int(os.getenv("MEM_PSI_PCT", "40"))          # или когда процессы столько % времени ждут память (0 — не следить)
MEM_LIMIT_MB = int(os.getenv("MEM_LIMIT_MB", "0"))           # 0 — взять лимит из cgroup контейнера
# node-драйвер Playwright без JIT занимает около 63 МиБ вместо 83; кучу не ограничиваем — через него идут вложения
PW_NODE_OPTIONS = os.getenv("PW_NODE_OPTIONS", "--jitless --max-semi-space-size=1")
JS_HEAP_MB = int(os.getenv("JS_HEAP_MB", "256"))
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bridge")
logging.getLogger("apscheduler").setLevel(logging.WARNING)
logging.getLogger("werkzeug").setLevel(logging.WARNING)

TG_TOKEN = os.environ.get("TG_BOT_TOKEN") or os.environ.get("TOKEN", "")   # по умолчанию бот remind
TG_CHAT_ID = int(os.environ.get("TG_CHAT_ID", "0") or 0)        # 0 = только логировать id чатов
TG_API_BASE = os.environ.get("TG_API_BASE", "").rstrip("/")      # необязательный прокси Bot API
EX_CHAT = os.environ.get("EXPRESS_CHAT_NAME", "").strip()        # пусто = мост выключен
ADMIN_PASSWORD = os.environ.get("ADMIN_PASSWORD", "")
DATA = Path(os.environ.get("DATA_DIR", "/data"))
DEL_CHECK_SEC = int(os.getenv("DELETE_CHECK_SEC", "120"))     # как часто проверять удаления в Telegram
DEL_WINDOW_H = int(os.getenv("DELETE_WINDOW_HOURS", "48"))    # за какой срок отслеживать удаления
DELIVERY_TIMEOUT = int(os.getenv("DELIVERY_TIMEOUT_SEC", "900"))  # сколько ждать подтверждения доставки
MAX_TRIES = int(os.getenv("MAX_SEND_TRIES", "3"))
DELETE_TIMEOUT = int(os.getenv("DELETE_TIMEOUT_SEC", "60"))       # предел одной попытки удаления
MAX_AGE = float(os.getenv("MAX_QUEUE_HOURS", "8")) * 3600          # дольше сообщение не ждёт: убирается из очереди                  # сколько раз можно отправить заново
MAX_FILE = int(os.environ.get("MAX_FILE_MB", "20")) * 1024 * 1024
WEB_URL = "https://corp.express/"

S_INPUT = ".message-input__message-field--main-chat .slate-message-input"
S_DOC = "input[type=file][id^=document-input]"
S_IMG = "input[type=file][id^=image-input]"
S_ENTRY = ".chat-list-entry"
S_ENTRY_NAME = ".chat-list-entry__name"
_DEL_RX = re.compile(r"^\s*(Delete|Удалить)(\s*\(?\d+\)?)?\s*$")

state = {"browser": "запуск", "logged_in": False, "sent": 0, "failed": 0, "delivered": 0,
         "last_ok": None, "last_error": None, "telegram": "запуск", "started": time.time()}
events: deque = deque(maxlen=50)


def ev(msg: str, level=logging.INFO):
    log.log(level, msg)
    events.appendleft(f"{time.strftime('%d.%m %H:%M:%S')}  {msg}")


def _browser_exe(pw) -> str:
    """chrome-headless-shell вдвое легче полного Chromium; если его нет в образе — обычный."""
    import glob
    roots = [os.getenv("PLAYWRIGHT_BROWSERS_PATH", ""), "/ms-playwright",
             str(Path.home() / ".cache/ms-playwright")]
    for r in roots:
        found = sorted(glob.glob(f"{r}/chromium_headless_shell-*/chrome-headless-shell-linux64/chrome-headless-shell")) if r else []
        if found:
            return found[-1]
    return pw.chromium.executable_path


# ---------- Память: замер и сторож ----------
# Когда контейнер упирается в лимит памяти, ядро начинает непрерывно вытеснять страницы, и весь
# процесс (напоминания, Flask, мост) почти останавливается. Сторож работает в отдельном потоке ОС,
# не зависит от цикла asyncio и убивает Chromium раньше, чем память дойдёт до лимита.
_CG2 = Path("/sys/fs/cgroup")
_CG1 = Path("/sys/fs/cgroup/memory")
mem = {"limit_mb": 0, "used_mb": 0, "peak_mb": 0, "browser_mb": 0, "driver_mb": 0, "app_mb": 0,
       "guard_kills": 0, "browser_peak_mb": 0, "ws_mb": 0, "psi_pct": 0, "psi_peak_pct": 0, "shmem_mb": 0}


def _read_int(path: Path) -> int | None:
    try:
        v = path.read_text().strip()
        return None if v == "max" else int(v)
    except (OSError, ValueError):
        return None


def _cg_stat(path: Path, key: str) -> int:
    try:
        for line in path.read_text().splitlines():
            k, _, v = line.partition(" ")
            if k == key:
                return int(v)
    except (OSError, ValueError):
        pass
    return 0


def mem_limit_bytes() -> int:
    if MEM_LIMIT_MB:
        return MEM_LIMIT_MB * 2 ** 20
    v = _read_int(_CG2 / "memory.max") or _read_int(_CG1 / "memory.limit_in_bytes")
    if v and v < 2 ** 50:
        return v
    return 1024 * 2 ** 20                       # лимит не виден — считаем по тарифу 1 ГБ


def _cg_mem() -> tuple[int, int] | None:
    """(занято, рабочий набор) в байтах. «Занято» — то, что ядро не может просто выбросить:
    память процессов, shmem, память ядра и файлы, отображённые в процессы (код программ).
    Файловый кэш, который никто не держит (например, от убитого Chromium), сюда не входит —
    его ядро отдаёт быстро. «Рабочий набор» — как на графике Amvera: всё, кроме неактивного кэша."""
    for root, cur_f, pre in ((_CG2, "memory.current", ""), (_CG1, "memory.usage_in_bytes", "total_")):
        cur = _read_int(root / cur_f)
        if cur is None:
            continue
        st = {}
        try:
            for line in (root / "memory.stat").read_text().splitlines():
                k, _, v = line.partition(" ")
                st[k] = int(v)
        except (OSError, ValueError):
            pass
        act, inact = st.get(pre + "active_file", 0), st.get(pre + "inactive_file", 0)
        mapped = st.get("file_mapped", st.get("total_mapped_file", 0))
        # shmem (общая память Chromium через memfd) уже входит в cur - act - inact и при этом
        # попадает в file_mapped — без вычитания она считалась дважды (912 МиБ при реальных ~850)
        shmem = st.get(pre + "shmem", 0)
        mem["shmem_mb"] = shmem // 2 ** 20
        return max(0, min(cur, cur - act - inact + max(0, mapped - shmem))), max(0, cur - inact)
    return None


def mem_used_bytes() -> int:
    v = _cg_mem()
    if v:
        return v[0]
    # cgroup не виден — сумма PSS всех процессов remind (общие страницы не считаются дважды)
    return sum(_pss_mb(p) for p in _tree(os.getpid())) * 2 ** 20


class _Psi:
    """Доля времени, когда процессы контейнера ждут память (PSI, cgroup v2). Это и есть признак
    «ядро непрерывно вытесняет страницы» — с ним remind переставал отвечать."""
    def __init__(self):
        self.last = None

    def share(self) -> float | None:
        try:
            line = (_CG2 / "memory.pressure").read_text().splitlines()[0]   # some avg10=… total=мкс
            total = int(line.rsplit("total=", 1)[1])
        except (OSError, ValueError, IndexError):
            return None
        now = time.monotonic()
        prev, self.last = self.last, (now, total)
        if not prev or now <= prev[0]:
            return 0.0
        return min(100.0, (total - prev[1]) / 1e6 / (now - prev[0]) * 100)


def _pss_mb(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/smaps_rollup").read_text().splitlines():
            if line.startswith("Pss:"):
                return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        pass
    return _rss_mb(pid)


def _rss_mb(pid: int) -> int:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) // 1024
    except (OSError, ValueError, IndexError):
        pass
    return 0


def _children(pid: int) -> list[int]:
    out = []
    for d in Path("/proc").iterdir():
        if d.name.isdigit():
            try:
                if int((d / "stat").read_text().rsplit(")", 1)[1].split()[1]) == pid:
                    out.append(int(d.name))
            except (OSError, ValueError, IndexError):
                pass
    return out


def _tree(pid: int) -> list[int]:
    todo, seen = [pid], []
    while todo:
        p = todo.pop()
        seen.append(p)
        todo += _children(p)
    return seen


def mem_snapshot():
    me = os.getpid()
    br = ex.proc.pid if ex.proc and ex.proc.poll() is None else None
    br_pids = set(_tree(br)) if br else set()
    driver = sum(_pss_mb(p) for c in _children(me) if c not in br_pids for p in _tree(c))
    cg = _cg_mem()
    mem.update(limit_mb=mem_limit_bytes() // 2 ** 20, used_mb=max(0, mem_used_bytes()) // 2 ** 20,
               ws_mb=(cg[1] if cg else 0) // 2 ** 20,
               browser_mb=sum(_pss_mb(p) for p in br_pids), driver_mb=driver, app_mb=_pss_mb(me))
    mem["peak_mb"] = max(mem["peak_mb"], mem["used_mb"])
    mem["browser_peak_mb"] = max(mem["browser_peak_mb"], mem["browser_mb"])


def _mem_line() -> str:
    return (f"память: {mem['used_mb']} из {mem['limit_mb']} МиБ (с кэшем {mem['ws_mb']}, общая {mem['shmem_mb']}) — remind {mem['app_mb']}, "
            f"драйвер {mem['driver_mb']}, браузер {mem['browser_mb']} (пик браузера {mem['browser_peak_mb']}); "
            f"ожидание памяти {mem['psi_pct']}% (пик {mem['psi_peak_pct']}%)")


def _mem_guard():
    import signal
    last_log = 0.0
    psi = _Psi()
    hot = 0                              # сколько замеров подряд процессы ждут память
    while True:
        time.sleep(0.5)                  # при загрузке eXpress браузер растёт на 30+ МиБ в секунду
        try:
            share = psi.share()
            if share is not None:
                mem["psi_pct"] = round(share)
                mem["psi_peak_pct"] = max(mem["psi_peak_pct"], mem["psi_pct"])
            proc = ex.proc
            if not proc or proc.poll() is not None:
                hot = 0
                continue
            used, limit = mem_used_bytes(), mem_limit_bytes()
            hot = hot + 1 if MEM_PSI_PCT and share is not None and share >= MEM_PSI_PCT else 0
            over = used and used > limit * MEM_GUARD_PCT / 100
            if over or hot >= 4:         # 4 замера = 2 с подряд
                why = (f"на {used // 2 ** 20} из {limit // 2 ** 20} МиБ (порог {MEM_GUARD_PCT}%)" if over else
                       f"процессы {mem['psi_pct']}% времени ждут память (порог {MEM_PSI_PCT}%)")
                hot = 0
                mem_snapshot()
                try:
                    os.killpg(proc.pid, signal.SIGKILL)  # браузер со всеми его процессами
                except OSError:
                    proc.kill()
                ex.cooldown_until = time.time() + COOLDOWN
                mem["guard_kills"] += 1
                ev(f"сторож памяти: браузер остановлен {why}, пауза {COOLDOWN} с; {_mem_line()}", logging.WARNING)
                state["last_error"] = f"{time.strftime('%H:%M:%S')} браузеру не хватило памяти"
                last_log = time.time()
            elif time.time() - last_log > 30:
                mem_snapshot()
                log.info(_mem_line())
                last_log = time.time()
        except Exception as e:
            log.warning(f"сторож памяти: {e}")


def _clean_profile_cache(profile: Path):
    """Кэши Chromium перед запуском: вход и данные eXpress (cookies, IndexedDB, Local Storage) не трогаем."""
    import shutil
    for sub in ("Default/Cache", "Default/Code Cache", "Default/GPUCache", "Default/DawnCache",
                "Default/DawnGraphiteCache", "Default/DawnWebGPUCache", "GrShaderCache", "ShaderCache",
                "GraphiteDawnCache", "Default/Service Worker/CacheStorage"):
        shutil.rmtree(profile / sub, ignore_errors=True)


def _dir_mb(path: Path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total // 2 ** 20


class Express:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.page = None
        self.ctx = None
        self.pw = None
        self.proc = None
        self.browser = None
        self.last_used = 0.0
        self.started_at = 0.0
        self.cooldown_until = 0.0
        self.cdp = None
        self.img_blocked = False
        self.ws_last = 0.0        # последний кадр websocket eXpress: признак живой связи с сервером
        self.ws_since = 0.0

    async def start(self):
        """Chromium запускается отдельным процессом с низким приоритетом (nice 15) и
        урезанной памятью, чтобы не душить Flask и напоминания; Playwright цепляется по CDP."""
        import subprocess, socket
        if not self.pw:
            if PW_NODE_OPTIONS:
                os.environ["NODE_OPTIONS"] = PW_NODE_OPTIONS
            self.pw = await async_playwright().start()
            _renice_children()   # драйвер Playwright (node) тоже на низкий приоритет
        profile = DATA / "chrome-profile"
        profile.mkdir(parents=True, exist_ok=True)
        _clean_profile_cache(profile)
        try:
            idb = _dir_mb(profile / "Default" / "IndexedDB")
            ev(f"профиль браузера: {_dir_mb(profile)} МБ, из них IndexedDB eXpress {idb} МБ")
        except Exception:
            pass
        for f in ("SingletonLock", "SingletonCookie", "SingletonSocket"):
            (profile / f).unlink(missing_ok=True)     # остатки после перезапуска контейнера
        if self.proc and self.proc.poll() is None:
            self.proc.kill()
        mem["browser_peak_mb"] = 0
        with socket.socket() as sk:
            sk.bind(("127.0.0.1", 0)); port = sk.getsockname()[1]
        cmd = ["nice", "-n", "15", _browser_exe(self.pw), "--headless",
               f"--remote-debugging-port={port}", f"--user-data-dir={profile}",
               "--no-sandbox", "--disable-dev-shm-usage", "--disable-gpu",
               "--disable-extensions", "--disable-background-networking", "--disable-sync",
               "--disable-component-update", "--disable-default-apps", "--no-first-run",
               "--mute-audio", "--single-process", "--enable-low-end-device-mode",
               "--disable-features=site-per-process,Translate,MediaRouter,OptimizationHints",
               f"--js-flags=--max-old-space-size={JS_HEAP_MB} --max-semi-space-size=2 --optimize-for-size",
               "--disk-cache-size=1", "--media-cache-size=1", "--aggressive-cache-discard",
               "--disable-back-forward-cache", "--disable-breakpad", "--disable-crash-reporter",
               "--window-size=900,700", "--lang=ru-RU", "about:blank"]
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                     start_new_session=True)   # своя группа — сторож убьёт её целиком
        try:   # при нехватке памяти ядро должно убить Chromium, а не процесс с напоминаниями
            Path(f"/proc/{self.proc.pid}/oom_score_adj").write_text("1000")
        except OSError:
            pass
        for _ in range(60):
            try:
                self.browser = await self.pw.chromium.connect_over_cdp(f"http://127.0.0.1:{port}")
                break
            except Exception:
                if self.proc.poll() is not None:
                    raise RuntimeError(f"Chromium завершился с кодом {self.proc.returncode}")
                await asyncio.sleep(1)
        else:
            raise RuntimeError("Chromium не ответил за 60 с")
        self.ctx = self.browser.contexts[0]
        self.page = self.ctx.pages[0] if self.ctx.pages else await self.ctx.new_page()
        await self.watch_ws(self.page)
        self.img_blocked = False
        try:   # блокировка внутри Chromium, без пересылки каждого запроса в Python
            self.cdp = await self.ctx.new_cdp_session(self.page)
            await self.cdp.send("Network.enable")
            await self._block(images=False)
        except Exception as e:
            ev(f"не удалось включить блокировку ресурсов: {e}", logging.WARNING)
        try:   # без анимаций страница eXpress меньше перерисовывается
            await self.page.emulate_media(reduced_motion="reduce")
        except Exception:
            pass
        self.started_at = time.time()
        state["browser"] = "работает"
        ev("браузер запущен")
        await self.ensure_page()

    async def _block(self, images: bool):
        urls = ["*.ttf*", "*.woff*", "*.otf*", "*sentry*", "*.mp4*", "*.mp3*", "*.webm*", "*.ogg*"]
        if images:     # после входа картинки (аватары, эмодзи, превью) для отправки не нужны; QR — до входа
            urls += ["*.png*", "*.jpg*", "*.jpeg*", "*.gif*", "*.webp*", "*.svg*", "*.ico*"]
        await self.cdp.send("Network.setBlockedURLs", {"urls": urls})
        self.img_blocked = images

    def running(self) -> bool:
        return bool(self.proc and self.proc.poll() is None and self.page)

    async def awake(self):
        """Браузер поднимается только когда нужен: в простое его нет, памяти и CPU он не ест."""
        self.last_used = time.time()
        if not self.running():
            wait = self.cooldown_until - time.time()
            if wait > 0:       # после долгой работы даём CPU остыть, иначе remind перестаёт отвечать
                state["browser"] = f"пауза {int(wait)} с для разгрузки CPU"
                await asyncio.sleep(wait)
            state["browser"] = "запуск"
            await self.start()
        self.last_used = time.time()

    async def sleep(self, reason=""):
        if not self.proc:
            return
        try:
            cdp = await self.browser.new_browser_cdp_session()
            await cdp.send("Browser.close")            # штатное закрытие, профиль сохраняется
        except Exception:
            pass
        for _ in range(30):
            if self.proc.poll() is not None:
                break
            await asyncio.sleep(0.5)
        else:
            self.proc.kill()
        self.proc = self.page = self.ctx = self.browser = None
        await self._stop_driver()
        state["browser"] = "спит (запустится при новом сообщении)"
        mem_snapshot()
        ev(f"браузер закрыт{reason}; {_mem_line()}")

    async def _stop_driver(self):
        """Драйвер Playwright (node) без браузера не нужен, а память держит — гасим вместе с браузером."""
        if self.pw:
            try:
                await asyncio.wait_for(self.pw.stop(), 15)
            except Exception:
                pass
            self.pw = None

    async def ensure_page(self) -> bool:
        """Открывает corp.express, если вкладка ещё не там; ошибки сети не роняют мост."""
        if "corp.express" in (self.page.url or ""):
            return True
        t0 = time.time()
        try:
            await self.page.goto(WEB_URL, wait_until="commit", timeout=120000)
            await self.page.wait_for_load_state("domcontentloaded", timeout=120000)
            ev(f"corp.express открыт за {time.time() - t0:.1f} с")
            return True
        except Exception as e:
            ev(f"corp.express не открылся за {time.time() - t0:.0f} с: {str(e).splitlines()[0]}", logging.ERROR)
            state["last_error"] = f"{time.strftime('%H:%M:%S')} corp.express недоступен"
            return False

    async def check_login(self) -> bool:
        p = self.page
        if not await self.ensure_page():
            state["logged_in"] = False
            return False
        try:
            await p.locator(f"{S_ENTRY}, .slate-message-input, canvas, img[src*=qr]").or_(
                p.get_by_text(re.compile("QR"))).first.wait_for(timeout=20000)
        except PWTimeout:
            pass
        ok = await p.locator(S_ENTRY).count() > 0 or await p.locator(".slate-message-input").count() > 0
        if ok != state["logged_in"]:
            ev("вход в eXpress выполнен" if ok else "нужен вход в eXpress по QR-коду",
               logging.INFO if ok else logging.WARNING)
        state["logged_in"] = ok
        if ok:
            if self.cdp and not self.img_blocked:
                try:
                    await self._block(images=True)
                except Exception:
                    pass
            try:
                await self.dismiss_popups()
            except Exception as e:
                ev(f"не удалось закрыть окно eXpress: {e}", logging.WARNING)
        return ok

    async def dismiss_popups(self):
        """Закрывает рекламные и информационные окна eXpress («Ваши возможности в eXpress» и т. п.)."""
        p = self.page
        for _ in range(3):
            btn = p.get_by_text(re.compile(r"^\s*(Больше не показывать|Don't show again|Не сейчас|Понятно|Закрыть)\s*$"))
            if await btn.count() and await btn.first.is_visible():
                await btn.first.click(timeout=5000)
                ev("закрыто всплывающее окно eXpress")
                await p.wait_for_timeout(500)
                continue
            dlg = p.locator("[role=dialog], .modal, [class*=modal]").filter(has_text=re.compile("eXpress"))
            if await dlg.count() and await dlg.first.is_visible():
                await p.keyboard.press("Escape")
                await p.wait_for_timeout(500)
                if await dlg.count() and await dlg.first.is_visible():
                    close = dlg.first.locator("button, [class*=close]").filter(has_not_text=re.compile(r"\w"))
                    if await close.count():
                        await close.first.click(timeout=5000)
                        await p.wait_for_timeout(500)
                continue
            break

    async def open_chat(self):
        p = self.page
        await self.dismiss_popups()
        active = p.locator(f"{S_ENTRY}.chat-list-entry--active {S_ENTRY_NAME}")
        if await active.count() and (await active.first.inner_text()).strip() == EX_CHAT:
            return
        entry = p.locator(S_ENTRY).filter(has=p.locator(S_ENTRY_NAME, has_text=re.compile(
            rf"^\s*{re.escape(EX_CHAT)}\s*$")))
        if not await entry.count():
            raise RuntimeError(f"чат «{EX_CHAT}» не найден в списке чатов")
        await entry.first.click()
        # не wait_for_selector: на медленной странице он может не дождаться уже видимого поля
        box = p.locator(S_INPUT).first
        for _ in range(3):
            try:
                await box.wait_for(state="visible", timeout=20000)
                return
            except PWTimeout:
                if await box.count() and await box.is_visible():
                    return
                await self.dismiss_popups()
        raise RuntimeError("поле ввода чата eXpress не появилось за 60 с")

    async def _type(self, text: str):
        p = self.page
        box = p.locator(S_INPUT).first
        await box.click()
        lines = text.split("\n")
        for i, line in enumerate(lines):
            if line:
                await p.keyboard.insert_text(line)
            if i < len(lines) - 1:
                await p.keyboard.press("Shift+Enter")

    async def _composer_empty(self) -> bool:
        # innerText содержит подсказку «Введите сообщение», поэтому берём только строки Slate
        txt = await self.page.locator(S_INPUT).first.evaluate(
            "e => [...e.querySelectorAll('[data-slate-string]')].map(x => x.textContent).join('')")
        has_file = await self.page.locator(".input-attachment__file").count()
        return txt.replace("\ufeff", "").strip() == "" and not has_file

    async def _last_outgoing(self) -> str:
        return await self.page.evaluate(
            "() => { const m = [...document.querySelectorAll('.chat-message')]; "
            "return m.length ? m[m.length - 1].innerText : ''; }")

    async def _last_my_id(self) -> str | None:
        return await self.page.evaluate(
            "() => { const m = [...document.querySelectorAll('.chat-message')]"
            ".filter(e => e.querySelector('.chat-message__bubble--my')); "
            "return m.length ? m[m.length - 1].id || null : null; }")

    async def edit(self, ex_id: str, text: str):
        """Правит своё сообщение в eXpress по его id. False — не найдено или правка не удалась;
        "noedit" — eXpress не предлагает «Изменить» (сообщение не отправлено на сервер или слишком старое)."""
        if not state["logged_in"]:
            return False
        async with self.lock:
            try:
                await self.awake()
                if not await self.check_login():
                    return False
                await self.open_chat()
                p = self.page
                msg = await self._find_my(ex_id)
                if msg is None:
                    ev(f"сообщение {ex_id} не найдено в чате eXpress", logging.WARNING)
                    return False
                cur = await msg.locator(".chat-message__text").first.inner_text() if await msg.locator(
                    ".chat-message__text").count() else ""
                if _norm(cur) == _norm(text):
                    return True                         # правка уже применена прошлой попыткой
                await msg.locator(".chat-message__bubble").first.click(button="right")
                await p.wait_for_timeout(600)
                item = p.locator(".message-menu__root-item").filter(
                    has_text=re.compile(r"^\s*(Edit|Изменить|Редактировать)\s*$"))
                if not await item.count():
                    await p.keyboard.press("Escape")
                    ev(f"eXpress не даёт изменить сообщение {ex_id}: в его меню нет пункта «Изменить»",
                       logging.WARNING)
                    return "noedit"
                await item.first.evaluate("e => e.click()")   # меню бывает за краем окна
                await p.wait_for_timeout(800)
                box = p.locator(S_INPUT).first
                await box.click()
                await p.keyboard.press("Control+A")
                await p.keyboard.press("Delete")
                await self._type(text or " ")
                await p.keyboard.press("Enter")
                want = next((l for l in text.split("\n")[::-1] if l.strip()), "")[:60]
                for _ in range(16):
                    await p.wait_for_timeout(500)
                    if want in (await msg.inner_text()) and await self._composer_empty():
                        self.last_used = time.time()
                        return True
                raise RuntimeError("текст сообщения не обновился")
            except Exception as e:
                state["last_error"] = f"{time.strftime('%H:%M:%S')} правка: {e}"
                ev(f"ошибка правки {ex_id}: {e}", logging.ERROR)
                try:
                    await self.page.reload(wait_until="commit", timeout=120000)
                except Exception:
                    pass
                return False

    async def _find_my(self, ex_id: str):
        p = self.page
        msg = p.locator(f'.chat-message[id="{ex_id}"]')
        for _ in range(15):                 # старые сообщения подгружаются при прокрутке вверх
            if await msg.count():
                break
            await p.evaluate("() => { const c = document.querySelector('.chat-message')?.parentElement; "
                             "let e = c; while (e && e.scrollHeight <= e.clientHeight) e = e.parentElement; "
                             "if (e) e.scrollTop = 0; }")
            await p.wait_for_timeout(1200)
        if not await msg.count() or await msg.first.locator(".chat-message__bubble--my").count() == 0:
            return None
        await msg.first.scroll_into_view_if_needed()
        return msg.first

    async def _delete_action(self, modal) -> bool:
        """После пункта «Удалить» eXpress показывает либо сразу окно подтверждения, либо режим
        выбора сообщений с кнопкой «Удалить». Поиск — одним проходом JS на странице (раньше локаторы
        Playwright перебирали весь DOM eXpress по многу раз и забирали CPU у remind)."""
        p = self.page
        js = r"""(click) => {
            if (document.querySelector('.ReactModal__Content')) return 'modal';
            if (!click) return null;
            const rx = /^(удалить|delete)(\s*\(?\d+\)?)?$/i;
            const lbl = e => ((e.getAttribute('aria-label') || '') + ' ' + (e.getAttribute('title') || '')).trim();
            const vis = e => { const r = e.getBoundingClientRect(); return r.width > 0 && r.height > 0; };
            const all = [...document.querySelectorAll('button, [role=button], span, div, a, svg')]
                .filter(e => !e.closest('.message-menu__root-item, .chat-message') && vis(e) &&
                    ((e.childElementCount === 0 || e.matches('button, [role=button]')) &&
                     rx.test((e.textContent || '').trim()) || rx.test(lbl(e))));
            const el = all.pop();
            if (!el) return null;
            (el.closest('button, [role=button]') || el).click();
            return el.tagName.toLowerCase() + '.' + String(el.className || '').trim().split(/\s+/)[0];
        }"""
        clicked = None
        for _ in range(16):
            r = await p.evaluate(js, clicked is None)
            if r == "modal" or await modal.count():
                if clicked:
                    ev(f"удаление: окно подтверждения открыто кнопкой {clicked}")
                return True
            if r:
                clicked = r
            await p.wait_for_timeout(500)
        return False

    async def _delete_diag(self, why: str):
        """Пишет в журнал, какие элементы с «Удалить» видны на странице, — чтобы поправить мост."""
        try:
            info = await self.page.evaluate(r"""() => [...document.querySelectorAll('body *')]
                .filter(e => e.offsetParent !== null && /удал|delete/i.test(
                    (e.getAttribute('aria-label') || '') + ' ' + (e.getAttribute('title') || '') + ' ' +
                    (e.childElementCount === 0 ? e.textContent : '')))
                .slice(0, 12).map(e => e.tagName.toLowerCase() + '.' +
                    String(e.className || '').trim().split(/\s+/).slice(0, 3).join('.') + ' «' +
                    (e.textContent || e.getAttribute('aria-label') || e.title || '').trim().slice(0, 30) + '»')""")
        except Exception as e:
            info = [f"не удалось осмотреть страницу: {e}"]
        ev(f"удаление: {why}. Видно на странице: " + ("; ".join(info) or "ничего с «Удалить»"),
           logging.WARNING)
        try:
            await self.page.screenshot(path=str(DATA / "bridge_delete_fail.png"))
        except Exception:
            pass

    async def delete(self, ex_id: str) -> bool | None:
        """Удаляет своё сообщение в eXpress у всех по его id. None — сообщение не найдено."""
        if not state["logged_in"]:
            return False
        async with self.lock:
            try:
                await self.awake()
                if not await self.check_login():
                    return False
                await self.open_chat()
                p = self.page
                msg = await self._find_my(ex_id)
                if msg is None or await self.status(ex_id) == "deleted":
                    ev(f"сообщение {ex_id} не найдено в чате eXpress или уже удалено", logging.WARNING)
                    return None
                await msg.locator(".chat-message__bubble").first.click(button="right")
                await p.wait_for_timeout(600)
                item = p.locator(".message-menu__root-item").filter(
                    has_text=re.compile(r"^\s*(Delete|Удалить)\s*$"))
                if not await item.count():
                    await p.keyboard.press("Escape")
                    ev("в меню сообщения нет пункта «Удалить»", logging.WARNING)
                    return False
                await item.first.evaluate("e => e.click()")
                await p.wait_for_timeout(800)
                modal = p.locator(".ReactModal__Content")
                if not await self._delete_action(modal):
                    await self._delete_diag("после пункта меню «Удалить» не появилось окно подтверждения")
                    raise RuntimeError("нет кнопки подтверждения удаления")
                cb = modal.first.locator("input[type=checkbox]")
                if await cb.count() and not await cb.first.is_checked():
                    await cb.first.evaluate("e => e.click()")     # «Удалить у всех»
                    await p.wait_for_timeout(300)
                ok_btn = modal.first.locator(".button--contained--negative")
                if not await ok_btn.count():
                    ok_btn = modal.first.locator("button, [role=button]").filter(has_text=_DEL_RX)
                if not await ok_btn.count():
                    await self._delete_diag("в окне подтверждения нет кнопки «Удалить»")
                    raise RuntimeError("нет кнопки «Удалить» в окне подтверждения")
                await ok_btn.last.evaluate("e => e.click()")
                for _ in range(16):
                    await p.wait_for_timeout(500)
                    if await self.status(ex_id) in ("deleted", "absent"):
                        self.last_used = time.time()
                        return True
                raise RuntimeError("сообщение не удалилось")
            except Exception as e:
                state["last_error"] = f"{time.strftime('%H:%M:%S')} удаление: {str(e).splitlines()[0]}"
                ev(f"ошибка удаления {ex_id}: {str(e).splitlines()[0]}", logging.ERROR)
                try:                       # выйти из меню и режима выбора; тяжёлую перезагрузку eXpress не делаем
                    for _ in range(3):
                        await self.page.keyboard.press("Escape")
                        await self.page.wait_for_timeout(200)
                except Exception:
                    pass
                return False

    # ---------- отправка с подтверждением доставки ----------
    async def watch_ws(self, page):
        """Признак живой связи считает сама страница: раньше каждый кадр websocket eXpress
        передавался в Python, и при частых кадрах это забирало CPU у напоминаний и Flask."""
        js = """(() => {
            const W = window.WebSocket;
            if (!W || W.__bridge) return;
            window.__wsLast = 0; window.__wsSince = 0;
            function X(...a) {
                const ws = new W(...a);
                if (String(a[0]).includes('socket')) {
                    ws.addEventListener('message', () => {
                        const n = Date.now();
                        if (n - window.__wsLast > 60000) window.__wsSince = n;
                        window.__wsLast = n;
                    });
                    ws.addEventListener('close', () => { window.__wsLast = 0; });
                }
                return ws;
            }
            X.prototype = W.prototype;
            for (const k of ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED']) X[k] = W[k];
            X.__bridge = true;
            window.WebSocket = X;
        })()"""
        await page.add_init_script(js)

    async def connected_for(self) -> float:
        """Сколько секунд подряд живо соединение с сервером eXpress (0 — нет связи)."""
        try:
            last, since = await self.page.evaluate("() => [window.__wsLast || 0, window.__wsSince || 0]")
        except Exception:
            return 0.0
        now = time.time() * 1000
        if not last or now - last > 60000:           # heartbeat Phoenix идёт каждые 30 с
            return 0.0
        return (now - since) / 1000

    async def my_ids(self) -> list[str]:
        return await self.page.evaluate(
            "() => [...document.querySelectorAll('.chat-message')]"
            ".filter(e => e.querySelector('.chat-message__bubble--my')).map(e => e.id)")

    async def status(self, ex_id: str) -> str:
        """sent/read/... — сервер принял; local — ещё не отправлено; deleted; absent — нет в чате."""
        return await self.page.evaluate("""(id) => {
            const x = document.getElementById(id);
            if (!x) return 'absent';
            if (x.querySelector('.chat-message__bubble--deleted')) return 'deleted';
            const s = x.querySelector('.chat-message__status');
            const m = s && s.className.match(/chat-message__status--([\\w-]+)/);
            return m ? m[1] : 'nostatus'; }""", ex_id)

    async def wait_status(self, ex_id: str, sec: float) -> str:
        st = "absent"
        for _ in range(int(sec * 2)):
            st = await self.status(ex_id)
            if confirmed(st):
                return st
            await self.page.wait_for_timeout(500)
        return st

    async def find_posted(self, item, trust_new: bool = False) -> str | None:
        """Ищет уже отправленную копию (после сбоя между Enter и записью id), чтобы не задублировать.
        Текст сравнивается только по буквам и цифрам: eXpress показывает эмодзи картинками и
        форматирует разметку, поэтому innerText не совпадает с набранным текстом посимвольно.
        trust_new: сразу после Enter новое собственное сообщение служебного аккаунта — наше."""
        before = set(item.get("before") or [])
        new = [i for i in (await self.my_ids())[-15:] if i not in before]
        if trust_new and new:
            return new[-1]
        head, tail = (_key(x)[:40] for x in item["marker"])
        for i in reversed(new):
            t = _key(await self.page.evaluate("(id) => document.getElementById(id)?.innerText || ''", i))
            if head in t and tail in t:
                return i
        return None

    async def post(self, item):
        """Набирает и отправляет сообщение; запоминает id, присвоенный eXpress (ещё до ответа сервера)."""
        p = self.page
        if not await self._composer_empty():          # остатки прошлой попытки
            for b in await p.locator(".input-attachment__file button").all():
                await b.click()
            await p.locator(S_INPUT).first.click()
            await p.keyboard.press("Control+A")
            await p.keyboard.press("Delete")
        before = await self.my_ids()
        item["before"] = before[-30:]
        if item.get("file"):
            await p.locator(S_IMG if item.get("photo") else S_DOC).first.set_input_files(item["file"])
            await p.wait_for_timeout(1500)
        await self._type(item["text"] or " ")
        item["stage"] = "typed"
        save_outbox()
        await p.keyboard.press("Enter")
        for _ in range(60 if item.get("file") else 20):
            await p.wait_for_timeout(500)
            if await self._composer_empty():
                break
        else:
            raise RuntimeError("сообщение осталось в поле ввода")
        for _ in range(20):
            found = await self.find_posted(item, trust_new=True)
            if found:
                item["ex"], item["stage"] = found, "local"
                save_outbox()
                return
            await p.wait_for_timeout(500)
        raise RuntimeError("отправленное сообщение не появилось в чате")

    async def watchdog(self):
        """Раз в 30 с: закрыть браузер после простоя; пока открыта панель без входа — ловить вход по QR."""
        while True:
            await asyncio.sleep(10)
            if self.running() and state["logged_in"] and time.time() - self.started_at > AWAKE_MAX:
                # предохранитель: браузер не должен часами съедать CPU, даже если очередь застряла
                try:
                    await asyncio.wait_for(self.lock.acquire(), 60)
                except asyncio.TimeoutError:
                    ev("браузер занят дольше лимита — закрываю принудительно", logging.WARNING)
                    self.cooldown_until = time.time() + COOLDOWN
                    if self.proc and self.proc.poll() is None:
                        self.proc.kill()
                    continue
                try:
                    self.cooldown_until = time.time() + COOLDOWN
                    await self.sleep(f": работал дольше {AWAKE_MAX} с, пауза {COOLDOWN} с для разгрузки CPU")
                except Exception as e:
                    ev(f"watchdog: {e}", logging.ERROR)
                finally:
                    self.lock.release()
                continue
            if self.lock.locked():
                continue
            async with self.lock:
                try:
                    if self.proc and self.proc.poll() is not None:
                        ev(f"Chromium завершился (код {self.proc.returncode})", logging.ERROR)
                        self.proc = self.page = self.ctx = self.browser = None
                        await self._stop_driver()
                        state["browser"] = "спит (запустится при новом сообщении)"
                    if not self.running():
                        continue
                    if time.time() - self.last_used > IDLE_SEC and not outbox:
                        await self.sleep(f" после {IDLE_SEC} с простоя")
                    elif not state["logged_in"]:
                        await self.check_login()
                except Exception as e:
                    ev(f"watchdog: {e}", logging.ERROR)


def confirmed(st: str) -> bool:
    return st not in ("local", "absent", "nostatus", "deleted", "error", "failed") and "err" not in st


def _norm(t: str) -> str:
    return re.sub(r"\s+", " ", t or "").strip()


def _key(t: str) -> str:
    """Только буквы и цифры — для сравнения набранного текста с тем, как его показал eXpress."""
    return re.sub(r"[\W_]+", "", (t or "").lower())


def _renice_children(nice=15):
    try:
        for d in Path("/proc").iterdir():
            if d.name.isdigit():
                try:
                    st = (d / "stat").read_text().split()
                    if int(st[3]) == os.getpid():
                        os.setpriority(os.PRIO_PROCESS, int(d.name), nice)
                except (OSError, ValueError, IndexError):
                    pass
    except OSError:
        pass


ex = Express()
bot = None
dp = Dispatcher()
LOOP: asyncio.AbstractEventLoop | None = None


def author(m: Message) -> str:
    if m.sender_chat:
        return m.sender_chat.title or "Канал"
    u = m.from_user
    return " ".join(x for x in (u.first_name, u.last_name) if x) or (u.username or "Без имени")


def media(m: Message):
    if m.photo:
        return m.photo[-1], f"photo_{m.message_id}.jpg", True
    for kind, ext in (("document", ""), ("video", ".mp4"), ("audio", ".mp3"),
                      ("voice", ".ogg"), ("video_note", ".mp4"), ("animation", ".mp4")):
        obj = getattr(m, kind)
        if obj:
            return obj, getattr(obj, "file_name", None) or f"{kind}_{m.message_id}{ext}", False
    return None, None, False


# соответствие сообщений Telegram -> eXpress: {tg_id: {"ex": id в eXpress, "head": заголовок, "text": текст}}
# хранится в /data, чтобы правки работали и после перезапуска
MAP_FILE = DATA / "bridge_map.json"
MAP_MAX = 1000


def _load_map() -> "OrderedDict[str, dict]":
    try:
        return OrderedDict(json.loads(MAP_FILE.read_text()))
    except Exception:
        return OrderedDict()


_map = _load_map()


def _remember(mid: int, **kw):
    k = str(mid)
    rec = _map.get(k, {})
    rec.update({a: b for a, b in kw.items() if b is not None})
    _map[k] = rec
    _map.move_to_end(k)
    while len(_map) > MAP_MAX:
        _map.popitem(last=False)
    try:
        tmp = MAP_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(_map, ensure_ascii=False))
        tmp.replace(MAP_FILE)
    except Exception as e:
        log.warning(f"не удалось сохранить {MAP_FILE}: {e}")


# ---------- удаления: Bot API не сообщает боту об удалённых сообщениях ----------
# Поэтому мост раз в DEL_CHECK_SEC пробует переслать недавние сообщения в служебный чат:
# если Telegram отвечает «сообщение не найдено» — его удалили, и мост удаляет копию в eXpress.
# Пересланные копии в служебном чате сразу удаляются.
SERVICE_FILE = DATA / "bridge_service.json"


def _service_chat() -> int:
    env = int(os.getenv("TG_SERVICE_CHAT_ID", "0") or 0)
    if env:
        return env
    try:
        return int(json.loads(SERVICE_FILE.read_text())["chat_id"])
    except Exception:
        return 0


@dp.message(Command("bridge_service"))
@dp.channel_post(Command("bridge_service"))
async def on_service(m: Message):
    if m.chat.id == TG_CHAT_ID:
        await m.reply("Это основной чат. Отправьте команду в личном чате с ботом или в отдельном закрытом канале.")
        return
    SERVICE_FILE.write_text(json.dumps({"chat_id": m.chat.id}))
    ev(f"служебный чат для отслеживания удалений: {m.chat.id}")
    await m.answer("Готово: этот чат будет служебным для отслеживания удалений. "
                   "Здесь могут на секунду появляться и сразу исчезать копии сообщений.")


def _is_missing(e: Exception) -> bool:
    """Telegram отвечает так только на удалённые сообщения. «can't be forwarded» сюда не входит:
    так отвечают и на живые сообщения (защищённый контент), и мост удалил бы их копии в eXpress."""
    t = str(e).lower()
    return "not found" in t or "message_id_invalid" in t


_warned_protected = False


async def _fwd(service: int, i: int):
    try:
        return await bot.forward_message(service, TG_CHAT_ID, i, disable_notification=True)
    except TelegramRetryAfter as e:
        await asyncio.sleep(e.retry_after + 1)
        return await bot.forward_message(service, TG_CHAT_ID, i, disable_notification=True)


async def _probe(service: int, ids: list[int]) -> list[int]:
    """Возвращает id сообщений, которых больше нет в Telegram."""
    global _warned_protected
    gone, copies = [], []
    try:
        try:
            res = await bot.forward_messages(service, TG_CHAT_ID, ids, disable_notification=True)
            copies = [r.message_id for r in res]
            single = len(copies) < len(ids)       # кого-то нет — проверяем по одному
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
            single = True
        except TelegramBadRequest:
            # если удалены все сообщения пачки, Telegram не пропускает их, а отвечает ошибкой
            # на весь запрос — раньше из-за этого удаление не замечалось
            single = True
        if single:
            for i in ids:
                try:
                    copies.append((await _fwd(service, i)).message_id)
                except TelegramBadRequest as e:
                    if _is_missing(e):
                        gone.append(i)
                    elif "can't be forwarded" in str(e).lower() and not _warned_protected:
                        _warned_protected = True
                        ev("Telegram запрещает пересылку сообщений группы (защищённый контент) — "
                           "удаления по ним не отслеживаются", logging.WARNING)
                await asyncio.sleep(0.05)
    finally:
        for k in range(0, len(copies), 100):
            try:
                await bot.delete_messages(service, copies[k:k + 100])
            except Exception as e:
                log.warning(f"не удалось убрать копии из служебного чата: {e}")
    return gone


async def deletion_watch():
    """Проверка удалений не зависит от eXpress: раньше она пропускалась, пока после перезапуска
    remind браузер ни разу не открывался (флаг входа ложный), и удаления терялись до первой отправки.
    Само удаление в eXpress ждёт входа в очереди, как и отправка."""
    warned = False
    await asyncio.sleep(min(60, DEL_CHECK_SEC))
    while True:
        service = _service_chat()
        if not service:
            if not warned:
                ev("удаления не отслеживаются: отправьте боту в личном чате команду /bridge_service",
                   logging.WARNING)
                warned = True
        else:
            since = time.time() - DEL_WINDOW_H * 3600
            ids = sorted(int(k) for k, r in _map.items()
                         if r.get("ts", 0) >= since and not r.get("deleted"))
            for k in range(0, len(ids), 100):
                try:
                    gone = await _probe(service, ids[k:k + 100])
                except Exception as e:
                    ev(f"проверка удалений: {e}", logging.ERROR)
                    break
                for i in gone:
                    _remember(i, deleted=True)
                    enqueue({"kind": "delete", "tg": i})
                    ev(f"сообщение {i} удалено в Telegram — ставлю удаление в eXpress в очередь")
        await asyncio.sleep(DEL_CHECK_SEC)


@dp.edited_message()
@dp.edited_channel_post()
async def on_edit(m: Message):
    if m.chat.id != TG_CHAT_ID:
        return
    body = m.text or m.caption or ""
    rec = _map.get(str(m.message_id), {})
    old = rec.get("text")
    if old is not None and old == body:
        return                          # меняли не текст (например, реакции или превью ссылки)
    _remember(m.message_id, text=body)
    if _merge_edit(m.message_id, body):
        return
    enqueue({"kind": "edit", "tg": m.message_id, "author": author(m), "body": body, "old": old})


def _merge_edit(n: int, body: str) -> bool:
    """Правка сообщения, которое ещё не ушло в eXpress: меняем текст в самой очереди или в списке
    недоставленных, отдельная правка не нужна. Сообщение, которое уже набирается (первое в очереди
    и с id копии), не трогаем — правка встанет за ним."""
    head = _map.get(str(n), {}).get("head")
    if not head:
        return False
    for where, items in (("в очереди", outbox), ("в списке недоставленных", failed)):
        for it in items:
            if it.get("kind") != "send" or it.get("tg") != n:
                continue
            if items is outbox and (it is outbox[0] or it.get("ex") or it.get("stage") != "new"):
                return False
            note = "\n".join(l for l in it["text"].split("\n")[1:] if l.startswith("[файл"))
            it["text"] = f"{head}\n{body}{chr(10) + note if note else ''}".strip()
            if items is outbox:
                _prep(it)
                save_outbox()
            else:
                save_failed()
            ev(f"правка {n}: сообщение ещё не в eXpress — текст обновлён {where}")
            return True
    return False


def _forget_pending(n: int, why: str):
    """Сообщение удалили в Telegram до доставки — убираем его из очереди и недоставленных."""
    for items, save in ((outbox, save_outbox), (failed, save_failed)):
        drop = [it for it in items if it.get("kind") in ("send", "edit") and it.get("tg") == n
                and not (items is outbox and it is outbox[0])]
        for it in drop:
            items.remove(it)
            if it.get("file"):
                Path(it["file"]).unlink(missing_ok=True)
        if drop:
            save()
            ev(f"сообщение {n} {why} до доставки — убрано из очереди")


@dp.message()
@dp.channel_post()
async def on_message(m: Message):
    if m.chat.id != TG_CHAT_ID:
        ev(f"сообщение из чата {m.chat.id} «{m.chat.title}» — не настроен для пересылки")
        return
    if str(m.message_id) in _map and _map[str(m.message_id)].get("queued"):
        return                          # Telegram прислал апдейт повторно — второй раз не ставим
    head = f"{author(m)}:"
    if m.forward_origin:
        head = f"{author(m)} (переслано):"
    if m.reply_to_message:
        q = (m.reply_to_message.text or m.reply_to_message.caption or "[вложение]").replace("\n", " ")
        head += f"\n» {q[:120]}"
    body = m.text or m.caption or ""
    obj, name, is_photo = media(m)
    path = None
    if obj:
        if (obj.file_size or 0) > MAX_FILE:
            body += f"\n[файл {name} больше {MAX_FILE // 1048576} МБ — не передан]"
        else:
            OUTBOX_DIR.mkdir(parents=True, exist_ok=True)
            path = str(OUTBOX_DIR / f"{m.message_id}_{re.sub(r'[^\w.\-() ]', '_', name)}")
            try:
                await bot.download(obj, destination=path)
            except Exception as e:
                ev(f"файл сообщения {m.message_id} не скачан: {e}", logging.ERROR)
                body += f"\n[файл {name} не удалось получить из Telegram]"
                path = None
    elif not body:
        body = "[стикер, опрос или другой тип сообщения — не поддерживается]"
    _remember(m.message_id, text=m.text or m.caption or "", head=head, ts=int(time.time()), queued=True)
    enqueue({"kind": "send", "tg": m.message_id, "text": f"{head}\n{body}".strip(),
             "file": path, "photo": is_photo, "who": author(m)})


def _queue_own(m: Message):
    """Сообщение, которое бот remind сам отправил в группу (напоминание, ИИ-текст, сводка)."""
    if m.chat.id != TG_CHAT_ID:
        return
    if str(m.message_id) in _map and _map[str(m.message_id)].get("queued"):
        return
    head = f"{author(m)}:"
    body = m.text or m.caption or ""
    if not body:
        return
    _remember(m.message_id, text=body, head=head, ts=int(time.time()), queued=True)
    enqueue({"kind": "send", "tg": m.message_id, "text": f"{head}\n{body}".strip(),
             "file": None, "photo": False, "who": author(m)})
    ev(f"собственное сообщение бота {m.message_id} поставлено в очередь")


def forward_own(m: Message):
    """Вызывается из потока remind после успешной отправки; передаёт сообщение в цикл моста."""
    if LOOP is None or not EX_CHAT:
        return
    try:
        LOOP.call_soon_threadsafe(_queue_own, m)
    except RuntimeError as e:
        log.warning(f"мост не принял собственное сообщение бота: {e}")


RESEND_MARK = DATA / "resend_last_bot.done"


async def resend_last_bot_once(span: int = 300):
    """Разово: находит последнее сообщение бота в группе и ставит его в очередь eXpress.
    Bot API не отдаёт историю, поэтому сообщения по очереди пересылаются в служебный чат
    (копии сразу удаляются), от больших id к меньшим, до первого сообщения самого бота."""
    if RESEND_MARK.exists():
        return
    await asyncio.sleep(20)
    service = _service_chat()
    if not service:
        ev("разовая пересылка последнего сообщения бота: не задан служебный чат", logging.WARNING)
        return
    me = await bot.get_me()
    known = [int(k) for k in _map] or [0]
    top = max(known) + span
    for i in range(top, max(max(known) - span, 0), -1):
        try:
            r = await bot.forward_message(service, TG_CHAT_ID, i, disable_notification=True)
        except TelegramRetryAfter as e:
            await asyncio.sleep(e.retry_after + 1)
            r = await bot.forward_message(service, TG_CHAT_ID, i, disable_notification=True)
        except TelegramBadRequest:
            await asyncio.sleep(0.04)
            continue
        try:
            await bot.delete_message(service, r.message_id)
        except Exception:
            pass
        o = r.forward_origin
        if getattr(getattr(o, "sender_user", None), "id", None) == me.id and (r.text or r.caption):
            body = r.text or r.caption
            if not (str(i) in _map and _map[str(i)].get("queued")):
                head = f"{author(r)}:"
                _remember(i, text=body, head=head, ts=int(time.time()), queued=True)
                enqueue({"kind": "send", "tg": i, "text": f"{head}\n{body}".strip(),
                         "file": None, "photo": False, "who": author(r)})
                ev(f"разово: последнее сообщение бота {i} поставлено в очередь eXpress")
            else:
                ev(f"разово: последнее сообщение бота {i} уже было передано")
            RESEND_MARK.write_text(str(i))
            return
        await asyncio.sleep(0.04)
    ev("разово: сообщение бота в группе не найдено", logging.WARNING)
    RESEND_MARK.write_text("not found")


# ---------- очередь отправки с подтверждением доставки ----------
# Каждое действие (отправка, правка, удаление) лежит в /data/bridge_outbox.json, пока eXpress
# не подтвердит его. Порядок сохраняется, после перезапуска очередь продолжается с того же места.
# Дубли исключены: повторно отправляется только то, чего гарантированно нет в чате —
# по id сообщения eXpress (eXpress сам досылает неотправленное после восстановления связи).
OUTBOX_FILE = DATA / "bridge_outbox.json"
OUTBOX_DIR = DATA / "outbox"
outbox: list = []
FAILED_FILE = DATA / "bridge_failed.json"
FAILED_MAX = 20
failed: list = []          # недоставленные целиком (с вложением) — для переотправки, новые в начале
_wake = asyncio.Event()


def save_failed():
    try:
        tmp = FAILED_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(failed, ensure_ascii=False))
        tmp.replace(FAILED_FILE)
    except Exception as e:
        log.warning(f"не удалось сохранить список недоставленных: {e}")


def load_failed():
    global failed
    try:
        failed = json.loads(FAILED_FILE.read_text())
    except Exception:
        failed = []


def _undelivered_view() -> list:
    return [{"id": f["fid"], "time": f["failed_at"], "tg": f.get("tg"), "kind": f["kind"],
             "text": _preview(f), "reason": f["reason"], "resent": f.get("resent", 0)} for f in failed]


def resend(fid: str | None = None) -> int:
    """Возвращает недоставленные в очередь (одно по id или все). Выполняется в цикле моста.

    Поля ex/stage сохраняются: если копия всё же дошла до eXpress, deliver_send найдёт её
    по id или тексту и не отправит второй раз.
    """
    picked = [f for f in failed if fid is None or f["fid"] == fid]
    for f in reversed(picked):                     # старые первыми — сохраняем порядок
        failed.remove(f)
        item = {k: v for k, v in f.items() if k not in ("fid", "failed_at", "reason")}
        item.update(t=time.time(), tries=0, resent=f.get("resent", 0) + 1)
        if _age_left(item) <= 0:
            ev(f"сообщение {item.get('tg')} старше {MAX_AGE / 3600:g} ч — не отправляю заново", logging.WARNING)
            if item.get("file"):
                Path(item["file"]).unlink(missing_ok=True)
            continue
        if item.get("file") and not Path(item["file"]).exists():
            item.pop("file")                       # вложение потеряно — отправим хотя бы текст
        outbox.append(item)
        ev(f"переотправка: сообщение {item.get('tg')} снова в очереди (раз {item['resent']})")
    if picked:
        save_failed()
        save_outbox()
        _wake.set()
    return len(picked)


def save_outbox():
    try:
        tmp = OUTBOX_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps(outbox, ensure_ascii=False))
        tmp.replace(OUTBOX_FILE)
    except Exception as e:
        log.warning(f"не удалось сохранить очередь: {e}")


def load_outbox():
    global outbox
    try:
        outbox = json.loads(OUTBOX_FILE.read_text())
        if outbox:
            ev(f"в очереди после перезапуска: {len(outbox)} — продолжаю с проверкой доставки")
    except Exception:
        outbox = []


def _prep(item: dict):
    item.setdefault("t", time.time())
    item.setdefault("t0", item["t"])          # когда сообщение пришло из Telegram — для предела MAX_AGE
    item.setdefault("tries", 0)
    if item["kind"] == "send":
        lines = [l for l in item["text"].split("\n") if l.strip()]
        item["marker"] = [lines[0][:60], lines[-1][:60]] if lines else ["", ""]
        item["stage"] = "new"


def enqueue(item: dict):
    _prep(item)
    outbox.append(item)
    save_outbox()
    try:
        _wake.set()
    except RuntimeError:
        pass


def _preview(item) -> str:
    return _norm(item.get("text") or item.get("body") or "")[:80]


def _done(item, ok: bool, note: str):
    if ok:
        state["delivered"] += 1
        state["sent"] += 1
        state["last_ok"] = time.time()
        ev(f"✓ доставлено: {note}")
    else:
        state["failed"] += 1
        failed.insert(0, dict(item, fid=os.urandom(6).hex(), failed_at=time.strftime("%d.%m %H:%M:%S"),
                              reason=note))
        for old in failed[FAILED_MAX:]:            # вытесненные — вложение больше не нужно
            if old.get("file"):
                Path(old["file"]).unlink(missing_ok=True)
        del failed[FAILED_MAX:]
        save_failed()
        state["last_error"] = f"{time.strftime('%H:%M:%S')} не доставлено: {note}"
        ev(f"✗ НЕ доставлено: {note}", logging.ERROR)
        return                                     # вложение храним для переотправки
    f = item.get("file")
    if f:
        Path(f).unlink(missing_ok=True)


async def _ready():
    """Браузер поднят, вход есть, нужный чат открыт. Без входа ждём (браузер не держим)."""
    warned = False
    while True:
        async with ex.lock:
            await ex.awake()
            if await ex.check_login():
                await ex.open_chat()
                return
            ex.last_used = 0
        if not warned:
            ev("очередь ждёт входа в eXpress: откройте вкладку моста и отсканируйте QR-код", logging.WARNING)
            warned = True
        while not state["logged_in"]:
            await asyncio.sleep(30)


async def _reload():
    async with ex.lock:
        try:
            await ex.page.reload(wait_until="commit", timeout=120000)
        except Exception as e:
            ev(f"перезагрузка страницы: {str(e).splitlines()[0]}", logging.WARNING)
    await _ready()


async def deliver_send(item):
    n = item["tg"]
    cycle = 0
    while True:
        await _ready()
        async with ex.lock:
            if not item.get("ex") and item.get("stage") == "typed":
                found = await ex.find_posted(item)       # Enter был нажат, но id не успели записать
                if found:
                    item["ex"], item["stage"] = found, "local"
                    ev(f"сообщение {n} уже было отправлено — повтор не нужен")
                else:
                    item["stage"] = "new"
                save_outbox()
            if not item.get("ex"):
                if item["tries"] >= MAX_TRIES:
                    return _done(item, False, f"сообщение {n}: {MAX_TRIES} попытки отправки без результата")
                item["tries"] += 1
                save_outbox()
                try:
                    await ex.post(item)
                except Exception as e:
                    ev(f"сообщение {n}, попытка {item['tries']}: {e}", logging.WARNING)
            if item.get("ex"):
                # id копии известен сразу после набора, но доставленной она считается только после
                # подтверждения сервера: правки и удаления до этого к ней не применяются
                if _map.get(str(n), {}).get("ex") != item["ex"]:
                    _remember(n, ex=item["ex"], ok=False)
                st = await ex.wait_status(item["ex"], 20)
                if confirmed(st):
                    ex.last_used = time.time()
                    _remember(n, ok=True)
                    return _done(item, True, f"сообщение {n} от {item.get('who')} (id {item['ex'][:8]})")
            else:
                st = "не отправлено"
        if time.time() - item["t"] > DELIVERY_TIMEOUT:
            return _done(item, False, f"сообщение {n}: нет подтверждения сервера eXpress за "
                                      f"{DELIVERY_TIMEOUT // 60} мин (статус {st}); при восстановлении связи "
                                      f"eXpress может дослать его сам")
        cycle += 1
        ev(f"сообщение {n}: сервер eXpress ещё не подтвердил ({st}), проверка №{cycle}", logging.WARNING)
        await asyncio.sleep(min(60, 5 * cycle))
        await _reload()
        if not item.get("ex"):
            continue
        async with ex.lock:
            st = await ex.wait_status(item["ex"], 60)
            if confirmed(st):
                _remember(n, ok=True)
                return _done(item, True, f"сообщение {n} от {item.get('who')} (после проверки №{cycle})")
            if st == "absent" and await ex.connected_for() >= 30 and await ex.my_ids():
                # связь есть, чат загружен, а сообщения нет ни в чате, ни в очереди eXpress
                ev(f"сообщение {n} не найдено в eXpress при живой связи — отправлю заново", logging.WARNING)
                item.pop("ex", None)
                item["stage"] = "new"
                save_outbox()


def _delivered(rec: dict) -> bool:
    """Копия в eXpress принята сервером. Записи до 2026.12.04-5 без флага ok считаются доставленными."""
    return bool(rec.get("ex")) and rec.get("ok", True)


async def _edit_as_send(item, rec: dict, head: str, note: str):
    """Правка уходит новым сообщением (с той же гарантией доставки и пределом MAX_AGE)."""
    n = item["tg"]
    ev(f"правка {n}: {note}")
    item.update(kind="send", text=f"{head}\n{item.get('body') or '[текст удалён]'}", who=item["author"])
    item.pop("ex", None)
    _prep(item)
    save_outbox()
    await deliver_send(item)
    if item.get("ex"):
        _remember(n, head=head)


async def deliver_edit(item):
    n = item["tg"]
    rec = _map.get(str(n), {})
    body = item.get("body") or "[текст удалён]"
    if not _delivered(rec) and _merge_edit(n, item.get("body") or ""):
        return _done(item, True, f"правка {n} учтена в ещё не доставленном сообщении")
    if rec.get("ex") and not _delivered(rec):
        # исходник набран в eXpress, но сервер его не принял: вдруг принял позже — проверяем
        await _ready()
        async with ex.lock:
            st = await ex.status(rec["ex"])
        if confirmed(st):
            _remember(n, ok=True)
            rec = _map[str(n)]
        else:
            # неотправленную копию убираем, чтобы eXpress не дослал старый текст, и отправляем новый
            try:
                await asyncio.wait_for(ex.delete(rec["ex"]), DELETE_TIMEOUT)
            except Exception:
                pass
            _remember(n, ex="", ok=False)
            return await _edit_as_send(item, rec, rec.get("head") or f"{item['author']}:",
                                       f"исходное сообщение не дошло до eXpress (статус {st}) — "
                                       f"отправляю его уже с новым текстом")
    if not rec.get("ex"):
        head = rec.get("head") if rec.get("queued") else None
        if not head:
            head = f"{item['author']} (изменено):"
            if item.get("old"):
                head += f"\n» было: {item['old'].replace(chr(10), ' ')[:120]}"
        return await _edit_as_send(item, rec, head, "исходного сообщения в eXpress нет — отправляю новый текст")
    text = f"{rec.get('head') or item['author'] + ':'}\n{body}"
    for attempt in range(1, MAX_TRIES + 1):
        await _ready()
        r = await ex.edit(rec["ex"], text)
        if r == "noedit":
            head = f"{item['author']} (изменено):"
            if item.get("old"):
                head += f"\n» было: {item['old'].replace(chr(10), ' ')[:120]}"
            return await _edit_as_send(item, rec, head, "eXpress не даёт изменить сообщение — "
                                                        "отправляю исправленный текст новым сообщением")
        if r:
            async with ex.lock:
                st = await ex.wait_status(rec["ex"], 20)
            if confirmed(st):
                return _done(item, True, f"правка сообщения {n}")
            ev(f"правка {n}: сервер ещё не подтвердил ({st})", logging.WARNING)
        if time.time() - item["t"] > DELIVERY_TIMEOUT:
            break
        await asyncio.sleep(5 * attempt)
        await _reload()
    _done(item, False, f"правка сообщения {n} не подтверждена")


async def deliver_delete(item):
    """Одна попытка не дольше DELETE_TIMEOUT. Не получилось — в «Не доставлено» (там есть повтор),
    а очередь идёт дальше: раньше три попытки с перезагрузкой eXpress держали отправку новых сообщений."""
    n = item["tg"]
    ex_id = _map.get(str(n), {}).get("ex")
    _forget_pending(n, "удалено в Telegram")
    if not ex_id:
        return _done(item, True, f"удаление {n}: в eXpress сообщения не было")
    try:
        await asyncio.wait_for(_ready(), 150)
        r = await asyncio.wait_for(ex.delete(ex_id), DELETE_TIMEOUT)
    except asyncio.TimeoutError:
        r = False
        ev(f"удаление сообщения {n}: дольше {DELETE_TIMEOUT} с — прерываю", logging.WARNING)
    if r or r is None:
        return _done(item, True, f"удаление сообщения {n}" + ("" if r else " (уже удалено)"))
    _done(item, False, f"удаление сообщения {n} не выполнено")


def _age_left(item) -> float:
    return item.get("t0", item.get("t", time.time())) + MAX_AGE - time.time()


def _drop_stale(skip_head: bool = False) -> int:
    """Убирает всё, что не доставлено за MAX_AGE (8 ч), из очереди и из списка недоставленных."""
    n = 0
    for items, save in ((outbox, save_outbox), (failed, save_failed)):
        stale = [it for it in items if _age_left(it) <= 0 and not (skip_head and items is outbox
                                                                    and it is outbox[0])]
        for it in stale:
            items.remove(it)
            if it.get("file"):
                Path(it["file"]).unlink(missing_ok=True)
            ev(f"{it['kind']} сообщения {it.get('tg')} не доставлено за {MAX_AGE / 3600:g} ч — "
               f"убрано из очереди", logging.WARNING)
        if stale:
            save()
            n += len(stale)
    return n


async def stale_watch():
    while True:
        await asyncio.sleep(60)
        try:
            _drop_stale(skip_head=True)
        except Exception as e:
            log.warning(f"очистка очереди: {e}")


async def outbox_worker():
    errors = 0
    while True:
        _drop_stale(skip_head=False)
        if not outbox:
            _wake.clear()
            try:
                await asyncio.wait_for(_wake.wait(), 300)
            except asyncio.TimeoutError:
                pass
            continue
        item = outbox[0]
        try:
            handler = {"send": deliver_send, "edit": deliver_edit, "delete": deliver_delete}[item["kind"]]
            try:
                await asyncio.wait_for(handler(item), max(1.0, _age_left(item)))
            except asyncio.TimeoutError:
                # предел 8 ч: дальше не ждём (например, нет входа в eXpress) — элемент уйдёт из очереди
                item["t0"] = 0
                continue
            errors = 0
        except Exception as e:
            errors += 1
            ev(f"очередь (ошибка №{errors}): {str(e).splitlines()[0]}", logging.ERROR)
            first = item.setdefault("err_t", time.time())   # отсчёт с первой ошибки, а не с постановки в очередь:
            if time.time() - first > DELIVERY_TIMEOUT:      # пока remind стоял, попыток не было
                # не держим очередь бесконечно: помечаем и идём дальше
                _done(item, False, f"{item['kind']} сообщения {item.get('tg')}: ошибка браузера eXpress "
                                   f"дольше {DELIVERY_TIMEOUT // 60} мин")
            else:
                if errors >= 3:
                    # закрываем браузер, чтобы не съедать CPU, и начинаем с чистой страницы
                    try:
                        async with ex.lock:
                            await ex.sleep(" после повторяющихся ошибок")
                    except Exception:
                        pass
                await asyncio.sleep(min(300, 10 * 2 ** min(errors - 1, 5)))
                continue                # элемент остаётся в очереди
        if outbox and outbox[0] is item:
            outbox.pop(0)
        save_outbox()


# ---------- запуск в фоне и панель /bridge для Flask ----------
async def _main():
    global bot
    session = AiohttpSession(api=TelegramAPIServer.from_base(TG_API_BASE)) if TG_API_BASE else None
    bot = Bot(TG_TOKEN, session=session) if session else Bot(TG_TOKEN)
    ev(f"мост запущен, версия {VERSION}")
    # браузер при старте не запускаем: он нужен только для отправки и для входа по QR
    state["browser"] = "спит (запустится при новом сообщении или на вкладке моста)"
    asyncio.create_task(ex.watchdog())
    asyncio.create_task(deletion_watch())
    load_outbox()
    load_failed()
    asyncio.create_task(outbox_worker())
    asyncio.create_task(stale_watch())
    asyncio.create_task(resend_last_bot_once())
    # handle_as_tasks=False: строго по порядку; необработанные апдейты Telegram отдаст повторно
    while True:
        try:
            state["telegram"] = "подключён"
            await dp.start_polling(bot, handle_as_tasks=False, handle_signals=False,
                                   allowed_updates=["message", "channel_post", "edited_message", "edited_channel_post"])
        except Exception as e:
            state["telegram"] = f"ошибка: {str(e)[:150]}"
            ev(f"Telegram недоступен, повтор через 30 с: {e}", logging.ERROR)
        await asyncio.sleep(30)


def _thread():
    global LOOP
    LOOP = asyncio.new_event_loop()
    asyncio.set_event_loop(LOOP)
    try:
        LOOP.run_until_complete(_main())
    except Exception as e:
        state["browser"] = f"остановлен: {e}"
        log.exception("мост остановлен")


def start_background() -> bool:
    if not EX_CHAT or not TG_TOKEN:
        log.info("мост выключен: не заданы EXPRESS_CHAT_NAME или токен бота")
        state["browser"] = "выключен (нет EXPRESS_CHAT_NAME)"
        return False
    import threading
    threading.Thread(target=_thread, name="tg2express", daemon=True).start()
    threading.Thread(target=_mem_guard, name="mem-guard", daemon=True).start()
    return True


def _run(coro, timeout=60):
    if not LOOP:
        raise RuntimeError("мост не запущен")
    return asyncio.run_coroutine_threadsafe(coro, LOOP).result(timeout)


def register(flask_app):
    from flask import Response, jsonify, redirect, request

    def need_auth():
        """Тот же вход, что у напоминаний (сессия Flask); Basic оставлен для внешних проверок."""
        from flask import session
        if session.get("logged_in"):
            return None
        a = request.authorization
        if ADMIN_PASSWORD and a and hmac.compare_digest(a.password or "", ADMIN_PASSWORD):
            return None
        return Response("Нужен вход", 401)

    @flask_app.get("/bridge/health")
    def bridge_health():
        return jsonify(status="ok", version=VERSION, logged_in=state["logged_in"],
                       browser=state["browser"], telegram=state["telegram"],
                       sent=state["sent"], failed=state["failed"], pending=len(outbox), mem=mem)

    @flask_app.get("/bridge")
    @flask_app.get("/bridge/")
    def bridge_index():
        return redirect("/#bridge")

    @flask_app.get("/bridge/status")
    def bridge_status():
        if (r := need_auth()):
            return r
        fmt = lambda t: time.strftime("%d.%m %H:%M:%S", time.localtime(t)) if t else "—"
        return jsonify(version=VERSION, enabled=bool(EX_CHAT and TG_TOKEN), browser=state["browser"],
                       telegram=state["telegram"], logged_in=state["logged_in"],
                       express_chat=EX_CHAT, tg_chat_id=TG_CHAT_ID, sent=state["sent"],
                       failed=state["failed"], delivered=state["delivered"], pending=len(outbox),
                       undelivered=_undelivered_view(), last_ok=fmt(state["last_ok"]),
                       last_error=state["last_error"], events=list(events))

    @flask_app.get("/bridge/screenshot.png")
    def bridge_shot():
        if (r := need_auth()):
            return r
        async def shot():
            if not ex.running():
                if state["logged_in"]:
                    return None                 # вход есть — не будим браузер ради картинки
                async with ex.lock:
                    await ex.awake()
                    await ex.ensure_page()
            if not state["logged_in"]:
                ex.last_used = time.time()      # ждём сканирования QR — браузер не усыпляем
            return await ex.page.screenshot(type="jpeg", quality=40)
        try:
            img = _run(shot(), 150)
        except Exception as e:
            return Response(f"браузер не готов: {e}", 503)
        if img is None:
            return Response("браузер спит", 409)
        return Response(img, mimetype="image/jpeg", headers={"Cache-Control": "no-store"})

    @flask_app.post("/bridge/resend")
    def bridge_resend():
        if (r := need_auth()):
            return r
        fid = (request.get_json(silent=True) or {}).get("id") or None   # без id — все недоставленные
        async def go():
            return resend(fid)
        try:
            n = _run(go(), 20)
        except Exception as e:
            return jsonify(ok=False, error=str(e)), 500
        return jsonify(ok=True, queued=n)

    @flask_app.post("/bridge/reload")
    def bridge_reload():
        if (r := need_auth()):
            return r
        async def go():
            async with ex.lock:
                try:
                    await ex.awake()
                    await ex.page.goto(WEB_URL, wait_until="commit", timeout=120000)
                except Exception as e:
                    ev(f"перезагрузка: {e}", logging.ERROR)
                await ex.check_login()
        try:
            _run(go(), 280)
        except Exception as e:
            return jsonify(ok=False, error=str(e)), 500
        return jsonify(ok=True)
