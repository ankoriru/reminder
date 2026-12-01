"""Экономия памяти remind при старте (лимит контейнера 1 ГБ, рядом работает Chromium моста)."""
import sys

AIOGRAM_LAZY = False


def lazy_aiogram():
    """aiogram при импорте строит схемы pydantic для всех ~300 типов Telegram (около 100 МиБ).
    Схемы и так объявлены отложенными (defer_build), но aiogram/types/__init__.py принудительно
    перестраивает каждую ради ссылок между типами. Перехватываем это: пространство имён
    кладём в модули aiogram, а схему pydantic построит при первом использовании типа."""
    global AIOGRAM_LAZY
    import pydantic
    base = pydantic.BaseModel
    orig = base.__dict__["model_rebuild"]
    captured = {}

    def deferred(cls, *args, _types_namespace=None, **kwargs):
        if _types_namespace is not None and cls.__module__.startswith("aiogram."):
            captured.update(_types_namespace)
            return None
        return orig.__func__(cls, *args, _types_namespace=_types_namespace, **kwargs)

    base.model_rebuild = classmethod(deferred)
    try:
        import aiogram, aiogram.types, aiogram.methods  # noqa: F401
    finally:
        base.model_rebuild = orig
    if not captured:
        return
    for name, mod in list(sys.modules.items()):
        if name.startswith("aiogram.") and mod is not None:
            for k, v in captured.items():
                mod.__dict__.setdefault(k, v)
    try:
        _selftest()
        AIOGRAM_LAZY = True
        print("lowmem: схемы aiogram строятся по мере надобности", flush=True)
    except Exception as e:      # что-то пошло не так — строим схемы как обычно, памяти уйдёт больше
        print(f"lowmem: ленивые схемы aiogram не прошли проверку ({e}), строю все сразу", flush=True)
        import aiogram.types as t
        for n in t.__all__:
            ent = getattr(t, n)
            if hasattr(ent, "model_rebuild"):
                ent.model_rebuild(_types_namespace=captured)


def _selftest():
    from aiogram.types import Update
    from aiogram.methods import SendMessage
    chat = {"id": -1, "type": "supergroup", "title": "t"}
    msg = {"message_id": 1, "date": 1700000000, "chat": chat, "text": "x",
           "from": {"id": 1, "is_bot": False, "first_name": "a"},
           "entities": [{"type": "bold", "offset": 0, "length": 1}],
           "reply_to_message": {"message_id": 0, "date": 1700000000, "chat": chat}}
    u = Update.model_validate({"update_id": 1, "message": msg})
    assert u.message.reply_to_message.message_id == 0 and u.message.entities[0].length == 1
    SendMessage(chat_id=1, text="x")


class _LazyModule:
    """Модуль импортируется при первом обращении: pandas (около 50 МиБ) нужен только для загрузки Excel."""
    def __init__(self, name):
        self._name, self._mod = name, None

    def __getattr__(self, attr):
        if self._mod is None:
            import importlib
            self._mod = importlib.import_module(self._name)
        return getattr(self._mod, attr)


def lazy(name):
    return _LazyModule(name)
