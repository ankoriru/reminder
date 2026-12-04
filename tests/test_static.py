"""Статические проверки: синтаксис всех модулей и формат версии моста."""
import py_compile
import re

from conftest import ROOT


def test_all_python_files_compile():
    files = [p for p in ROOT.rglob("*.py") if ".git" not in p.parts]
    assert files
    for p in files:
        py_compile.compile(str(p), doraise=True)


def test_version_format():
    text = (ROOT / "bridge.py").read_text(encoding="utf-8")
    m = re.search(r'^VERSION = "(\d{4}\.\d{2}\.\d{2}-\d+)"', text, re.M)
    assert m, "VERSION должна быть вида ГГГГ.ММ.ДД-N"


def test_templates_have_bridge_tab():
    html = (ROOT / "templates" / "index.html").read_text(encoding="utf-8")
    for marker in ("/bridge/status", "br-log", "bridgeResend"):
        assert marker in html
