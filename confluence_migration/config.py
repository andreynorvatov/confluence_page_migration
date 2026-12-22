"""
Конфигурация миграции.

- Нечувствительные настройки (URL, ключи пространств, ID, лимиты, пути) — в config.toml.
- Секреты (cookie, token, username) — в .env.

Загружается при импорте модуля.
"""

import os
import tomllib
from pathlib import Path
from dotenv import load_dotenv

PACKAGE_DIR = Path(__file__).parent
PROJECT_ROOT = PACKAGE_DIR.parent

# Секреты — .env в корне проекта
load_dotenv(dotenv_path=PROJECT_ROOT / ".env")


def _load_toml() -> dict:
    path = PACKAGE_DIR / "config.toml"
    if not path.exists():
        return {}
    with open(path, "rb") as f:
        return tomllib.load(f)


_cfg = _load_toml()
_source = _cfg.get("source", {})
_target = _cfg.get("target", {})
_download = _cfg.get("download", {})


# ==================== НЕЧУВСТВИТЕЛЬНЫЕ НАСТРОЙКИ (config.toml) ====================

# --- источник ---
SOURCE_URL = (_source.get("url") or "").rstrip("/")
SPACE_KEY = _source.get("space_key", "")
ROOT_PAGE_ID = str(_source["root_page_id"]) if _source.get("root_page_id") else None
MAX_CONCURRENT_REQUESTS = int(_source.get("max_concurrent_requests", 20))

# --- цель ---
TARGET_URL = (_target.get("url") or "").rstrip("/")
TARGET_SPACE = _target.get("space", "")
PARENT_ID = str(_target["parent_id"]) if _target.get("parent_id") else None

# --- прочее ---
DOWNLOADS_DIR = _download.get("dir", "downloads")

# ================================================================================


def parse_cookies(raw: str) -> dict:
    """
    Разбирает строку Cookie из заголовка запроса в словарь.

    Примеры:
        'confluence.list.pages.cookie=list-content-tree; JSESSIONID=0283...'
        → {'confluence.list.pages.cookie': 'list-content-tree',
           'JSESSIONID': '0283...'}
        '02830861AE89BC4E0E99D5AA79B44BA8'  (голое значение без name=)
        → {'JSESSIONID': '02830861AE89BC4E0E99D5AA79B44BA8'}
    """
    if not raw:
        return {}

    raw = raw.strip()

    # Голое значение без name= (скопирован только JSESSIONID) —
    # это сессионная cookie Confluence Server/Data Center.
    if "=" not in raw:
        return {"JSESSIONID": raw}

    cookies = {}
    for part in raw.split(";"):
        part = part.strip()
        if not part or "=" not in part:
            continue
        name, _, value = part.partition("=")
        name = name.strip()
        if name:
            cookies[name] = value.strip()

    return cookies


def build_confluence(**kwargs):
    """
    Создаёт клиент Confluence (atlassian-python-api) с отключённым env-прокси.

    requests иначе подхватывает ALL_PROXY/HTTP_PROXY из окружения и падает с
    'Missing dependencies for SOCKS support', если PySocks не установлен.
    """
    from atlassian import Confluence as _Confluence

    client = _Confluence(**kwargs)
    client._session.trust_env = False
    return client


def load_confluence_config() -> dict:
    """Конфигурация исходного Confluence: URL из config.toml, секреты из .env."""
    return {
        "url": SOURCE_URL,
        "cookie": os.getenv("CONFLUENCE_COOKIE"),
        "username": os.getenv("CONFLUENCE_USERNAME"),
        "token": os.getenv("CONFLUENCE_TOKEN"),
    }


def load_target_confluence_config() -> dict:
    """Конфигурация целевого Confluence: URL из config.toml, секреты из .env."""
    return {
        "target_url": TARGET_URL,
        "target_username": os.getenv("TARGET_CONFLUENCE_USERNAME"),
        "target_token": os.getenv("TARGET_CONFLUENCE_TOKEN"),
        "target_cookie": os.getenv("TARGET_CONFLUENCE_COOKIE"),
    }
