"""HTML-роуты веб-сервиса: инфо-страница и (позже) дерево downloads."""

from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from confluence_migration.db import AsyncDatabase
from confluence_migration.config import PROJECT_ROOT, DOWNLOADS_DIR

router = APIRouter()
templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))

# Колонки таблицы `pages` — как есть, в порядке схемы.
PAGES_COLUMNS = [
    "page_id",
    "page_title",
    "last_edited_date",
    "last_check_date",
    "last_sync_date",
    "needs_update",
    "update_attempts",
    "last_update_error",
    "space_key",
    "page_url",
    "is_deleted",
]


def downloads_dir() -> Path:
    """Папка со скачанными страницами (как в config.toml)."""
    return Path(PROJECT_ROOT) / DOWNLOADS_DIR


def get_summary(rows: list[dict]) -> dict:
    """Сводка по страницам: всего / скачано / изменилось / с ошибками / время check."""
    dl = downloads_dir()
    return {
        "total": len(rows),
        "downloaded": sum(1 for r in rows if (dl / f"page_{r['page_id']}").is_dir()),
        "needs_update": sum(1 for r in rows if r["needs_update"]),
        "errors": sum(1 for r in rows if r["last_update_error"]),
        "last_check": max((r["last_check_date"] or "" for r in rows), default=""),
    }


@router.get("/", response_class=HTMLResponse)
async def info_page(request: Request):
    """Инфо-раздел: сырая таблица `pages` + сводка."""
    db = AsyncDatabase()
    await db._init_db()
    rows = await db.get_all_rows_raw(include_deleted=True)
    summary = get_summary(rows)
    return templates.TemplateResponse(
        request,
        "info.html",
        {"rows": rows, "summary": summary, "columns": PAGES_COLUMNS},
    )
