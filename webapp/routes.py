"""HTML-роуты веб-сервиса: инфо-страница и (позже) дерево downloads."""

from pathlib import Path

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from confluence_migration.db import AsyncDatabase
from confluence_migration.config import PROJECT_ROOT, DOWNLOADS_DIR
from confluence_migration.check_pages import run_check
from confluence_migration.download_pages import run_download
from confluence_migration.upload_pages import run_upload

from .tasks import manager
from .tree import build_tree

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
        {"rows": rows, "summary": summary, "columns": PAGES_COLUMNS, "task": manager.snapshot()},
    )


@router.get("/tree", response_class=HTMLResponse)
async def tree_page(request: Request):
    """Раздел downloads: дерево скачанных страниц с вложенностью."""
    roots = build_tree(downloads_dir())
    return templates.TemplateResponse(
        request,
        "tree.html",
        {"roots": roots, "task": manager.snapshot()},
    )


def _task_fragment(request: Request) -> HTMLResponse:
    """HTML-фрагмент блока задач (кнопки + статус + лог)."""
    return templates.TemplateResponse(
        request,
        "_task_status.html",
        {"task": manager.snapshot()},
    )


@router.get("/tasks/status", response_class=HTMLResponse)
async def task_status(request: Request):
    """Текущий статус задачи — цель HTMX-опроса."""
    return _task_fragment(request)


@router.post("/tasks/check", response_class=HTMLResponse)
async def task_check(request: Request):
    """Запустить `check` (обход источника + пометка изменившихся)."""
    manager.start("check", lambda progress: run_check(progress))
    return _task_fragment(request)


@router.post("/tasks/download", response_class=HTMLResponse)
async def task_download(request: Request):
    """Запустить глобальный `download` (семантика CLI)."""
    manager.start("download", lambda progress: run_download(None, progress))
    return _task_fragment(request)


@router.post("/tasks/upload", response_class=HTMLResponse)
async def task_upload(request: Request):
    """Запустить глобальный `upload` (всё из downloads/)."""
    manager.start("upload", lambda progress: run_upload(None, progress))
    return _task_fragment(request)


@router.post("/tree/{page_id}/download", response_class=HTMLResponse)
async def tree_download(request: Request, page_id: str):
    """Перекачать одну страницу из дерева (с записью в БД)."""
    manager.start("download", lambda progress: run_download(page_id, progress))
    return _task_fragment(request)


@router.post("/tree/{page_id}/upload", response_class=HTMLResponse)
async def tree_upload(request: Request, page_id: str):
    """Залить одну страницу из дерева в целевой Confluence."""
    json_path = downloads_dir() / f"page_{page_id}" / f"page_{page_id}.json"
    manager.start("upload", lambda progress: run_upload(str(json_path), progress))
    return _task_fragment(request)
