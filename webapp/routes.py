"""HTML-роуты веб-сервиса: инфо-страница, дерево downloads и просмотр страниц."""

import json
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from confluence_migration.db import AsyncDatabase
from confluence_migration.config import PROJECT_ROOT, DOWNLOADS_DIR
from confluence_migration.check_pages import run_check
from confluence_migration.download_pages import run_download
from confluence_migration.upload_pages import run_upload

from .tasks import manager
from .tree import build_tree
from .render import render_storage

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


def page_json_path(page_id: str) -> Path:
    """Путь к JSON-файлу страницы в downloads/."""
    return downloads_dir() / f"page_{page_id}" / f"page_{page_id}.json"


def load_page_json(page_id: str) -> dict | None:
    """Читает JSON страницы; None, если файла нет или он битый."""
    path = page_json_path(page_id)
    if not path.exists():
        return None
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    return data if isinstance(data, dict) else None


async def title_to_id_map() -> dict[str, str]:
    """Заголовок → page_id (для ссылок между страницами)."""
    db = AsyncDatabase()
    await db._init_db()
    rows = await db.get_all_rows_raw(include_deleted=False)
    return {r["page_title"]: r["page_id"] for r in rows if r.get("page_title")}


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


def first_downloaded_id(nodes) -> str | None:
    """Первая скачанная страница в дереве (для показа по умолчанию)."""
    for node in nodes:
        if node.downloaded:
            return node.page_id
        found = first_downloaded_id(node.children)
        if found:
            return found
    return None


async def _render_tree(request: Request, selected_id: str | None = None, missing: bool = False):
    """Дерево downloads слева + (если выбрана) содержимое страницы справа."""
    roots = build_tree(downloads_dir())

    page = None
    if selected_id:
        data = load_page_json(selected_id)
        if data is not None:
            body = (data.get("body") or {}).get("storage")
            page = {
                "id": str(data.get("id") or selected_id),
                "title": data.get("title") or f"page_{selected_id}",
                "version": data.get("version"),
                "last_modified": data.get("last_modified"),
                "attachments": data.get("attachments") or [],
                "body_html": render_storage(body, selected_id, await title_to_id_map()),
            }

    return templates.TemplateResponse(
        request,
        "tree.html",
        {
            "roots": roots,
            "task": manager.snapshot(),
            "page": page,
            "missing": missing,
            "selected": str(selected_id) if selected_id else None,
        },
    )


@router.get("/tree", response_class=HTMLResponse)
async def tree_page(request: Request):
    """Раздел downloads: показываем первую скачанную страницу, если она есть."""
    roots = build_tree(downloads_dir())
    first = first_downloaded_id(roots)
    if first:
        return RedirectResponse(url=f"/tree/{first}", status_code=307)
    return await _render_tree(request)


@router.get("/tree/{page_id}", response_class=HTMLResponse)
async def tree_page_view(request: Request, page_id: str):
    """Раздел downloads: содержимое выбранной страницы."""
    return await _render_tree(request, page_id, missing=load_page_json(page_id) is None)


@router.get("/files/{page_id}/{filename}")
async def page_file(page_id: str, filename: str):
    """Отдаёт вложение скачанной страницы (картинки в теле)."""
    base = (downloads_dir() / f"page_{page_id}" / "files").resolve()
    target = (base / filename).resolve()
    if base not in target.parents or not target.is_file():
        raise HTTPException(status_code=404)
    return FileResponse(target)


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
