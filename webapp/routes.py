"""HTML-роуты веб-сервиса.

Структура: общее левое меню (Инфо + дерево страниц) и основная область.
Действия (скачать/залить, глобальные check/download/upload) — только на
странице «Инфо».
"""

import json
from datetime import datetime
from pathlib import Path

from fastapi import APIRouter, Form, HTTPException, Request
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.templating import Jinja2Templates

from confluence_migration.db import AsyncDatabase
from confluence_migration.config import PROJECT_ROOT, DOWNLOADS_DIR, SOURCE_URL
from confluence_migration.check_pages import run_check
from confluence_migration.download_pages import run_download, run_download_tree
from confluence_migration.upload_pages import run_upload

from .tasks import manager
from .tree import build_tree
from .render import render_storage

router = APIRouter()
templates = Jinja2Templates(directory=str(Path(__file__).parent / "templates"))


def _short_dt(value):
    """Дата в вид `ГГГГ-ММ-ДД ЧЧ:ММ:СС` (без микросекунд и зоны)."""
    if not value:
        return value
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return value
    return dt.strftime("%Y-%m-%d %H:%M:%S")


templates.env.filters["shortdt"] = _short_dt

# Колонки-даты в таблице `pages` (для сокращённого вывода).
DATE_COLUMNS = {"last_edited_date", "last_check_date", "last_sync_date"}


def human_size(size: int) -> str:
    """Байты в человекочитаемый вид."""
    value = float(size)
    for unit in ("Б", "КБ", "МБ", "ГБ", "ТБ"):
        if value < 1024 or unit == "ТБ":
            return f"{value:.0f} {unit}" if unit == "Б" else f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} ТБ"


def dir_size(path: Path) -> int:
    """Суммарный размер файлов в каталоге."""
    total = 0
    if not path.exists():
        return 0
    for item in path.rglob("*"):
        if item.is_file():
            try:
                total += item.stat().st_size
            except OSError:
                pass
    return total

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
    "parent_id",
    "position",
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


async def position_map() -> dict[str, int]:
    """page_id → position (ручной порядок страниц в источнике)."""
    db = AsyncDatabase()
    await db._init_db()
    rows = await db.get_all_rows_raw(include_deleted=True)
    return {
        str(r["page_id"]): r["position"]
        for r in rows
        if r.get("position") is not None
    }


async def source_page_url(page_id: str) -> str | None:
    """Ссылка на страницу в исходном Confluence."""
    db = AsyncDatabase()
    await db._init_db()
    async with db.get_connection() as conn:
        cursor = await conn.execute("SELECT page_url FROM pages WHERE page_id = ?", (str(page_id),))
        row = await cursor.fetchone()
    if row and row[0]:
        return row[0]
    if SOURCE_URL:
        return f"{SOURCE_URL}/pages/viewpage.action?pageId={page_id}"
    return None


def get_summary(rows: list[dict]) -> dict:
    """Сводка по страницам: всего / скачано / изменилось / с ошибками / дата check / объём."""
    dl = downloads_dir()
    downloads_bytes = dir_size(dl)
    db_path = Path(PROJECT_ROOT) / "confluence_pages.db"
    db_bytes = db_path.stat().st_size if db_path.exists() else 0
    total_bytes = downloads_bytes + db_bytes
    return {
        "total": len(rows),
        "downloaded": sum(1 for r in rows if (dl / f"page_{r['page_id']}").is_dir()),
        "needs_update": sum(1 for r in rows if r["needs_update"]),
        "errors": sum(1 for r in rows if r["last_update_error"]),
        "last_check": max((r["last_check_date"] or "" for r in rows), default=""),
        "size": total_bytes,
        "size_human": human_size(total_bytes),
        "size_breakdown": f"скачанные страницы: {human_size(downloads_bytes)}, база: {human_size(db_bytes)}",
    }


@router.get("/", response_class=HTMLResponse)
async def info_page(request: Request):
    """«Инфо»: сырая таблица `pages` + сводка + действия."""
    db = AsyncDatabase()
    await db._init_db()
    rows = await db.get_all_rows_raw(include_deleted=True)
    for row in rows:
        row["source_url"] = row.get("page_url") or (
            f"{SOURCE_URL}/pages/viewpage.action?pageId={row['page_id']}" if SOURCE_URL else None
        )
    return templates.TemplateResponse(
        request,
        "info.html",
        {
            "roots": build_tree(downloads_dir(), await position_map()),
            "rows": rows,
            "summary": get_summary(rows),
            "columns": PAGES_COLUMNS,
            "date_columns": DATE_COLUMNS,
            "task": manager.snapshot(),
            "selected": None,
        },
    )


@router.get("/page/{page_id}", response_class=HTMLResponse)
async def page_view(request: Request, page_id: str):
    """Просмотр содержимого страницы (как в Confluence). Без действий."""
    data = load_page_json(page_id)
    page = None
    if data is not None:
        body = (data.get("body") or {}).get("storage")
        page = {
            "id": str(data.get("id") or page_id),
            "title": data.get("title") or f"page_{page_id}",
            "version": data.get("version"),
            "last_modified": data.get("last_modified"),
            "attachments": data.get("attachments") or [],
            "body_html": render_storage(body, page_id, await title_to_id_map()),
        }

    return templates.TemplateResponse(
        request,
        "page.html",
        {
            "roots": build_tree(downloads_dir(), await position_map()),
            "page": page,
            "missing": data is None,
            "selected": str(page_id),
            "source_url": await source_page_url(page_id),
        },
    )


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


@router.post("/tasks/download-tree", response_class=HTMLResponse)
async def task_download_tree(request: Request, root_page_id: str = Form("")):
    """Скачать страницу с указанным pageId вместе со всеми вложенными."""
    root_page_id = (root_page_id or "").strip()
    manager.start("download", lambda progress: run_download_tree(root_page_id, progress))
    return _task_fragment(request)


@router.post("/pages/{page_id}/download", response_class=HTMLResponse)
async def page_download(request: Request, page_id: str):
    """Перекачать одну страницу (с записью в БД)."""
    manager.start("download", lambda progress: run_download(page_id, progress))
    return _task_fragment(request)


@router.post("/pages/{page_id}/upload", response_class=HTMLResponse)
async def page_upload(request: Request, page_id: str):
    """Залить одну страницу в целевой Confluence."""
    json_path = page_json_path(page_id)
    manager.start("upload", lambda progress: run_upload(str(json_path), progress))
    return _task_fragment(request)
