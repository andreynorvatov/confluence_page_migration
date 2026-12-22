"""
Асинхронный скрипт для скачивания страниц из Confluence.

Режимы (через main.py или напрямую):
  uv run main.py download <PAGE_ID>  — скачать одну страницу по ID
  uv run main.py download            — скачать страницы с needs_update=1; если таких нет,
                                       скачать все страницы (а при пустой БД — обойти источник)

Содержимое страницы и вложения сохраняются в downloads/page_<ID>/.
"""

import json
import asyncio
import aiohttp
import random
import sys
from datetime import datetime
from pathlib import Path
from atlassian import Confluence

from .db import AsyncDatabase, ConfluencePage
from .progress import Progress, DEFAULT_PROGRESS, RunResult, run_batch
from .config import (
    load_confluence_config,
    parse_cookies,
    build_confluence,
    DOWNLOADS_DIR,
    SPACE_KEY,
    ROOT_PAGE_ID,
    PROJECT_ROOT,
)
from .check_pages import get_pages_tree_async


def dir_bytes(path: Path) -> int:
    """Суммарный размер файлов в каталоге (тело страницы + вложения)."""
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


async def retry_with_backoff(
    func,
    max_retries: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 10.0,
    exponential_base: float = 2.0,
    jitter: bool = True,
    retryable_exceptions: tuple = (aiohttp.ClientError, asyncio.TimeoutError),
    progress: Progress | None = None,
) -> any:
    """
    Выполняет функцию с ретраями и экспоненциальной задержкой.

    Args:
        func: Асинхронная функция для выполнения
        max_retries: Максимальное количество попыток
        base_delay: Базовая задержка в секундах
        max_delay: Максимальная задержка в секундах
        exponential_base: База экспоненты для задержки
        jitter: Добавлять случайную задержку для предотвращения thundering herd
        retryable_exceptions: Кортеж исключений, при которых делать retry
        progress: Прогресс-объект для строк лога

    Returns:
        Результат выполнения функции
    """
    progress = progress or DEFAULT_PROGRESS
    last_exception = None

    for attempt in range(max_retries + 1):
        try:
            return await func()
        except retryable_exceptions as e:
            last_exception = e

            if attempt < max_retries:
                # Рассчитываем задержку
                delay = min(base_delay * (exponential_base ** attempt), max_delay)
                if jitter:
                    delay = delay * (0.5 + random.random())

                progress.log(f"  ⚠ Ошибка (попытка {attempt + 1}/{max_retries + 1}): {e}")
                progress.log(f"  ⟳ Повтор через {delay:.2f}с...")
                await asyncio.sleep(delay)
            else:
                progress.log(f"  ✗ Превышено количество попыток ({max_retries + 1})")

    raise last_exception


async def download_attachment(
    session: aiohttp.ClientSession,
    confluence_url: str,
    attachment: dict,
    attachments_dir: Path,
    progress: Progress | None = None,
) -> str:
    """Скачивает вложение и возвращает относительный путь к файлу."""
    progress = progress or DEFAULT_PROGRESS
    filename = attachment.get("title")
    download_url = attachment.get("_links", {}).get("download")

    if not download_url:
        progress.log(f"  ⚠ Нет URL для {filename}")
        return None

    # Полный URL - корректно объединяем
    if not download_url.startswith("http"):
        # Убираем trailing slash у confluence_url и leading slash у download_url
        base_url = confluence_url.rstrip("/")
        download_path = download_url.lstrip("/")
        download_url = f"{base_url}/{download_path}"

    async def _download():
        async with session.get(download_url) as response:
            if response.status != 200:
                raise aiohttp.ClientResponseError(
                    response.request_info,
                    response.history,
                    status=response.status,
                    message=f"HTTP {response.status}"
                )

            # Проверяем Content-Length для диагностики
            content_length = response.headers.get("Content-Length")
            if content_length and int(content_length) == 0:
                raise aiohttp.ClientError(f"Пустой контент для {filename}")

            file_path = attachments_dir / filename
            content = await response.read()

            # Проверяем, что контент не пустой
            if not content:
                raise aiohttp.ClientError(f"Получен пустой файл для {filename}")

            with open(file_path, "wb") as f:
                f.write(content)

        return filename

    try:
        result = await retry_with_backoff(
            _download,
            max_retries=3,
            retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError),
            progress=progress,
        )
        progress.log(f"  ✓ {filename}")
        return result
    except Exception as e:
        progress.log(f"  ✗ Ошибка загрузки {filename} после всех попыток: {e}")
        return None


async def download_page(
    session: aiohttp.ClientSession,
    confluence: Confluence,
    page_id: str,
    output_dir: str = "downloads",
    progress: Progress | None = None,
) -> dict:
    """Скачивает страницу из Confluence со всеми вложениями."""
    progress = progress or DEFAULT_PROGRESS

    async def _get_page():
        return await asyncio.to_thread(
            confluence.get_page_by_id,
            page_id,
            expand="body.storage,version,space,ancestors",
        )

    async def _get_attachments():
        return await asyncio.to_thread(
            confluence.get,
            f"rest/api/content/{page_id}/child/attachment",
        )

    # Получаем страницу с ретраями
    page = await retry_with_backoff(
        _get_page,
        max_retries=3,
        retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError, Exception),
        progress=progress,
    )

    # Получаем вложения с ретраями
    attachments = await retry_with_backoff(
        _get_attachments,
        max_retries=3,
        retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError, Exception),
        progress=progress,
    )

    # Создаём директорию для страницы
    page_dir = Path(output_dir) / f"page_{page_id}"
    page_dir.mkdir(parents=True, exist_ok=True)

    # Создаём директорию для вложений
    attachments_dir = page_dir / "files"
    attachments_dir.mkdir(parents=True, exist_ok=True)

    # Скачиваем вложения асинхронно
    downloaded_attachments = []
    attachment_results = attachments.get("results", []) if attachments else []

    if attachment_results:
        progress.log(f"Загрузка {len(attachment_results)} вложений...")
        tasks = [
            download_attachment(session, confluence.url, attachment, attachments_dir, progress)
            for attachment in attachment_results
        ]
        saved_files = await asyncio.gather(*tasks)

        for attachment, saved_file in zip(attachment_results, saved_files):
            if saved_file:
                downloaded_attachments.append({
                    "title": attachment.get("title"),
                    "filename": saved_file,
                    "mediaType": attachment.get("metadata", {}).get("mediaType"),
                })

    page_data = {
        "id": page.get("id"),
        "title": page.get("title"),
        "space": {
            "key": page.get("space", {}).get("key"),
            "name": page.get("space", {}).get("name"),
        },
        "version": page.get("version", {}).get("number"),
        "last_modified": page.get("version", {}).get("when"),
        "body": {
            "storage": page.get("body", {}).get("storage", {}).get("value"),
            "representation": "storage",
        },
        "ancestors": [{"id": a.get("id"), "title": a.get("title")} for a in page.get("ancestors", [])],
        "attachments": downloaded_attachments,
        "attachments_dir": "files",
        "downloaded_at": datetime.now().isoformat(),
    }

    # Сохраняем JSON
    output_file = page_dir / f"page_{page_id}.json"

    with open(output_file, "w", encoding="utf-8") as f:
        json.dump(page_data, f, ensure_ascii=False, indent=2)

    progress.log(f"\nСтраница '{page_data['title']}' (ID: {page_id}) успешно скачана")
    progress.log(f"Папка: {page_dir}")
    progress.log(f"Вложений скачано: {len(downloaded_attachments)}")

    return page_data


async def process_page(
    session: aiohttp.ClientSession,
    confluence: Confluence,
    db: AsyncDatabase,
    page: ConfluencePage,
    output_dir: str,
    progress: Progress | None = None,
) -> bool:
    """Обрабатывает одну страницу: скачивает и обновляет БД."""
    progress = progress or DEFAULT_PROGRESS
    progress.log(f"\n{'='*60}")
    progress.log(f"Обработка: {page.page_title} (ID: {page.page_id})")
    progress.log(f"{'='*60}")

    # Сохраняем оригинальный space_key, чтобы не перезаписать его
    original_space_key = page.space_key

    try:
        # Скачиваем страницу
        page_data = await download_page(session, confluence, page.page_id, output_dir, progress)

        # Размер скачанного контента (тело + вложения) — хранится в БД,
        # чтобы итоговый объём считался суммой, без обхода диска.
        page.content_size = dir_bytes(Path(output_dir) / f"page_{page.page_id}")

        # Обновляем last_edited_date из last_modified в JSON
        page.last_edited_date = page_data.get("last_modified")
        # Название берём из скачанного JSON (у нас его могло не быть).
        if page_data.get("title"):
            page.page_title = page_data["title"]

        # Обновляем БД: локальная копия теперь актуальна → снимаем needs_update
        page.last_sync_date = datetime.now().isoformat()
        page.update_attempts = 0
        page.last_update_error = None
        page.needs_update = False          # фикс: раньше флаг оставался True
        page.space_key = original_space_key  # Сохраняем оригинальный space_key

        # Строка могла отсутствовать в БД (скачивание по ID без check) — тогда вставляем.
        existing = await db.get_page(page.page_id, include_deleted=True)
        if existing is None:
            await db.insert_page(page)
        else:
            # Не затираем название, если у нас его нет.
            if not page.page_title:
                page.page_title = existing.page_title
            await db.update_page(page)

        progress.log(f"✓ БД обновлена: last_sync_date={page.last_sync_date}, last_edited_date={page.last_edited_date}")
        return True

    except Exception as e:
        progress.log(f"✗ Ошибка при обработке страницы {page.page_id}: {e}")

        # Обновляем БД с ошибкой
        page.update_attempts += 1
        page.last_update_error = str(e)
        page.space_key = original_space_key  # Сохраняем оригинальный space_key
        await db.update_page(page)

        return False


async def _download_pages(
    session: aiohttp.ClientSession,
    confluence: Confluence,
    db: AsyncDatabase,
    pages: list[ConfluencePage],
    output_dir,
    progress: Progress,
) -> RunResult:
    """Скачивает пачку страниц, инкрементируя прогресс по мере завершения."""
    progress.set_total(len(pages))
    tasks = [
        process_page(session, confluence, db, page, str(output_dir), progress)
        for page in pages
    ]
    results = await run_batch(tasks, progress)

    success_count = sum(1 for r in results if r)
    error_count = len(results) - success_count

    progress.log("\n" + "=" * 60)
    progress.log("РЕЗУЛЬТАТЫ")
    progress.log("=" * 60)
    progress.log(f"Всего обработано: {len(pages)}")
    progress.log(f"Успешно: {success_count}")
    progress.log(f"С ошибками: {error_count}")

    return RunResult(
        ok=error_count == 0,
        total=len(pages),
        success=success_count,
        errors=[f"{p.page_id}: {p.last_update_error}" for p in pages if p.last_update_error],
    )


async def run_download(page_id: str | None = None, progress: Progress | None = None) -> RunResult:
    """
    Тело команды `download`.

    - page_id задан: скачать одну страницу и записать её состояние в БД.
    - page_id пуст: страницы с needs_update=1; если таких нет — все из БД;
      если БД пуста — обход источника и скачивание всего.
    """
    progress = progress or DEFAULT_PROGRESS

    # Загрузка конфигурации
    config = load_confluence_config()

    if not all([config["url"], config["cookie"]]):
        progress.log("Ошибка: укажите CONFLUENCE_URL и CONFLUENCE_COOKIE в .env")
        return RunResult(ok=False, errors=["Не заданы CONFLUENCE_URL / CONFLUENCE_COOKIE"])

    # Разбираем строку Cookie в словарь
    cookies = parse_cookies(config["cookie"])

    # Инициализация Confluence
    confluence = build_confluence(
        url=config["url"],
        cookies=cookies,
        cloud=False
    )

    # Создаем директорию для загрузок (в корне проекта)
    output_dir = PROJECT_ROOT / DOWNLOADS_DIR
    output_dir.mkdir(parents=True, exist_ok=True)

    # Режим: одна страница по ID или батч из БД
    page_id_arg = page_id.strip() if page_id else None

    db = AsyncDatabase()
    await db._init_db()

    async with aiohttp.ClientSession(cookies=cookies) as session:

        if page_id_arg:
            # Одиночный режим: скачать конкретную страницу и записать в БД
            progress.log(f"Скачивание одной страницы (ID: {page_id_arg})")
            progress.set_total(1)

            page = await db.get_page(page_id_arg, include_deleted=True)
            if page is None:
                page = ConfluencePage(
                    page_id=page_id_arg,
                    page_title="",
                    last_edited_date=None,
                    space_key=SPACE_KEY.upper(),
                )

            ok = await process_page(session, confluence, db, page, str(output_dir), progress)
            progress.advance()
            errors = [] if ok else [f"Страница {page_id_arg} не скачана"]
            return RunResult(ok=ok, total=1, success=1 if ok else 0, errors=errors)

        # Батч-режим: страницы, требующие обновления
        pages = await db.get_pages_needing_update()

        if pages:
            progress.log(f"Найдено страниц для обновления: {len(pages)}")
        else:
            # Ничего не помечено — скачиваем все известные страницы.
            # Если БД пуста, сначала обходим пространство источника и наполняем БД.
            pages = await db.get_all_pages()

            if not pages:
                progress.log("БД пуста — получаю список страниц из источника...")
                tree = await get_pages_tree_async(config, SPACE_KEY.upper(), ROOT_PAGE_ID, progress)
                for page_info in tree:
                    await db.upsert_page(ConfluencePage(
                        page_id=str(page_info["id"]),
                        page_title=page_info["title"],
                        last_edited_date=page_info["last_modified"],
                        space_key=SPACE_KEY.upper(),
                        last_sync_date=None,
                        parent_id=page_info.get("parent_id"),
                        position=page_info.get("position"),
                    ))
                pages = await db.get_all_pages()

            if not pages:
                progress.log("Страницы не найдены")
                return RunResult(ok=True, total=0)

            progress.log(f"Скачиваю все страницы: {len(pages)}")

        return await _download_pages(session, confluence, db, pages, output_dir, progress)


async def run_download_tree(root_page_id: str, progress: Progress | None = None) -> RunResult:
    """
    Устарело: актуализация поддерева выполняется через `run_update(scope_root=...)`.
    Обёртка оставлена для совместимости.
    """
    return await run_update(progress=progress, scope_root=root_page_id)


async def _fetch_page_info(session: aiohttp.ClientSession, base_url: str, page_id: str) -> tuple[int, dict | None]:
    """Статус ответа источника и информация о странице (404 → (404, None))."""
    url = f"{base_url}/rest/api/content/{page_id}?expand=version"
    async with session.get(url) as resp:
        if resp.status != 200:
            return resp.status, None
        data = await resp.json()
    return 200, {
        "id": str(data.get("id")),
        "title": data.get("title"),
        "last_modified": data.get("version", {}).get("when"),
        "parent_id": None,
        "position": data.get("position"),
    }


def _has_local_copy(output_dir, page_id: str) -> bool:
    """Есть ли локальная копия страницы (JSON скачанной страницы)."""
    return (Path(output_dir) / f"page_{page_id}" / f"page_{page_id}.json").exists()


async def run_update(
    progress: Progress | None = None,
    page_id: str | None = None,
    scope_root: str | None = None,
) -> RunResult:
    """
    Актуализирует локальные копии: обходит источник и по каждой странице решает —
    скачать, обновить или только отметить проверенной.

    - `page_id` — только эта страница;
    - `scope_root` — поддерево этой страницы;
    - иначе — поддерево `ROOT_PAGE_ID` из config.toml (пусто → всё пространство).

    Нет в БД или нет локальной копии → скачать.
    Дата источника совпала с БД → файлы не трогаем, обновляем `last_check_date`.
    Даты разошлись → скачиваем новую версию поверх старой.
    Строки БД, которых нет в обходе, не трогаем; `is_deleted` — только по 404.
    """
    progress = progress or DEFAULT_PROGRESS

    config = load_confluence_config()
    if not all([config["url"], config["cookie"]]):
        progress.log("Ошибка: укажите CONFLUENCE_URL и CONFLUENCE_COOKIE в .env")
        return RunResult(ok=False, errors=["Не заданы CONFLUENCE_URL / CONFLUENCE_COOKIE"])

    cookies = parse_cookies(config["cookie"])
    confluence = build_confluence(url=config["url"], cookies=cookies, cloud=False)

    output_dir = PROJECT_ROOT / DOWNLOADS_DIR
    output_dir.mkdir(parents=True, exist_ok=True)

    db = AsyncDatabase()
    await db._init_db()

    async with aiohttp.ClientSession(cookies=cookies) as session:
        if page_id:
            page_id = str(page_id).strip()
            progress.log(f"Актуализация страницы {page_id}...")
            status, info = await _fetch_page_info(session, config["url"], page_id)

            if status == 404:
                progress.log(f"  Страница {page_id} отсутствует в источнике — помечена удалённой")
                await db.mark_page_as_deleted(page_id)
                return RunResult(ok=True, total=1, success=0)
            if status != 200 or info is None:
                msg = f"Не удалось получить страницу {page_id} (HTTP {status})"
                progress.log(f"  {msg}")
                await db.mark_page_update_failed(page_id, msg)
                return RunResult(ok=False, total=1, errors=[msg])

            found = [info]
        else:
            if scope_root is None:
                root = ROOT_PAGE_ID or None        # область из config.toml (пусто → всё пространство)
            else:
                root = str(scope_root).strip()
                if not root:
                    msg = "Не указан pageId — для актуализации поддерева нужен ID страницы"
                    progress.log(msg)
                    return RunResult(ok=False, errors=[msg])
            if root:
                progress.log(f"Обход источника от страницы {root} (включая вложенные)...")
            else:
                progress.log(f"Обход всего пространства {SPACE_KEY.upper()}...")
            found = await get_pages_tree_async(config, SPACE_KEY.upper(), root, progress)

        if not found:
            msg = "Страницы не найдены — проверьте доступ, креды и область обхода"
            progress.log(msg)
            return RunResult(ok=False, errors=[msg])

        progress.log(f"Страниц в источнике: {len(found)}")

        to_download: list[tuple[dict, ConfluencePage | None]] = []
        fresh = 0
        for info in found:
            pid = str(info["id"])
            row = await db.get_page(pid, include_deleted=True)
            if row is None or not _has_local_copy(output_dir, pid):
                to_download.append((info, row))
            elif row.last_edited_date == info["last_modified"]:
                await db.mark_page_checked(pid)   # актуальна: только отметка «проверено»
                fresh += 1
            else:
                to_download.append((info, row))

        progress.log(f"Актуальны, скачивать не нужно: {fresh}")
        progress.log(f"К скачиванию (новые и изменившиеся): {len(to_download)}")

        if not to_download:
            return RunResult(ok=True, total=len(found), success=0)

        pages: list[ConfluencePage] = []
        for info, row in to_download:
            if row is not None:
                page = row
                page.is_deleted = False          # страница есть в источнике
                if info.get("title"):
                    page.page_title = info["title"]
                page.space_key = SPACE_KEY.upper()
                if info.get("parent_id"):
                    page.parent_id = info["parent_id"]
                if info.get("position") is not None:
                    page.position = info["position"]
            else:
                page = ConfluencePage(
                    page_id=str(info["id"]),
                    page_title=info.get("title") or "",
                    last_edited_date=info.get("last_modified"),
                    space_key=SPACE_KEY.upper(),
                    parent_id=info.get("parent_id"),
                    position=info.get("position"),
                )
                await db.upsert_page(page)       # строка заранее: сбой скачивания запишется
            pages.append(page)

        return await _download_pages(session, confluence, db, pages, output_dir, progress)


async def main(page_id: str = None):
    """CLI-обёртка: `uv run main.py download [PAGE_ID]`."""
    await run_download(page_id)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else None))
