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


async def retry_with_backoff(
    func,
    max_retries: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 10.0,
    exponential_base: float = 2.0,
    jitter: bool = True,
    retryable_exceptions: tuple = (aiohttp.ClientError, asyncio.TimeoutError)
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

    Returns:
        Результат выполнения функции
    """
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

                print(f"  ⚠ Ошибка (попытка {attempt + 1}/{max_retries + 1}): {e}")
                print(f"  ⟳ Повтор через {delay:.2f}с...")
                await asyncio.sleep(delay)
            else:
                print(f"  ✗ Превышено количество попыток ({max_retries + 1})")

    raise last_exception


async def download_attachment(
    session: aiohttp.ClientSession,
    confluence_url: str,
    attachment: dict,
    attachments_dir: Path
) -> str:
    """Скачивает вложение и возвращает относительный путь к файлу."""
    filename = attachment.get("title")
    download_url = attachment.get("_links", {}).get("download")

    if not download_url:
        print(f"  ⚠ Нет URL для {filename}")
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
            retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError)
        )
        print(f"  ✓ {filename}")
        return result
    except Exception as e:
        print(f"  ✗ Ошибка загрузки {filename} после всех попыток: {e}")
        return None


async def download_page(
    session: aiohttp.ClientSession,
    confluence: Confluence,
    page_id: str,
    output_dir: str = "downloads"
) -> dict:
    """Скачивает страницу из Confluence со всеми вложениями."""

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
        retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError, Exception)
    )

    # Получаем вложения с ретраями
    attachments = await retry_with_backoff(
        _get_attachments,
        max_retries=3,
        retryable_exceptions=(aiohttp.ClientError, asyncio.TimeoutError, Exception)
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
        print(f"Загрузка {len(attachment_results)} вложений...")
        tasks = [
            download_attachment(session, confluence.url, attachment, attachments_dir)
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

    print(f"\nСтраница '{page_data['title']}' (ID: {page_id}) успешно скачана")
    print(f"Папка: {page_dir}")
    print(f"Вложений скачано: {len(downloaded_attachments)}")

    return page_data


async def process_page(
    session: aiohttp.ClientSession,
    confluence: Confluence,
    db: AsyncDatabase,
    page: ConfluencePage,
    output_dir: str
) -> bool:
    """Обрабатывает одну страницу: скачивает и обновляет БД."""
    print(f"\n{'='*60}")
    print(f"Обработка: {page.page_title} (ID: {page.page_id})")
    print(f"{'='*60}")

    # Сохраняем оригинальный space_key, чтобы не перезаписать его
    original_space_key = page.space_key
    original_page_url = page.page_url

    try:
        # Скачиваем страницу
        page_data = await download_page(session, confluence, page.page_id, output_dir)

        # Обновляем last_edited_date из last_modified в JSON
        page.last_edited_date = page_data.get("last_modified")

        # Обновляем БД: локальная копия теперь актуальна → снимаем needs_update
        page.last_sync_date = datetime.now().isoformat()
        page.update_attempts = 0
        page.last_update_error = None
        page.needs_update = False          # фикс: раньше флаг оставался True
        page.space_key = original_space_key  # Сохраняем оригинальный space_key
        page.page_url = original_page_url    # Сохраняем оригинальный page_url
        await db.update_page(page)

        print(f"✓ БД обновлена: last_sync_date={page.last_sync_date}, last_edited_date={page.last_edited_date}")
        return True

    except Exception as e:
        print(f"✗ Ошибка при обработке страницы {page.page_id}: {e}")

        # Обновляем БД с ошибкой
        page.update_attempts += 1
        page.last_update_error = str(e)
        page.space_key = original_space_key  # Сохраняем оригинальный space_key
        page.page_url = original_page_url    # Сохраняем оригинальный page_url
        await db.update_page(page)

        return False


async def main(page_id: str = None):
    """Основная функция."""
    # Загрузка конфигурации
    config = load_confluence_config()

    if not all([config["url"], config["cookie"]]):
        print("Ошибка: укажите CONFLUENCE_URL и CONFLUENCE_COOKIE в .env")
        return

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

    async with aiohttp.ClientSession(cookies=cookies) as session:

        if page_id_arg:
            # Одиночный режим: скачать конкретную страницу, БД не требуется
            print(f"Скачивание одной страницы (ID: {page_id_arg})")
            try:
                await download_page(session, confluence, page_id_arg, str(output_dir))
            except Exception as e:
                print(f"Ошибка: {e}")
            return

        # Батч-режим: страницы, требующие обновления
        db = AsyncDatabase()
        await db._init_db()

        pages = await db.get_pages_needing_update()

        if pages:
            print(f"Найдено страниц для обновления: {len(pages)}")
        else:
            # Ничего не помечено — скачиваем все известные страницы.
            # Если БД пуста, сначала обходим пространство источника и наполняем БД.
            pages = await db.get_all_pages()

            if not pages:
                print("БД пуста — получаю список страниц из источника...")
                tree = await get_pages_tree_async(config, SPACE_KEY.upper(), ROOT_PAGE_ID)
                for page_info in tree:
                    await db.upsert_page(ConfluencePage(
                        page_id=str(page_info["id"]),
                        page_title=page_info["title"],
                        last_edited_date=page_info["last_modified"],
                        space_key=SPACE_KEY.upper(),
                        page_url=page_info.get("url"),
                        last_sync_date=None,
                    ))
                pages = await db.get_all_pages()

            if not pages:
                print("Страницы не найдены")
                return

            print(f"Скачиваю все страницы: {len(pages)}")

        tasks = [
            process_page(session, confluence, db, page, str(output_dir))
            for page in pages
        ]
        results = await asyncio.gather(*tasks)

    # Вывод результатов
    success_count = sum(1 for r in results if r)
    error_count = len(results) - success_count

    print("\n" + "=" * 60)
    print("РЕЗУЛЬТАТЫ")
    print("=" * 60)
    print(f"Всего обработано: {len(pages)}")
    print(f"Успешно: {success_count}")
    print(f"С ошибками: {error_count}")


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else None))
