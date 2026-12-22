"""
Асинхронный скрипт для загрузки страниц в Confluence.

Режимы (через main.py или напрямую):
  uv run main.py upload <PATH_TO_JSON>  — залить одну страницу
  uv run main.py upload                 — залить все страницы из downloads/

Блокирующие вызовы atlassian-python-api выполняются в пуле потоков (asyncio.to_thread),
поэтому страницы реально загружаются параллельно.
"""

import json
import asyncio
import sys
import os
from datetime import datetime
from pathlib import Path
from atlassian import Confluence

from .db import AsyncDatabase, ConfluencePage
from .progress import Progress, DEFAULT_PROGRESS
from .download_pages import RunResult
from .config import (
    load_target_confluence_config,
    parse_cookies,
    build_confluence,
    TARGET_SPACE,
    PARENT_ID,
    DOWNLOADS_DIR,
    PROJECT_ROOT,
)


async def upload_page_async(
    confluence: Confluence,
    db: AsyncDatabase,
    file_path: str,
    page_data: dict,
    target_space: str,
    parent_id: str = None,
    progress: Progress | None = None,
) -> dict:
    """
    Асинхронно загружает страницу в Confluence с вложениями.

    Если страница с таким заголовком уже существует в пространстве,
    её контент будет обновлён.
    """
    progress = progress or DEFAULT_PROGRESS
    title = page_data["title"]
    page_id_from_json = page_data.get("id")

    progress.log(f"\n{'='*60}")
    progress.log(f"Загрузка: {title} (ID: {page_id_from_json})")
    progress.log(f"{'='*60}")

    try:
        # Проверяем существование страницы
        existing_page = await asyncio.to_thread(
            confluence.get_page_by_title, space=target_space, title=title
        )

        if existing_page:
            # Обновляем существующую страницу
            page_id = existing_page["id"]

            # Определяем родительский ID
            update_parent_id = parent_id
            if not update_parent_id:
                ancestors = existing_page.get("ancestors", [])
                if ancestors:
                    update_parent_id = ancestors[-1].get("id") if isinstance(ancestors[-1], dict) else None

            await asyncio.to_thread(
                confluence.update_page,
                page_id=page_id,
                title=title,
                body=page_data["body"]["storage"],
                representation="storage",
                parent_id=update_parent_id,
            )
            progress.log(f"Страница '{title}' обновлена (ID: {page_id})")
            new_page = existing_page
        else:
            # Создаём новую страницу
            new_page = await asyncio.to_thread(
                confluence.create_page,
                space=target_space,
                title=title,
                body=page_data["body"]["storage"],
                parent_id=parent_id,
                representation="storage",
            )
            progress.log(f"Страница '{title}' создана (ID: {new_page.get('id')})")

        page_id = new_page.get("id")

        # Загружаем вложения
        attachments = page_data.get("attachments", [])
        attachments_dir = os.path.join(os.path.dirname(file_path), page_data.get("attachments_dir", "files"))

        if attachments and os.path.exists(attachments_dir):
            progress.log(f"Загрузка {len(attachments)} вложений...")
            for attachment in attachments:
                filename = attachment.get("filename") or attachment.get("title")
                src_file = os.path.join(attachments_dir, filename)

                if not os.path.exists(src_file):
                    progress.log(f"  ⚠ Файл не найден: {filename}")
                    continue

                try:
                    await asyncio.to_thread(
                        confluence.attach_file,
                        filename=src_file,
                        name=filename,
                        content_type=attachment.get("mediaType", "application/octet-stream"),
                        page_id=page_id,
                    )
                    progress.log(f"  ✓ {filename}")
                except Exception as e:
                    progress.log(f"  ✗ {filename}: {e}")

        # Получаем last_modified из JSON для обновления БД
        last_modified = page_data.get("last_modified")

        # Обновляем БД
        db_page = ConfluencePage(
            page_id=page_id_from_json,
            page_title=title,
            last_edited_date=last_modified,
            last_sync_date=datetime.now().isoformat(),
            needs_update=False,
            update_attempts=0,
            last_update_error=None,
            space_key=target_space,
            page_url=f"{confluence.url}/pages/{page_id}",
            is_deleted=False,
        )

        await db.upsert_page(db_page)
        progress.log(f"✓ БД обновлена: last_edited_date={last_modified}")

        return {"success": True, "page_id": page_id, "title": title}

    except Exception as e:
        progress.log(f"✗ Ошибка при загрузке страницы {title}: {e}")

        # Обновляем БД с ошибкой
        if page_id_from_json:
            db_page = ConfluencePage(
                page_id=page_id_from_json,
                page_title=title,
                last_edited_date=page_data.get("last_modified"),
                last_sync_date=datetime.now().isoformat(),
                needs_update=True,
                update_attempts=1,
                last_update_error=str(e),
                space_key=target_space,
                page_url=None,
                is_deleted=False,
            )
            await db.upsert_page(db_page)

        return {"success": False, "error": str(e), "title": title}


async def process_page_file(
    confluence: Confluence,
    db: AsyncDatabase,
    json_file: Path,
    target_space: str,
    parent_id: str = None,
    progress: Progress | None = None,
) -> dict:
    """Обрабатывает один JSON-файл страницы."""
    progress = progress or DEFAULT_PROGRESS
    progress.log(f"\n{'='*60}")
    progress.log(f"Обработка файла: {json_file}")
    progress.log(f"{'='*60}")

    try:
        # Загружаем данные
        with open(json_file, "r", encoding="utf-8") as f:
            page_data = json.load(f)

        result = await upload_page_async(
            confluence,
            db,
            str(json_file),
            page_data,
            target_space,
            parent_id,
            progress,
        )

        return result

    except Exception as e:
        progress.log(f"✗ Ошибка при чтении файла {json_file}: {e}")
        return {"success": False, "error": str(e), "file": str(json_file)}


def find_all_page_json_files(downloads_dir: Path, progress: Progress | None = None) -> list[Path]:
    """Находит все JSON-файлы страниц в папке downloads и подпапках."""
    progress = progress or DEFAULT_PROGRESS
    json_files = []

    if not downloads_dir.exists():
        progress.log(f"Папка {downloads_dir} не найдена")
        return json_files

    # Ищем все page_*.json файлы в подпапках
    for pattern in ["page_*/page_*.json", "page_*.json"]:
        json_files.extend(downloads_dir.glob(pattern))

    # Убираем дубликаты и сортируем
    json_files = sorted(set(json_files))

    return json_files


async def run_upload(page_file: str | None = None, progress: Progress | None = None) -> RunResult:
    """
    Тело команды `upload`.

    - page_file задан: залить одну страницу из JSON-файла.
    - page_file пуст: залить все скачанные страницы из downloads/.
    """
    progress = progress or DEFAULT_PROGRESS

    # Загрузка конфигурации
    config = load_target_confluence_config()

    if not config["target_url"]:
        progress.log("Ошибка: не указан TARGET_CONFLUENCE_URL в .env")
        return RunResult(ok=False, errors=["Не задан TARGET_CONFLUENCE_URL"])

    # Инициализация БД
    db = AsyncDatabase()
    await db._init_db()

    # Инициализация целевого Confluence
    if config.get("target_cookie"):
        # Server / Data Center — авторизация по cookie
        confluence = build_confluence(
            url=config["target_url"],
            cookies=parse_cookies(config["target_cookie"]),
            cloud=False,
        )
    elif config.get("target_username") and config.get("target_token"):
        # Atlassian Cloud — авторизация по username/token
        confluence = build_confluence(
            url=config["target_url"],
            username=config["target_username"],
            password=config["target_token"],
            cloud=True,
        )
    else:
        progress.log("Ошибка: укажите TARGET_CONFLUENCE_COOKIE или TARGET_CONFLUENCE_USERNAME и TARGET_CONFLUENCE_TOKEN в .env")
        return RunResult(ok=False, errors=["Не заданы креды целевого Confluence"])

    # Режим: один файл или все из downloads/
    if page_file:
        json_files = [Path(page_file)]
    else:
        downloads_path = PROJECT_ROOT / DOWNLOADS_DIR
        json_files = find_all_page_json_files(downloads_path, progress)

    if not json_files:
        progress.log("Нет JSON-файлов страниц для загрузки")
        return RunResult(ok=True, total=0)

    progress.log(f"Найдено страниц для загрузки: {len(json_files)}")
    progress.set_total(len(json_files))

    # Обрабатываем все страницы параллельно
    tasks = [
        process_page_file(confluence, db, json_file, TARGET_SPACE, PARENT_ID, progress)
        for json_file in json_files
    ]
    results = await asyncio.gather(*tasks)

    for _ in results:
        progress.advance()

    # Вывод результатов
    success_count = sum(1 for r in results if r.get("success"))
    error_count = len(results) - success_count

    progress.log("\n" + "=" * 60)
    progress.log("РЕЗУЛЬТАТЫ")
    progress.log("=" * 60)
    progress.log(f"Всего обработано: {len(results)}")
    progress.log(f"Успешно: {success_count}")
    progress.log(f"С ошибками: {error_count}")

    errors = []
    if error_count > 0:
        progress.log("\nСтраницы с ошибками:")
        for r in results:
            if not r.get("success"):
                error_info = r.get("error", "Неизвестная ошибка")
                title_or_file = r.get("title") or r.get("file")
                progress.log(f"  - {title_or_file}: {error_info}")
                errors.append(f"{title_or_file}: {error_info}")

    return RunResult(
        ok=error_count == 0,
        total=len(results),
        success=success_count,
        errors=errors,
    )


async def main(page_file: str = None):
    """CLI-обёртка: `uv run main.py upload [PATH_JSON]`."""
    await run_upload(page_file)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1] if len(sys.argv) > 1 else None))
