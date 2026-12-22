"""
Асинхронный скрипт проверки страниц Confluence.
Получает данные из Confluence параллельно, проверяет наличие в БД и отмечает страницы, требующие обновления.
"""

import asyncio
import time
import aiohttp

from .db import AsyncDatabase, ConfluencePage
from .progress import Progress, DEFAULT_PROGRESS, RunResult
from .config import (
    load_confluence_config,
    parse_cookies,
    SPACE_KEY,
    ROOT_PAGE_ID,
    MAX_CONCURRENT_REQUESTS,
)


async def fetch_page_and_children(
    session: aiohttp.ClientSession,
    page_id: str,
    base_url: str,
    semaphore: asyncio.Semaphore,
    progress: Progress,
    parent_id: str = None,
) -> tuple:
    """Получает страницу и её дочерние страницы с обработкой пагинации."""
    async with semaphore:
        try:
            # Получаем данные страницы
            async with session.get(f"{base_url}/rest/api/content/{page_id}?expand=version") as resp:
                if resp.status != 200:
                    progress.log(f"  ⚠ Страница {page_id}: HTTP {resp.status}")
                    return None, []
                page_data = await resp.json()

            # Получаем дочерние страницы с обработкой пагинации
            children = []
            start = 0
            limit = 100  # Максимальный лимит для уменьшения количества запросов

            while True:
                url = f"{base_url}/rest/api/content/{page_id}/child/page?expand=version&start={start}&limit={limit}"
                async with session.get(url) as resp:
                    if resp.status != 200:
                        break
                    children_data = await resp.json()
                    results = children_data.get("results", [])

                    if not results:
                        break

                    children.extend([
                        {
                            "id": str(child.get("id")),
                            "title": child.get("title"),
                            "last_modified": child.get("version", {}).get("when"),
                            "url": f"{base_url}/pages/viewpage.action?pageId={child.get('id')}",
                            "position": child.get("position"),
                        }
                        for child in results
                    ])

                    # Проверяем, есть ли ещё страницы
                    next_link = children_data.get("_links", {}).get("next")
                    if not next_link:
                        break

                    start += limit

            page_info = {
                "id": str(page_data.get("id")),
                "title": page_data.get("title"),
                "last_modified": page_data.get("version", {}).get("when"),
                "url": f"{base_url}/pages/viewpage.action?pageId={page_id}",
                "parent_id": str(parent_id) if parent_id else None,
                "position": page_data.get("position"),
            }

            return page_info, children

        except Exception as e:
            progress.log(f"  ⚠ Ошибка получения страницы {page_id}: {e}")
            return None, []


async def get_pages_tree_async(config: dict, space_key: str, root_page_id: str = None,
                               progress: Progress | None = None) -> list:
    """
    Получает список страниц пространства асинхронно с использованием BFS.
    """
    progress = progress or DEFAULT_PROGRESS
    base_url = config["url"]
    pages = []
    semaphore = asyncio.Semaphore(MAX_CONCURRENT_REQUESTS)

    cookies = parse_cookies(config.get("cookie"))
    auth = aiohttp.BasicAuth(config["username"], config["token"]) if config.get("username") and config.get("token") else None

    async with aiohttp.ClientSession(cookies=cookies, auth=auth) as session:

        if root_page_id:
            # BFS обход дерева страниц; в очереди — (page_id, parent_id)
            queue = [(str(root_page_id), None)]
            queued = {str(root_page_id)}
            processed = set()

            while queue:
                # Берём текущий уровень
                current_level = queue[:MAX_CONCURRENT_REQUESTS * 2]
                queue = queue[MAX_CONCURRENT_REQUESTS * 2:]

                # Создаём задачи для всех страниц текущего уровня
                tasks = [
                    fetch_page_and_children(session, pid, base_url, semaphore, progress, parent)
                    for pid, parent in current_level
                ]
                results = await asyncio.gather(*tasks, return_exceptions=True)

                for (page_id, parent_id), result in zip(current_level, results):
                    # Нормализуем page_id к строке
                    page_id = str(page_id)

                    if page_id in processed:
                        continue
                    processed.add(page_id)

                    # Обработка ошибок
                    if isinstance(result, Exception):
                        continue

                    if result[0] is None:
                        continue

                    page_info, children = result
                    pages.append(page_info)

                    # Добавляем детей в очередь (только необработанные)
                    for child in children:
                        child_id = str(child["id"])
                        if child_id not in processed and child_id not in queued:
                            queued.add(child_id)
                            queue.append((child_id, page_id))
        else:
            # Получаем все страницы пространства с обработкой пагинации
            pages = []
            start = 0
            limit = 100

            while True:
                url = f"{base_url}/rest/api/content?spaceKey={space_key}&expand=version&start={start}&limit={limit}"
                async with session.get(url) as response:
                    if response.status != 200:
                        break
                    data = await response.json()
                    results = data.get("results", [])

                    if not results:
                        break

                    pages.extend([
                        {
                            "id": str(p.get("id")),
                            "title": p.get("title"),
                            "last_modified": p.get("version", {}).get("when"),
                            "url": f"{base_url}/pages/viewpage.action?pageId={p.get('id')}",
                        }
                        for p in results
                    ])

                    # Проверяем, есть ли ещё страницы
                    next_link = data.get("_links", {}).get("next")
                    if not next_link:
                        break

                    start += limit

    return pages


async def check_pages_async(config: dict, db: AsyncDatabase, space_key: str, root_page_id: str = None,
                            progress: Progress | None = None):
    """Проверяет страницы Confluence и обновляет базу данных."""
    progress = progress or DEFAULT_PROGRESS

    progress.log(f"Получение страниц из Confluence (пространство: {space_key})...")
    if root_page_id:
        progress.log(f"Корневая страница: {root_page_id}")
    progress.log(f"Максимум одновременных запросов: {MAX_CONCURRENT_REQUESTS}")

    # Получаем страницы из Confluence
    confluence_pages = await get_pages_tree_async(config, space_key, root_page_id, progress)
    progress.log(f"Найдено страниц: {len(confluence_pages)}")
    progress.set_total(len(confluence_pages))

    # Формируем множество актуальных ID страниц (нормализованных к строке)
    current_page_ids = set()

    # Проверяем каждую страницу
    for page_data in confluence_pages:
        # Нормализуем ID к строке
        page_id = str(page_data["id"])
        current_page_ids.add(page_id)

        page = ConfluencePage(
            page_id=page_id,
            page_title=page_data["title"],
            last_edited_date=page_data["last_modified"],
            space_key=space_key,
            page_url=page_data.get("url"),
            last_sync_date=None,
            parent_id=page_data.get("parent_id"),
            position=page_data.get("position"),
        )
        await db.upsert_page(page)
        progress.advance()

    # Проверяем, не были ли удалены страницы, которые есть в БД
    all_db_pages = await db.get_all_pages(include_deleted=False)
    for db_page in all_db_pages:
        # Нормализуем сравнение ID
        if str(db_page.page_id) not in current_page_ids:
            await db.mark_page_as_deleted(db_page.page_id)
            progress.log(f"  Удалена страница: {db_page.page_title} (ID: {db_page.page_id})")

    progress.log("\nПроверка завершена")

    # Выводим результат
    all_pages = await db.get_all_pages()
    needs_update_pages = await db.get_pages_needing_update()
    error_pages = await db.get_pages_with_errors()

    db.print_pages_table(all_pages, "Все страницы")

    if needs_update_pages:
        db.print_pages_table(needs_update_pages, "Требуют обновления")

    if error_pages:
        db.print_pages_table(error_pages, "С ошибками")

    return len(confluence_pages)


async def run_check(progress: Progress | None = None) -> RunResult:
    """Тело команды `check`: обход источника, upsert в БД, пометка изменившихся."""
    progress = progress or DEFAULT_PROGRESS
    config = load_confluence_config()

    # Проверка конфигурации
    if not config.get("url"):
        progress.log("Ошибка: не указан CONFLUENCE_URL в .env")
        return RunResult(ok=False, errors=["Не указан CONFLUENCE_URL"])

    if not config.get("cookie") and not (config.get("username") and config.get("token")):
        progress.log("Ошибка: укажите CONFLUENCE_COOKIE или CONFLUENCE_USERNAME и CONFLUENCE_TOKEN в .env")
        return RunResult(ok=False, errors=["Не заданы креды источника"])

    # Инициализируем базу данных
    db = AsyncDatabase()
    await db._init_db()

    # Замер времени выполнения
    start_time = time.perf_counter()

    found: int | None = None
    error: str | None = None
    try:
        found = await check_pages_async(config, db, SPACE_KEY.upper(), ROOT_PAGE_ID or None, progress)
    except Exception as e:
        error = str(e)
        progress.log(f"Ошибка: {e}")

    elapsed_time = time.perf_counter() - start_time
    progress.log(f"\n⏱ Время выполнения: {elapsed_time:.2f} сек")

    if error:
        return RunResult(ok=False, total=found or 0, errors=[error])

    if not found:
        # Ничего не нашли (или не смогли достучаться: 401/сеть) — это не успех.
        message = "Страницы не найдены — проверьте доступ и креды источника"
        progress.log(message)
        return RunResult(ok=False, total=0, errors=[message])

    return RunResult(ok=True, total=found, success=found)


async def main():
    """CLI-обёртка: `uv run main.py check`."""
    await run_check()


if __name__ == "__main__":
    asyncio.run(main())
