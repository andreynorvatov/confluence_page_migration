"""
Обход дерева страниц Confluence (источник).

Используется операцией актуализации (`download_pages.run_update`): возвращает
плоский список страниц с датами редактирования и положением среди соседей.
"""

import asyncio
import aiohttp

from .progress import Progress, DEFAULT_PROGRESS
from .config import parse_cookies, MAX_CONCURRENT_REQUESTS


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
    Получает список страниц пространства асинхронно.

    `root_page_id` задан — BFS по поддереву этой страницы (в порядке Confluence,
    с `parent_id` / `position`); пусто — все страницы пространства.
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
                        }
                        for p in results
                    ])

                    # Проверяем, есть ли ещё страницы
                    next_link = data.get("_links", {}).get("next")
                    if not next_link:
                        break

                    start += limit

    return pages
