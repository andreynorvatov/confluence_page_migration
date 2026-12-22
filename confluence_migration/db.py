"""
Асинхронная ORM для работы с SQLite и хранения информации о страницах Confluence.
"""

import aiosqlite
from datetime import datetime
from typing import Optional, List
from contextlib import asynccontextmanager


class ConfluencePage:
    """Модель страницы Confluence."""

    def __init__(
        self,
        page_id: str,
        page_title: str,
        last_edited_date: str,
        last_check_date: str = None,
        last_sync_date: str = None,
        last_update_error: str = None,
        space_key: str = None,
        is_deleted: bool = False,
        parent_id: str = None,
        position: int = None,
        content_size: int = None,
    ):
        self.page_id = page_id
        self.page_title = page_title
        self.last_edited_date = last_edited_date
        self.last_check_date = last_check_date or datetime.now().isoformat()
        self.last_sync_date = last_sync_date
        self.last_update_error = last_update_error
        self.space_key = space_key
        self.is_deleted = is_deleted
        self.parent_id = str(parent_id) if parent_id is not None else None
        self.position = position
        self.content_size = content_size

    def __repr__(self):
        return f"ConfluencePage(id={self.page_id}, title={self.page_title})"


class AsyncDatabase:
    """Асинхронный класс для работы с базой данных."""

    def __init__(self, db_path: str = "confluence_pages.db"):
        self.db_path = db_path

    @asynccontextmanager
    async def get_connection(self):
        """Асинхронный контекстный менеджер для подключения к БД."""
        conn = await aiosqlite.connect(self.db_path)
        conn.row_factory = aiosqlite.Row
        try:
            yield conn
            await conn.commit()
        finally:
            await conn.close()

    async def _init_db(self):
        """Инициализирует базу данных, создаёт таблицу и достраивает схему."""
        async with self.get_connection() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS pages (
                    page_id TEXT PRIMARY KEY,
                    page_title TEXT NOT NULL,
                    last_edited_date TEXT,
                    last_check_date TEXT,
                    last_sync_date TEXT,
                    last_update_error TEXT,
                    space_key TEXT,
                    is_deleted BOOLEAN DEFAULT FALSE,
                    parent_id TEXT,
                    position INTEGER,
                    content_size INTEGER
                )
            """)
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_title ON pages(page_title)")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_space ON pages(space_key)")

            # Миграция для баз, созданных ранее.
            cursor = await conn.execute("PRAGMA table_info(pages)")
            existing = {row[1] for row in await cursor.fetchall()}
            if "parent_id" not in existing:
                await conn.execute("ALTER TABLE pages ADD COLUMN parent_id TEXT")
            if "position" not in existing:
                await conn.execute("ALTER TABLE pages ADD COLUMN position INTEGER")
            if "content_size" not in existing:
                await conn.execute("ALTER TABLE pages ADD COLUMN content_size INTEGER")

            # Колонки, от которых отказались: URL выводится из конфига, флаг
            # «требует обновления» и счётчик попыток больше не используются —
            # решение о скачивании принимает run_update по датам.
            await conn.execute("DROP INDEX IF EXISTS idx_pages_needs_update")
            for column in ("page_url", "needs_update", "update_attempts"):
                if column in existing:
                    try:
                        await conn.execute(f"ALTER TABLE pages DROP COLUMN {column}")
                    except Exception:
                        pass

    async def get_page(self, page_id: str, include_deleted: bool = False) -> Optional[ConfluencePage]:
        """Получает страницу по ID (по умолчанию удалённые не возвращает)."""
        query = "SELECT * FROM pages WHERE page_id = ?"
        if not include_deleted:
            query += " AND is_deleted = FALSE"
        async with self.get_connection() as conn:
            cursor = await conn.execute(query, (page_id,))
            row = await cursor.fetchone()

            if row:
                return ConfluencePage(
                    page_id=row["page_id"],
                    page_title=row["page_title"],
                    last_edited_date=row["last_edited_date"],
                    last_check_date=row["last_check_date"],
                    last_sync_date=row["last_sync_date"],
                    last_update_error=row["last_update_error"],
                    space_key=row["space_key"],
                    is_deleted=bool(row["is_deleted"]),
                    parent_id=row["parent_id"],
                    position=row["position"],
                    content_size=row["content_size"],
                )
        return None

    async def get_all_rows_raw(self, include_deleted: bool = True) -> List[dict]:
        """Все строки таблицы pages как есть — все колонки, без преобразования."""
        query = "SELECT * FROM pages"
        if not include_deleted:
            query += " WHERE is_deleted = FALSE"
        query += " ORDER BY page_title"

        async with self.get_connection() as conn:
            cursor = await conn.execute(query)
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]

    async def search_pages(self, query: str, limit: int = 30) -> List[dict]:
        """Поиск страниц по заголовку и ID (регистронезависимо, включая кириллицу).

        SQLite `LIKE`/`lower()` работают только с ASCII, поэтому регистронезависимость
        (в т.ч. для русских заголовков) даёт Python-функция `casefold`, подключённая
        к соединению; `instr` ищет подстроку без wildcard-экранирования.
        """
        async with self.get_connection() as conn:
            await conn.create_function("casefold", 1, lambda s: (s or "").casefold())
            cursor = await conn.execute(
                """
                SELECT page_id, page_title, is_deleted, last_edited_date
                FROM pages
                WHERE instr(casefold(page_title), casefold(?)) > 0
                   OR instr(page_id, ?) > 0
                ORDER BY casefold(page_title)
                LIMIT ?
                """,
                (query, query, limit),
            )
            rows = await cursor.fetchall()
            return [dict(row) for row in rows]

    async def insert_page(self, page: ConfluencePage):
        """Добавляет новую страницу."""
        async with self.get_connection() as conn:
            await conn.execute(
                """
                INSERT INTO pages (
                    page_id, page_title, last_edited_date, last_check_date, last_sync_date,
                    last_update_error, space_key, is_deleted, parent_id, position, content_size
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    page.page_id, page.page_title, page.last_edited_date,
                    page.last_check_date, page.last_sync_date, page.last_update_error,
                    page.space_key, page.is_deleted, page.parent_id, page.position,
                    page.content_size
                )
            )

    async def update_page(self, page: ConfluencePage):
        """Обновляет существующую страницу."""
        async with self.get_connection() as conn:
            await conn.execute(
                """
                UPDATE pages 
                SET page_title = ?,
                    last_edited_date = ?,
                    last_check_date = ?,
                    last_sync_date = ?,
                    last_update_error = ?,
                    space_key = ?,
                    is_deleted = ?,
                    parent_id = ?,
                    position = ?,
                    content_size = ?
                WHERE page_id = ?
                """,
                (
                    page.page_title, page.last_edited_date, page.last_check_date,
                    page.last_sync_date, page.last_update_error,
                    page.space_key, page.is_deleted, page.parent_id, page.position,
                    page.content_size, page.page_id
                )
            )

    async def upsert_page(self, page: ConfluencePage):
        """
        Записывает страницу: вставляет новую или обновляет существующую.

        Поля, которых у входящей записи нет (`None`), берутся из уже
        сохранённой строки — вызывающий владеет только тем, что заполнил
        сам (например, заливка в цель не знает про локальную копию).
        """
        existing = await self.get_page(page.page_id, include_deleted=True)

        if existing:
            if page.last_sync_date is None:
                page.last_sync_date = existing.last_sync_date
            if page.content_size is None:
                page.content_size = existing.content_size
            if page.parent_id is None:
                page.parent_id = existing.parent_id
            if page.position is None:
                page.position = existing.position
            await self.update_page(page)
        else:
            await self.insert_page(page)

    async def mark_page_update_failed(self, page_id: str, error: str):
        """Регистрирует неудачную попытку обновления."""
        async with self.get_connection() as conn:
            await conn.execute(
                """
                UPDATE pages 
                SET last_update_error = ?,
                    last_check_date = ?
                WHERE page_id = ?
                """,
                (error, datetime.now().isoformat(), page_id)
            )

    async def mark_page_checked(self, page_id: str):
        """Отмечает страницу проверенной: обновляет last_check_date и снимает is_deleted."""
        async with self.get_connection() as conn:
            await conn.execute(
                "UPDATE pages SET last_check_date = ?, is_deleted = FALSE WHERE page_id = ?",
                (datetime.now().isoformat(), page_id)
            )

    async def mark_page_as_deleted(self, page_id: str):
        """Помечает страницу как удалённую (источник ответил 404)."""
        async with self.get_connection() as conn:
            await conn.execute(
                "UPDATE pages SET is_deleted = TRUE, last_check_date = ? WHERE page_id = ?",
                (datetime.now().isoformat(), page_id)
            )
