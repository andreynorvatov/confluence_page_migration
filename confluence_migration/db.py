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
        needs_update: bool = False,
        update_attempts: int = 0,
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
        self.needs_update = needs_update
        self.update_attempts = update_attempts
        self.last_update_error = last_update_error
        self.space_key = space_key
        self.is_deleted = is_deleted
        self.parent_id = str(parent_id) if parent_id is not None else None
        self.position = position
        self.content_size = content_size

    def __repr__(self):
        return f"ConfluencePage(id={self.page_id}, title={self.page_title}, needs_update={self.needs_update})"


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
                    needs_update BOOLEAN DEFAULT FALSE,
                    update_attempts INTEGER DEFAULT 0,
                    last_update_error TEXT,
                    space_key TEXT,
                    is_deleted BOOLEAN DEFAULT FALSE,
                    parent_id TEXT,
                    position INTEGER,
                    content_size INTEGER
                )
            """)
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_title ON pages(page_title)")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_needs_update ON pages(needs_update)")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_pages_space ON pages(space_key)")

            # Миграция для баз, созданных до появления иерархии и размера.
            cursor = await conn.execute("PRAGMA table_info(pages)")
            existing = {row[1] for row in await cursor.fetchall()}
            if "parent_id" not in existing:
                await conn.execute("ALTER TABLE pages ADD COLUMN parent_id TEXT")
            if "position" not in existing:
                await conn.execute("ALTER TABLE pages ADD COLUMN position INTEGER")
            if "content_size" not in existing:
                await conn.execute("ALTER TABLE pages ADD COLUMN content_size INTEGER")
            if "page_url" in existing:
                # Колонка больше не используется — хранили только выводимый из конфига URL.
                try:
                    await conn.execute("ALTER TABLE pages DROP COLUMN page_url")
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
                    needs_update=bool(row["needs_update"]),
                    update_attempts=row["update_attempts"],
                    last_update_error=row["last_update_error"],
                    space_key=row["space_key"],
                    is_deleted=bool(row["is_deleted"]),
                    parent_id=row["parent_id"],
                    position=row["position"],
                    content_size=row["content_size"],
                )
        return None

    async def get_all_pages(self, include_deleted: bool = False) -> List[ConfluencePage]:
        """Получает все страницы из базы."""
        query = "SELECT * FROM pages"
        if not include_deleted:
            query += " WHERE is_deleted = FALSE"
        query += " ORDER BY page_title"

        async with self.get_connection() as conn:
            cursor = await conn.execute(query)
            rows = await cursor.fetchall()

            return [
                ConfluencePage(
                    page_id=row["page_id"],
                    page_title=row["page_title"],
                    last_edited_date=row["last_edited_date"],
                    last_check_date=row["last_check_date"],
                    last_sync_date=row["last_sync_date"],
                    needs_update=bool(row["needs_update"]),
                    update_attempts=row["update_attempts"],
                    last_update_error=row["last_update_error"],
                    space_key=row["space_key"],
                    is_deleted=bool(row["is_deleted"]),
                    parent_id=row["parent_id"],
                    position=row["position"],
                    content_size=row["content_size"],
                )
                for row in rows
            ]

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

    async def insert_page(self, page: ConfluencePage):
        """Добавляет новую страницу."""
        async with self.get_connection() as conn:
            await conn.execute(
                """
                INSERT INTO pages (
                    page_id, page_title, last_edited_date, last_check_date, last_sync_date,
                    needs_update, update_attempts, last_update_error,
                    space_key, is_deleted, parent_id, position, content_size
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    page.page_id, page.page_title, page.last_edited_date,
                    page.last_check_date, page.last_sync_date, page.needs_update, page.update_attempts,
                    page.last_update_error, page.space_key, page.is_deleted,
                    page.parent_id, page.position, page.content_size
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
                    needs_update = ?,
                    update_attempts = ?,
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
                    page.last_sync_date, page.needs_update, page.update_attempts, page.last_update_error,
                    page.space_key, page.is_deleted, page.parent_id, page.position,
                    page.content_size, page.page_id
                )
            )

    async def upsert_page(self, page: ConfluencePage):
        """
        Добавляет страницу или обновляет, если она существует.

        Логика:
        - Если страницы нет в БД → добавляем с needs_update=False
        - Если страница есть и last_edited_date изменилась → устанавливаем needs_update=True
          (старое last_edited_date сохраняем, не обновляем)
        - Если страница есть и last_edited_date не изменилась → needs_update=False
        """
        existing = await self.get_page(page.page_id)

        if existing:
            # Не затираем состояние, которого у входящей записи нет
            # (например, `check` не знает про скачивание).
            if page.last_sync_date is None:
                page.last_sync_date = existing.last_sync_date
            if page.content_size is None:
                page.content_size = existing.content_size
            if page.parent_id is None:
                page.parent_id = existing.parent_id
            if page.position is None:
                page.position = existing.position

            # Проверяем, изменилась ли дата редактирования
            if existing.last_edited_date != page.last_edited_date:
                page.needs_update = True
                page.update_attempts = 0
                page.last_update_error = None
                page.last_edited_date = existing.last_edited_date
                await self.update_page(page)
            else:
                page.needs_update = False
                page.update_attempts = existing.update_attempts
                page.last_update_error = existing.last_update_error
                await self.update_page(page)
        else:
            page.needs_update = False
            page.update_attempts = 0
            await self.insert_page(page)

    async def mark_page_for_update(self, page_id: str):
        """Устанавливает флаг needs_update для страницы."""
        async with self.get_connection() as conn:
            await conn.execute(
                "UPDATE pages SET needs_update = TRUE, last_check_date = ? WHERE page_id = ?",
                (datetime.now().isoformat(), page_id)
            )

    async def mark_page_as_updated(self, page_id: str):
        """Снимает флаг needs_update после успешного обновления."""
        async with self.get_connection() as conn:
            await conn.execute(
                """
                UPDATE pages 
                SET needs_update = FALSE, update_attempts = 0, last_update_error = NULL, last_check_date = ?
                WHERE page_id = ?
                """,
                (datetime.now().isoformat(), page_id)
            )

    async def mark_page_update_failed(self, page_id: str, error: str):
        """Регистрирует неудачную попытку обновления."""
        async with self.get_connection() as conn:
            await conn.execute(
                """
                UPDATE pages 
                SET update_attempts = update_attempts + 1,
                    last_update_error = ?,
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
        """Помечает страницу как удалённую (мягкое удаление)."""
        async with self.get_connection() as conn:
            await conn.execute(
                "UPDATE pages SET is_deleted = TRUE, last_check_date = ? WHERE page_id = ?",
                (datetime.now().isoformat(), page_id)
            )

    async def get_pages_needing_update(self) -> List[ConfluencePage]:
        """Получает все страницы, требующие обновления."""
        async with self.get_connection() as conn:
            cursor = await conn.execute(
                """
                SELECT * FROM pages 
                WHERE needs_update = TRUE AND is_deleted = FALSE 
                ORDER BY page_title
                """,
            )
            rows = await cursor.fetchall()

            return [
                ConfluencePage(
                    page_id=row["page_id"],
                    page_title=row["page_title"],
                    last_edited_date=row["last_edited_date"],
                    last_check_date=row["last_check_date"],
                    last_sync_date=row["last_sync_date"],
                    needs_update=bool(row["needs_update"]),
                    update_attempts=row["update_attempts"],
                    last_update_error=row["last_update_error"],
                    space_key=row["space_key"],
                    is_deleted=bool(row["is_deleted"]),
                    parent_id=row["parent_id"],
                    position=row["position"],
                    content_size=row["content_size"],
                )
                for row in rows
            ]

    async def get_pages_with_errors(self) -> List[ConfluencePage]:
        """Получает страницы с ошибками обновления."""
        async with self.get_connection() as conn:
            cursor = await conn.execute(
                """
                SELECT * FROM pages 
                WHERE last_update_error IS NOT NULL AND is_deleted = FALSE 
                ORDER BY page_title
                """,
            )
            rows = await cursor.fetchall()

            return [
                ConfluencePage(
                    page_id=row["page_id"],
                    page_title=row["page_title"],
                    last_edited_date=row["last_edited_date"],
                    last_check_date=row["last_check_date"],
                    last_sync_date=row["last_sync_date"],
                    needs_update=bool(row["needs_update"]),
                    update_attempts=row["update_attempts"],
                    last_update_error=row["last_update_error"],
                    space_key=row["space_key"],
                    is_deleted=bool(row["is_deleted"]),
                    parent_id=row["parent_id"],
                    position=row["position"],
                    content_size=row["content_size"],
                )
                for row in rows
            ]

    def print_pages_table(self, pages: List[ConfluencePage], title: str = "Страницы"):
        """Выводит страницы в виде таблицы."""
        if not pages:
            print(f"\n{title}: нет данных")
            return

        id_width = max(len("ID"), max(len(p.page_id) for p in pages))
        title_width = max(len("Наименование"), max(len(p.page_title) for p in pages))
        date_width = len("Дата редактирования")
        status_width = len("Требует обновл.")

        line_width = id_width + title_width + date_width + status_width + 8
        print("\n" + "=" * line_width)
        print(f"{'ID':<{id_width}} | {'Наименование':<{title_width}} | {'Дата редактирования':<{date_width}} | {'Требует обновл.':<{status_width}}")
        print("=" * line_width)

        for page in pages:
            date_formatted = format_date(page.last_edited_date)
            status = "✓" if page.needs_update else ""
            print(f"{page.page_id:<{id_width}} | {page.page_title:<{title_width}} | {date_formatted:<{date_width}} | {status:<{status_width}}")

        print("=" * line_width)
        print(f"Всего страниц: {len(pages)}")

        needs_update_count = sum(1 for p in pages if p.needs_update)
        if needs_update_count:
            print(f"Требуют обновления: {needs_update_count}")

        error_count = sum(1 for p in pages if p.last_update_error)
        if error_count:
            print(f"С ошибками: {error_count}")


def format_date(date_string: str) -> str:
    """Форматирует дату в читаемый вид."""
    if not date_string:
        return "N/A"

    try:
        dt = datetime.fromisoformat(date_string.replace("Z", "+00:00"))
        return dt.strftime("%Y-%m-%d %H:%M:%S")
    except (ValueError, AttributeError):
        return date_string
