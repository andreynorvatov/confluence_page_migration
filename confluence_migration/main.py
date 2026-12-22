"""
Единая точка входа для миграции страниц Confluence.

Использование:
  uv run main.py check                # проверить страницы источника, наполнить БД
  uv run main.py download             # скачать все страницы с needs_update=1
  uv run main.py download <PAGE_ID>   # скачать одну страницу по ID
  uv run main.py upload               # залить все страницы из downloads/
  uv run main.py upload <PATH_JSON>   # залить одну страницу
  uv run main.py help                 # справка
"""

import asyncio
import sys


def main():
    argv = sys.argv[1:]

    if not argv or argv[0] in ("-h", "--help", "help"):
        print(__doc__)
        return

    command, args = argv[0], argv[1:]

    if command == "check":
        from .check_pages import main as run
        asyncio.run(run())

    elif command == "download":
        from .download_pages import main as run
        page_id = args[0].strip() if args else None
        asyncio.run(run(page_id))

    elif command == "upload":
        from .upload_pages import main as run
        page_file = args[0] if args else None
        asyncio.run(run(page_file))

    else:
        print(f"Неизвестная команда: {command}\n")
        print(__doc__)
        sys.exit(1)


if __name__ == "__main__":
    main()
