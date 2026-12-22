"""
Единая точка входа для миграции страниц Confluence.

Использование:
  uv run main.py update                     # актуализировать всё в области config.toml (root_page_id)
  uv run main.py update --root <PAGE_ID>    # актуализировать поддерево указанной страницы
  uv run main.py update --page <PAGE_ID>    # актуализировать одну страницу
  uv run main.py check                      # разово наполнить БД из источника (без скачивания)
  uv run main.py download                   # скачать страницы с needs_update=1
  uv run main.py download <PAGE_ID>         # скачать одну страницу по ID
  uv run main.py upload                     # залить все страницы из downloads/
  uv run main.py upload <PATH_JSON>         # залить одну страницу
  uv run main.py help                       # справка

`update` — основная операция: страница отсутствует локально → скачается;
дата источника совпала → только отметка «проверено»; даты разошлись →
скачается новая версия поверх старой.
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

    elif command == "update":
        from .download_pages import run_update

        kwargs = {}
        rest = list(args)
        while rest:
            key = rest.pop(0)
            value = rest.pop(0) if rest else ""
            if key in ("--page", "-p"):
                kwargs["page_id"] = value
            elif key in ("--root", "-r"):
                kwargs["scope_root"] = value
        asyncio.run(run_update(**kwargs))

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
