"""FastAPI-приложение веб-сервиса миграции Confluence.

Запуск: `uv run uvicorn webapp.app:app --port 8000`
"""

from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from .routes import router

BASE_DIR = Path(__file__).parent

app = FastAPI(title="Confluence Migration")
app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
app.include_router(router)
