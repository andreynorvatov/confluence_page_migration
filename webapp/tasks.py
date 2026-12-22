"""Менеджер фоновых задач: одна задача за раз, статус + хвост лога.

Задачи запускаются как `asyncio`-таски в процессе FastAPI. Прогресс ядра
(`Progress`) перенаправляется в `TaskState`, который читает UI.
"""

import asyncio
from collections import deque
from typing import Any, Awaitable, Callable

from confluence_migration.progress import Progress

MAX_LOG_LINES = 200


class TaskState:
    """Состояние одной задачи."""

    def __init__(self, kind: str = "idle"):
        self.kind = kind
        self.status = "idle"          # idle | running | done | error
        self.done = 0
        self.total = 0
        self.lines: deque[str] = deque(maxlen=MAX_LOG_LINES)
        self.error: str | None = None


class WebProgress(Progress):
    """Прогресс, пишущий в `TaskState` (строки лога + счётчик)."""

    def __init__(self, state: TaskState):
        self.state = state

    def log(self, message: str) -> None:
        text = str(message)
        for line in (text.splitlines() or [""]):
            self.state.lines.append(line)

    def set_total(self, total: int) -> None:
        self.state.total = total

    def advance(self, n: int = 1) -> None:
        self.state.done += n


class TaskManager:
    """Держит одну активную задачу и её состояние."""

    def __init__(self):
        self.state = TaskState()
        self._task: asyncio.Task | None = None

    def is_running(self) -> bool:
        return self._task is not None and not self._task.done()

    def start(self, kind: str, factory: Callable[[Progress], Awaitable[Any]]) -> bool:
        """Запустить задачу. False — если уже что-то выполняется."""
        if self.is_running():
            return False

        self.state = TaskState(kind)
        self.state.status = "running"
        progress = WebProgress(self.state)

        async def runner():
            try:
                result = await factory(progress)
                ok = getattr(result, "ok", True)
                if ok:
                    self.state.status = "done"
                else:
                    self.state.status = "error"
                    errors = getattr(result, "errors", None) or ["задача завершилась с ошибкой"]
                    self.state.error = "; ".join(str(e) for e in errors)
            except Exception as e:  # noqa: BLE001 — любая ошибка задачи видна в UI
                self.state.status = "error"
                self.state.error = str(e)
                self.state.lines.append(f"✗ {e}")

        self._task = asyncio.create_task(runner())
        return True

    def snapshot(self) -> dict:
        """Снимок состояния для шаблона."""
        return {
            "kind": self.state.kind,
            "status": self.state.status,
            "done": self.state.done,
            "total": self.state.total,
            "lines": list(self.state.lines),
            "error": self.state.error,
            "running": self.is_running(),
        }


manager = TaskManager()
