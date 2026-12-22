"""Прогресс-примитив для ядра миграции.

Ядро (`check_pages` / `download_pages` / `upload_pages`) вместо прямого
`print` пишет через объект `Progress`. CLI использует `PrintProgress`
(вывод в stdout, как раньше), веб-сервис подставляет свой, который копит
строки лога и счётчик `X из Y`.
"""

import asyncio
from dataclasses import dataclass, field


@dataclass
class RunResult:
    """Результат прогона команды ядра."""

    ok: bool
    total: int = 0
    success: int = 0
    errors: list[str] = field(default_factory=list)


class Progress:
    """Интерфейс прогресса: строка лога + счётчик."""

    def log(self, message: str) -> None:
        """Одна строка лога."""
        ...

    def set_total(self, total: int) -> None:
        """Задать общее число элементов (знаменатель счётчика)."""
        ...

    def advance(self, n: int = 1) -> None:
        """Увеличить счётчик выполненных на n."""
        ...


class PrintProgress(Progress):
    """Прогресс для CLI: печатает в stdout (поведение как раньше)."""

    def log(self, message: str) -> None:
        print(message)

    def set_total(self, total: int) -> None:
        pass

    def advance(self, n: int = 1) -> None:
        pass


DEFAULT_PROGRESS: Progress = PrintProgress()


async def run_batch(coros, progress: Progress) -> list:
    """
    Выполняет пачку корутин, инкрементируя счётчик прогресса по мере
    завершения каждой (а не разом в конце — иначе `X из Y` стоит на нуле
    весь прогон).

    Порядок результатов — по завершению; для подсчёта успехов/ошибок он
    не важен.
    """
    results = []
    for future in asyncio.as_completed(coros):
        results.append(await future)
        progress.advance()
    return results
