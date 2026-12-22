# Веб-сервис миграции Confluence — план реализации

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Локальный FastAPI + Jinja2 + HTMX сервис, который показывает состояние страниц из БД и дерева `downloads/`, и запускает `check`/`download`/`upload` кнопками с прогрессом и хвостом лога.

**Architecture:** Ядро `confluence_migration/` рефакторится в чистые `async`-функции (`run_check`/`run_download`/`run_upload`) с callback-объектом `Progress` вместо `print`; CLI-обёртки остаются тонкими. Новый пакет `webapp/` поднимает FastAPI, отдаёт серверный HTML, запускает задачи как `asyncio`-таски и опрашивает их статус по HTMX polling.

**Tech Stack:** Python ≥ 3.14, `uv`, FastAPI, Uvicorn, Jinja2, HTMX (локальный файл), `aiosqlite`, `aiohttp`, `atlassian-python-api`.

**Spec:** `docs/superpowers/specs/2026-12-22-confluence-migration-webapp-design.md`

## Global Constraints

- Python ≥ 3.14; зависимости ставятся через `uv`. Все новые зависимости — в `pyproject.toml` (`uv add`).
- Сервис слушает `127.0.0.1:8000` по умолчанию; запуск `uv run uvicorn webapp.app:app`.
- Секреты (cookie/token/username) — только в `.env`; в браузер не попадают. Конфиг источника/цели — `confluence_migration/config.toml` + `.env`, схему не меняем.
- Схема БД (`pages`) не меняется.
- Клиент Confluence создаётся только через `build_confluence()` (`session.trust_env = False`).
- **Автотестов нет** (решение пользователя). Верификация каждого таска — ручной запуск/`curl` с ожидаемым результатом.
- CLI-поведение `uv run main.py check|download|upload` после рефактора сохраняется как было.
- Язык интерфейса — русский.

## Review Focus

- **Пустая БД / пустой `downloads/`:** страницы `/` и `/tree` и все глобальные кнопки не должны падать на пустых данных — пустая таблица, пустое дерево, задача отрабатывает «0 из 0».
- **Повторный клик по кнопке во время активной задачи:** второй запуск отклоняется, UI показывает «идёт», не плодятся параллельные задачи.
- **Ошибка источника (401/сеть) внутри задачи:** задача переходит в `error`, текст ошибки попадает в хвост лога, кнопки разблокируются; сервер не падает.
- **Битый/неполный `page_<ID>.json` (нет `ancestors` или невалидный JSON):** билдер дерева пропускает узел, страница `/tree` рендерится.
- **Мягко удалённые строки:** инфо-таблица показывает `is_deleted = TRUE` как есть, сводка не путается.

---

### Task 1: Прогресс-примитив и логирование ядра

**Files:**
- Create: `confluence_migration/progress.py`

**Interfaces:**
- Produces:
  - `class Progress` — база, методы `log(self, message: str) -> None`, `set_total(self, total: int) -> None`, `advance(self, n: int = 1) -> None`.
  - `class PrintProgress(Progress)` — печатает через `print(...)` (сохраняет текущий CLI-вывод). `set_total`/`advance` — no-op.
  - `DEFAULT_PROGRESS: Progress` — модульный экземпляр `PrintProgress()`.

- [ ] **Step 1: Создать `confluence_migration/progress.py`**

```python
class Progress:
    def log(self, message: str) -> None: ...
    def set_total(self, total: int) -> None: ...
    def advance(self, n: int = 1) -> None: ...

class PrintProgress(Progress):
    def log(self, message): print(message)
    def set_total(self, total): pass
    def advance(self, n=1): pass

DEFAULT_PROGRESS = PrintProgress()
```

- [ ] **Step 2: Проверка**

Run: `uv run python -c "from confluence_migration.progress import DEFAULT_PROGRESS as p; p.log('ok'); p.set_total(2); p.advance()"`
Expected: печатает `ok`, без ошибок.

- [ ] **Step 3: Commit**

```bash
git add confluence_migration/progress.py
git commit -m "feat: прогресс-примитив для ядра"
```

---

### Task 2: Рефактор `check_pages` → `run_check(progress)`

**Files:**
- Modify: `confluence_migration/check_pages.py`

**Interfaces:**
- Consumes: `Progress`, `DEFAULT_PROGRESS` из Task 1.
- Produces: `async def run_check(progress: Progress | None = None) -> None` — то же, что сейчас делает `main()` (грузит конфиг, инициализирует БД, обходит источник, upsert, печать таблиц через `progress.log`/`db.print_pages_table`).

- [ ] **Step 1: Заменить `print(...)` в `fetch_page_and_children` / `get_pages_tree_async` / `check_pages_async` на `progress.log(...)`.** Прокинуть `progress` параметром сверху вниз.
- [ ] **Step 2: Вынести тело `main()` в `async def run_check(progress=None)`;** `main()` становится обёрткой: `asyncio.run(run_check())`. Вызов `db.print_pages_table(...)` оставить (она печатает).

- [ ] **Step 3: Проверка**

Run: `uv run main.py check`
Expected: поведение и вывод — как до рефактора (список страниц, «Требует обновления», «С ошибками»).

- [ ] **Step 4: Commit**

```bash
git add confluence_migration/check_pages.py
git commit -m "refactor: check_pages отдаёт run_check(progress)"
```

---

### Task 3: Рефактор `download_pages` → `run_download(page_id, progress)`

**Files:**
- Modify: `confluence_migration/download_pages.py`

**Interfaces:**
- Consumes: `Progress`, `DEFAULT_PROGRESS`.
- Produces:
  - `@dataclass RunResult` (`ok: bool`, `total: int`, `success: int`, `errors: list[str]`) — объявить здесь, реэкспортируется в Task 4.
  - `async def run_download(page_id: str | None = None, progress: Progress | None = None) -> RunResult`.
- Семантика (из спеки):
  - `page_id is None` → как CLI: `needs_update` → если пусто, все из БД → если БД пуста, обход источника.
  - `page_id` задан → **скачать и записать в БД** (как `process_page`: снять `needs_update`, поставить `last_sync_date`). Отличие от старого CLI-режима одиночной страницы, который БД не трогал.

- [ ] **Step 1:** Заменить `print` на `progress.log`; в батч-пути `progress.set_total(len(pages))` и `progress.advance()` после каждой страницы.
- [ ] **Step 2:** Ветку `page_id_arg` перевести на общий `process_page` (запись в БД). Вернуть `RunResult`.
- [ ] **Step 3:** Тело `main()` → `async def run_download(...)`; `main(page_id=None)` — обёртка.

- [ ] **Step 4: Проверка**

Run: `uv run main.py download`  (при настроенном источнике)
Expected: скачивает помеченные, печатает «Успешно/С ошибками». Затем `uv run main.py download <PAGE_ID>` — скачивает и в БД у страницы появляется свежий `last_sync_date`, `needs_update=0`.

- [ ] **Step 5: Commit**

```bash
git add confluence_migration/download_pages.py
git commit -m "refactor: download_pages отдаёт run_download(progress)"
```

---

### Task 4: Рефактор `upload_pages` → `run_upload(page_file, progress)`

**Files:**
- Modify: `confluence_migration/upload_pages.py`

**Interfaces:**
- Consumes: `Progress`, `DEFAULT_PROGRESS`, `RunResult` (Task 3).
- Produces: `async def run_upload(page_file: str | None = None, progress: Progress | None = None) -> RunResult`.

- [ ] **Step 1:** `print` → `progress.log`; `progress.set_total(len(json_files))` + `advance()` после каждого файла.
- [ ] **Step 2:** Тело `main()` → `async def run_upload(...)`; `main(page_file=None)` — обёртка. Вернуть `RunResult`.

- [ ] **Step 3: Проверка**

Run: `uv run main.py upload`  (при настроенной цели)
Expected: заливает из `downloads/`, печатает «Всего/Успешно/С ошибками» — как раньше.

- [ ] **Step 4: Commit**

```bash
git add confluence_migration/upload_pages.py
git commit -m "refactor: upload_pages отдаёт run_upload(progress)"
```

---

### Task 5: Каркас `webapp/` и инфо-страница

**Files:**
- Create: `webapp/__init__.py`, `webapp/app.py`, `webapp/routes.py`, `webapp/templates/base.html`, `webapp/templates/info.html`, `webapp/static/style.css`, `webapp/static/htmx.min.js`
- Modify: `pyproject.toml` (добавить `fastapi`, `uvicorn[standard]`, `jinja2`)
- Modify: `confluence_migration/db.py` (добавить `get_all_rows_raw(include_deleted: bool = True) -> list[aiosqlite.Row]`)

**Interfaces:**
- Produces:
  - `app` — объект `fastapi.FastAPI` в `webapp/app.py` (для `uvicorn webapp.app:app`).
  - `webapp/routes.py`: `router = APIRouter()`; `async def get_summary(db) -> dict` (ключи `total, downloaded, needs_update, errors, last_check`); `GET /` рендерит `info.html`.
- Инфо-таблица: **сырой** `SELECT *` из `pages`, **все строки** включая `is_deleted=TRUE`, все колонки как есть, без кнопок на строках.

- [ ] **Step 1:** `uv add fastapi "uvicorn[standard]" jinja2`; скачать `htmx.min.js` в `webapp/static/`.
- [ ] **Step 2:** `webapp/app.py` — создать `FastAPI()`, `Jinja2Templates(directory=.../templates)`, смонтировать `/static`, подключить `router`.
- [ ] **Step 3:** `GET /` — читает все строки `pages` (новый метод `AsyncDatabase.get_all_rows_raw(include_deleted=True)` в `db.py`) и сводку; рендерит `info.html`.
- [ ] **Step 4:** `info.html` — таблица: все колонки; шапка-сводка.

- [ ] **Step 5: Проверка**

Run: `uv run uvicorn webapp.app:app --port 8000` → открыть `http://127.0.0.1:8000/`
Expected: страница с сырой таблицей `pages` и сводкой; при пустой БД — пустая таблица, без 500.

- [ ] **Step 6: Commit**

```bash
git add webapp pyproject.toml uv.lock
git commit -m "feat: каркас webapp и инфо-страница"
```

---

### Task 6: Менеджер задач, статус и глобальные кнопки

**Files:**
- Create: `webapp/tasks.py`, `webapp/templates/_task_status.html`
- Modify: `webapp/routes.py`, `webapp/templates/info.html`

**Interfaces:**
- Consumes: `run_check`/`run_download`/`run_upload`, `RunResult`.
- Produces:
  - `class TaskState`: `kind: str`, `status: str` (`idle|running|done|error`), `done: int`, `total: int`, `lines: deque[str]`, `error: str | None`.
  - `class TaskManager`: `def start(self, kind: str, factory: Callable[[Progress], Awaitable[Any]]) -> bool` (False если уже бежит), `def snapshot(self) -> dict`, `def is_running(self) -> bool`.
  - `class WebProgress(Progress)` — пишет в `TaskState`.
  - Роуты: `GET /tasks/status` (фрагмент статуса), `POST /tasks/check`, `POST /tasks/download`, `POST /tasks/upload`.
- Глобальная `Download` использует семантику `run_download(None, progress)` (Task 3).

- [ ] **Step 1:** `webapp/tasks.py` — `TaskState`, `TaskManager` (одна задача за раз, `asyncio.create_task`, ловит исключение → `status="error"`, `error=str(e)`). Хвост — `deque(maxlen=200)`.
- [ ] **Step 2:** `_task_status.html` — статус, `X из Y`, `<pre>` с хвостом, кнопки `disabled` при `running`.
- [ ] **Step 3:** роуты `POST /tasks/{check,download,upload}` → `manager.start(...)`; при отказе (уже бежит) вернуть текущий фрагмент. `GET /tasks/status` — рендер фрагмента.
- [ ] **Step 4:** в `info.html` кнопки: `hx-post` на старт, результат — в контейнер; контейнер фрагмента опрашивает `/tasks/status` (`hx-trigger="every 2s"`, останавливается на `done`/`error`).

- [ ] **Step 5: Проверка**

Run: открыть `/`, нажать `Check` → появится «идёт», счётчик и хвост; дождаться «готово». Нажать дважды подряд — второй клик не запускает вторую задачу. Остановить источник (неверный cookie) → статус `error`, текст в хвосте, кнопки снова активны.

- [ ] **Step 6: Commit**

```bash
git add webapp
git commit -m "feat: фоновые задачи, статус и глобальные кнопки"
```

---

### Task 7: Дерево downloads

**Files:**
- Create: `webapp/tree.py`, `webapp/templates/tree.html`
- Modify: `webapp/routes.py`

**Interfaces:**
- Produces:
  - `@dataclass TreeNode`: `page_id: str`, `title: str`, `downloaded: bool`, `children: list[TreeNode]`.
  - `def build_tree(downloads_dir: Path) -> list[TreeNode]` — из `ancestors` каждого `page_<ID>/page_<ID>.json`; узлы сливаются по `page_id`; `downloaded=True` если есть `page_<ID>/page_<ID>.json`. Битый JSON / нет `ancestors` → узел пропускается.
  - Роут `GET /tree` → `tree.html`.
- В дереве: все предки показываются, нескачанные — серым и **некликабельны**.

- [ ] **Step 1:** `build_tree` по алгоритму выше.
- [ ] **Step 2:** `tree.html` — рекурсивный рендер (Jinja-макрос), нескачанные узлы — `<span class="muted">`, скачанные — ссылка/узел (кнопки добавит Task 8).

- [ ] **Step 3: Проверка**

Run: открыть `/tree`
Expected: дерево с сохранением вложенности; нескачанные предки серые; при пустом `downloads/` — пусто, без 500. Положить битый JSON → узел пропущен, страница рендерится.

- [ ] **Step 4: Commit**

```bash
git add webapp
git commit -m "feat: дерево скачанных страниц"
```

---

### Task 8: Строчные кнопки `Скачать`/`Залить` в дереве

**Files:**
- Modify: `webapp/routes.py`, `webapp/templates/tree.html`

**Interfaces:**
- Consumes: `TaskManager`, `run_download`, `run_upload`, `TreeNode`.
- Produces: `POST /tree/{page_id}/download`, `POST /tree/{page_id}/upload` — запускают задачу на одну страницу (`run_download(page_id, progress)` / `run_upload(path, progress)`). Только для скачанных узлов.

- [ ] **Step 1:** роуты одиночных действий через `manager.start`.
- [ ] **Step 2:** в `tree.html` на скачанных узлах — кнопки с `hx-post`, общий контейнер статуса (как в Task 6).

- [ ] **Step 3: Проверка**

Run: на скачанном узле нажать `Скачать` → задача «1 из 1», после — свежий `last_sync_date` в БД (видно на `/`). Нажать `Залить` → страница уходит в цель, лог без ошибок.

- [ ] **Step 4: Commit**

```bash
git add webapp
git commit -m "feat: строчные действия в дереве"
```

---

### Task 9: README

**Files:**
- Modify: `README.md`

- [ ] **Step 1:** Добавить раздел «Веб-интерфейс»: `uv add`-зависимости уже в проекте; запуск `uv run uvicorn webapp.app:app`; описать два раздела (`/`, `/tree`) и кнопки; отметить, что CLI-подкоманды продолжают работать.

- [ ] **Step 2: Проверка**

Run: `uv run uvicorn webapp.app:app` заново; обе страницы открываются; `uv run main.py check` и `uv run main.py help` работают.

- [ ] **Step 3: Commit**

```bash
git add README.md
git commit -m "docs: веб-интерфейс в README"
```
