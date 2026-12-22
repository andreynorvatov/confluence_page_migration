# Confluence Page Migration

Утилита для переноса страниц между двумя инстансами Confluence (Server/Data Center ⇄ Cloud).
Скачивает страницы с вложениями, отслеживает изменения через локальную БД SQLite и заливает в целевое пространство.

Всё асинхронное: страницы и вложения обрабатываются параллельно, сетевые ошибки повторяются с экспоненциальной задержкой.

---

## Как это работает

Основная операция — `update`: одна команда приводит локальные копии в актуальное состояние.

```
uv run main.py update     → обходит источник в области видимости и по каждой странице:
                             нет локально или даты разошлись → скачивает;
                             дата совпала → только отметка «проверено»
        ↓
uv run main.py upload     → заливает скачанное в целевой Confluence
```

**Отслеживание изменений.** В БД хранится `last_edited_date` — дата последнего редактирования в источнике. `update` сравнивает её с текущей датой в источнике: совпала — содержимое не скачивается, обновляется только `last_check_date`; разошлась — скачивается новая версия поверх старой. Страницы, которых нет в области обхода, не трогаются: пометка `is_deleted` ставится только по явному ответу 404 от источника.

`check` и `download` остались как разовые/служебные операции (см. ниже) — наполнить БД или скачать помеченное вручную.

---

## Требования

- Python ≥ 3.14
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

---

## Настройка

Настройки разделены по чувствительности:

- **`confluence_migration/config.toml`** — нечувствительные настройки (URL, ключи пространств, ID, лимиты, пути). Можно коммитить.
- **`.env`** (в корне) — только секреты (cookie, token, username).

```bash
cp .env.example .env
```

### `confluence_migration/config.toml`

```toml
[source]
url = "https://wiki.company.com"                 # URL исходного Confluence
space_key = "ДИТ Москва"                         # ключ исходного пространства
root_page_id = "92209311"                        # ID корневой страницы ("" — всё пространство)
max_concurrent_requests = 20                     # максимум одновременных запросов

[target]
url = "https://your-domain.atlassian.net/wiki"   # URL целевого Confluence
space = "SPACE"                                  # ключ целевого пространства
# parent_id = "123456789"                        # ID родительской страницы (опционально)

[download]
dir = "downloads"                                # папка для скачанных страниц
```

### `.env` (секреты)

```dotenv
# Источник — Server/Data Center: строка Cookie из заголовка запроса
CONFLUENCE_COOKIE=confluence.list.pages.cookie=list-content-tree; JSESSIONID=XXXXXXXX
# Источник — Cloud: email + API token (вместо cookie)
# CONFLUENCE_USERNAME=your@email.com
# CONFLUENCE_TOKEN=your_api_token

# Цель — Cloud: email + API token
TARGET_CONFLUENCE_USERNAME=your@email.com
TARGET_CONFLUENCE_TOKEN=your_api_token
# Цель — Server/Data Center: cookie (вместо username/token)
# TARGET_CONFLUENCE_COOKIE=confluence.list.pages.cookie=list-content-tree; JSESSIONID=XXXXXXXX
```

### Получение учётных данных

**API-токен (Cloud):**
1. Откройте https://id.atlassian.com/manage-profile/security/api-tokens
2. **Create API token** → введите метку → скопируйте токен (показывается один раз)
3. Username — это ваш email

**Cookie (Server/Data Center):**
1. Откройте DevTools (F12) → вкладка **Network**
2. Обновите страницу Confluence, выберите любой запрос
3. Найдите заголовок `Cookie` и скопируйте **всё значение** целиком, например:
   `confluence.list.pages.cookie=list-content-tree; JSESSIONID=02830861AE89BC4E0E99D5AA79B44BA8`

> **Cookie** можно задать либо полной строкой заголовка `Cookie`, либо **только значением `JSESSIONID`** — оно будет отправлено как cookie `JSESSIONID`. Код разбирает строку в словарь. Cookie имеет срок действия — после истечения сессии обновите.

### Поиск ID страницы и ключа пространства

ID страницы — в URL:
```
https://wiki.company.com/pages/viewpage.action?pageId=184077730
                                                 ^^^^^^^^^^^ ID страницы
```
Ключ пространства (Space Key) — в URL или в Space settings → Overview:
```
https://wiki.company.com/spaces/DITM/pages/184077730
                             ^^^^ Space Key
```

---

## Использование

### 1. Актуализация локальных копий (основная операция)

```bash
# Область из config.toml (поддерево root_page_id)
uv run main.py update

# Поддерево указанной страницы (со всеми вложенными)
uv run main.py update --root 703206430

# Одна страница
uv run main.py update --page 703206430
```

По каждой странице источника принимается одно из решений:

| Состояние | Действие |
|---|---|
| Нет в БД или нет локальной копии | Скачивается, строка создаётся |
| Есть в БД, дата источника совпала | Файлы не трогаются, обновляется только `last_check_date` |
| Есть в БД, даты разошлись | Скачивается новая версия поверх старой |
| Источник ответил 404 | Пометка `is_deleted` (файлы остаются) |
| Ошибка сети/доступа | Пишется `last_update_error`, копия не портится |

Повторный запуск без изменений в источнике ничего не скачивает.

### 2. Разовые операции

```bash
uv run main.py check                    # обойти источник и наполнить БД (без скачивания)
uv run main.py download 184077730       # скачать одну страницу по ID
uv run main.py download                 # скачать всё, что помечено needs_update
```

Результат скачивания — `downloads/page_<ID>/`:
```
page_184077730/
├── page_184077730.json   # тело (storage), метаданные, список вложений
└── files/                # вложения
```

### 3. Загрузка в целевой Confluence

```bash
# Одна страница (путь к JSON)
uv run main.py upload downloads/page_184077730/page_184077730.json

# Все страницы из downloads/
uv run main.py upload
```

Целевое пространство и родительская страница — `space`/`parent_id` из `config.toml`. Если страница с таким заголовком уже есть в пространстве — её содержимое обновляется, иначе создаётся новая. Вложения догружаются к странице.

**Справка:** `uv run main.py help`.

---

## Веб-интерфейс

Локальный сервис (FastAPI + Jinja2 + HTMX) поверх того же ядра — для просмотра состояния и запуска миграции кнопками.

```bash
uv run uvicorn webapp.app:app            # http://127.0.0.1:8000
uv run uvicorn webapp.app:app --port 9000
```

Слева — общее меню: «Администрирование» и дерево страниц (корень пространства, напр. «ДИТ Москва», со вложенными страницами).

- **Администрирование** (`/`) — сырая таблица `pages` из БД (все колонки как есть) + шапка-сводка (всего / скачано / требует обновления / с ошибками / время последней проверки / объём данных). Даты показаны как `ГГГГ-ММ-ДД ЧЧ:ММ:СС`, `page_id` — ссылка на оригинал в источнике, `page_title` — ссылка на просмотр страницы; клик по заголовку колонки сортирует таблицу. «Объём данных» — сумма сохранённых в БД размеров контента страниц.
- **Просмотр страницы** (`/page/<ID>`) — содержимое страницы, отрисованное из storage-разметки «как в Confluence».

Действия — только на «Администрировании»: глобальная **Актуализировать** (область — поддерево `root_page_id` из `config.toml`), поле pageId + **Актуализировать с вложенными** (область — указанная страница), **Upload** и строчные **Обновить** / **Залить** в таблице. Логика «Актуализировать» та же, что у `main.py update`.

**Рендер содержимого.** Storage-разметка Confluence преобразуется в обычный HTML: раскладки (`ac:layout*`), ссылки на страницы, картинки-вложения работают; панельные макросы (`warning`/`info`/`note`/`tip`/`panel`) рисуются плашками, `status` — бейджем, прочие макросы (`pivot-table`, `excerpt`, …) — плашкой с именем макроса и сохранённым содержимым. Неизвестные теги и опасные атрибуты вырезаются.

**Прогресс.** Задача идёт в фоне; страница опрашивает статус (счётчик `X из Y` + хвост лога). Пока задача активна — кнопки заблокированы (одна задача за раз).

CLI-подкоманды (`update` / `check` / `download` / `upload`) продолжают работать как раньше — и CLI, и веб вызывают одно и то же ядро.

---

## Структура

```
main.py                      — лаунчер (делегирует в confluence_migration.main)
confluence_migration/        — код утилиты
├── main.py                  — точка входа (подкоманды update / check / download / upload)
├── check_pages.py           — обход дерева страниц (BFS + пагинация + семафор), upsert в БД
├── download_pages.py        — актуализация (run_update) + скачивание страницы и вложений, retry с backoff
├── upload_pages.py          — создание/обновление страницы + вложений (блокирующие вызовы в пуле потоков)
├── progress.py              — прогресс-примитив (лог + счётчик) для CLI и веба
├── db.py                    — асинхронная ORM для SQLite (aiosqlite)
├── config.py                — загрузка config.toml + .env, разбор cookie, конфиг источника/цели
└── config.toml              — нечувствительные настройки
webapp/                      — веб-сервис (FastAPI + Jinja2 + HTMX)
├── app.py                   — ASGI-приложение (uvicorn webapp.app:app)
├── routes.py                — HTML-роуты и запуск задач
├── tasks.py                 — менеджер фоновых задач (статус + хвост лога)
├── tree.py                  — дерево скачанных страниц из ancestors
├── render.py                — рендер storage-тела страницы в HTML
├── templates/               — Jinja2-шаблоны
└── static/                  — CSS + htmx
.env                         — секреты (cookie, token, username)
confluence_pages.db          — локальная БД
downloads/                   — скачанные страницы
docker-compose.yml           — локальный Confluence + PostgreSQL для тестов
```

**База данных** `confluence_pages.db`, таблица `pages`:

| Поле | Описание |
|---|---|
| `page_id` | ID страницы (PK) |
| `page_title` | Заголовок |
| `last_edited_date` | Дата последнего редактирования в источнике |
| `last_check_date` | Когда последний раз проверялась |
| `last_sync_date` | Когда последний раз синхронизировалась |
| `needs_update` | Требует обновления (изменилась в источнике) |
| `update_attempts` | Число неудачных попыток |
| `last_update_error` | Текст последней ошибки |
| `space_key` | Ключ пространства |
| `parent_id` | ID родительской страницы (для дерева) |
| `position` | Порядок среди соседей — как в Confluence |
| `content_size` | Размер скачанного контента страницы, байт |
| `is_deleted` | Помечена как удалённая (только по 404 от источника) |

---

## Локальный Confluence (для тестов)

```bash
docker-compose up -d          # http://localhost:8090
docker-compose logs -f confluence
docker-compose down           # остановить
docker-compose down -v        # остановить и удалить данные
```

Первый запуск: откройте http://localhost:8090 → **Trial installation** → создайте администратора (2–5 минут).
Затем в `confluence_migration/config.toml` укажите `url = "http://localhost:8090"`, а в `.env` — cookie из браузера.

---

## Устранение проблем

**401 Unauthorized**
- Cloud: проверьте token/email, права пользователя.
- Server/Data Center: обновите cookie (сессия истекла).

**403 Forbidden** — нет прав на пространство (Space settings → Permissions).

**`Missing dependencies for SOCKS support`** — `requests` (клиент `atlassian`) подхватывает `ALL_PROXY`/`HTTP_PROXY` из окружения. Клиент создаётся через `build_confluence()` с `session.trust_env = False`, поэтому env-прокси игнорируется. Если нужно ходить через прокси — установите `pysocks`.

**Confluence в Docker не отвечает** — `docker-compose logs confluence`; полный сброс: `docker-compose down -v && docker-compose up -d`. Первый запуск занимает 5–10 минут.
