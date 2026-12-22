# Confluence Page Migration

Утилита для переноса страниц между двумя инстансами Confluence (Server/Data Center → Cloud или любой другой).
Скачивает страницы с вложениями, отслеживает изменения через локальную БД SQLite и заливает в целевое пространство.

Всё асинхронное: страницы и вложения обрабатываются параллельно, сетевые ошибки повторяются с экспоненциальной задержкой.

---

## Как это работает

Три шага, каждый — отдельный скрипт:

```
check_pages.py     → наполняет БД, помечает изменившиеся страницы (needs_update=1)
      ↓
download_pages.py  → скачивает помеченные страницы в downloads/page_<ID>/
      ↓
upload_pages.py    → заливает скачанное в целевой Confluence
```

**Логика отслеживания изменений.** В БД для каждой страницы хранится `last_edited_date` (дата последнего редактирования в источнике).
При `check_pages.py`, если дата в Confluence изменилась, страница помечается `needs_update=1` (старая дата сохраняется, чтобы повторный запуск не давал ложных срабатываний). После успешной загрузки флаг снимается.

---

## Требования

- Python ≥ 3.14
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

---

## Настройка

Настройки разделены на два файла:

- **`config.toml`** — нечувствительные настройки (URL, ключи пространств, ID, лимиты, пути). Можно коммитить.
- **`.env`** — только секреты (cookie, token, username).

```bash
cp .env.example .env
```

**`config.toml`:**

```toml
[source]
url = "https://wiki.company.com"     # URL исходного Confluence
space_key = "ДИТ Москва"             # ключ исходного пространства
root_page_id = "92209311"            # ID корневой страницы ("" — всё пространство)
max_concurrent_requests = 20         # максимум одновременных запросов

[target]
url = "https://your-domain.atlassian.net/wiki"   # URL целевого Confluence
space = "SPACE"                      # ключ целевого пространства
# parent_id = "123456789"            # ID родительской страницы (опционально)

[download]
dir = "downloads"                    # папка для скачанных страниц
```

**`.env`** (секреты):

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

> **Cookie** — строка из заголовка `Cookie` запроса к Confluence (DevTools → Network → любой запрос → заголовок `Cookie`). Формат — как есть, со всеми парами через `; `: например `confluence.list.pages.cookie=list-content-tree; JSESSIONID=XXXXXXXX`. Код разбирает её в словарь. Имеет срок действия — после истечения сессии обновите.
> **API-токен** для Cloud: https://id.atlassian.com/manage-profile/security/api-tokens

---

## Использование

### 1. Проверка страниц (наполнение БД)

Получает дерево страниц исходного пространства, пишет их в БД, помечает изменившиеся.

```bash
uv run main.py check
```

Параметры (`SPACE_KEY`, `ROOT_PAGE_ID`, `MAX_CONCURRENT_REQUESTS`) берутся из `.env`.
В конце выводится таблица всех страниц, отдельно — «Требуют обновления» и «С ошибками».

### 2. Скачивание страниц

```bash
# Одна страница по ID (БД не нужна)
uv run main.py download 184077730

# Все страницы с needs_update=1 из БД
uv run main.py download
```

Без аргумента: сначала берутся страницы с `needs_update=1`; если таких нет — все страницы из БД; если БД пуста — обходится пространство источника и скачивается всё.

Результат в `downloads/page_<ID>/`:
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

Если страница с таким заголовком уже есть в целевом пространстве — её содержимое обновляется, иначе создаётся новая. Вложения догружаются к странице.

---

## Структура

```
main.py            — единая точка входа (подкоманды check / download / upload)
check_pages.py     — обход дерева страниц (BFS + пагинация + семафор), upsert в БД, отметка удалённых
download_pages.py  — скачивание страницы + вложений, retry с backoff
upload_pages.py    — создание/обновление страницы + вложений (блокирующие вызовы в пуле потоков)
db.py              — асинхронная ORM для SQLite (aiosqlite)
config.py          — загрузка .env, разбор cookie, конфиг источника/цели
docker-compose.yml — локальный Confluence + PostgreSQL для тестов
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
| `page_url` | Ссылка на страницу |
| `is_deleted` | Помечена как удалённая (мягкое удаление) |

---

## Локальный Confluence (для тестов)

```bash
docker-compose up -d          # http://localhost:8090
docker-compose logs -f confluence
docker-compose down           # остановить
docker-compose down -v        # остановить и удалить данные
```

Первый запуск: откройте http://localhost:8090 → **Trial installation** → создайте администратора (2–5 минут).
Затем в `.env` укажите `CONFLUENCE_URL=http://localhost:8090` и cookie из браузера.
