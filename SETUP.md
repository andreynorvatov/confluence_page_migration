# Установка и настройка Confluence

## Варианты установки

### 1. Локально через Docker (рекомендуется для тестирования)

**Требования:**
- Docker и Docker Compose

**Запуск:**
```bash
docker-compose up -d
```

**Доступ:** http://localhost:8090

**Первоначальная настройка:**
1. Откройте http://localhost:8090
2. Выберите **Trial installation**
3. Создайте учётную запись администратора
4. Дождитесь завершения настройки (2-5 минут)

**Остановка:**
```bash
docker-compose down
```

**Сброс данных:**
```bash
docker-compose down -v
```

---

### 2. Atlassian Cloud (онлайн)

**Регистрация:**
1. Перейдите на https://www.atlassian.com/software/confluence
2. Нажмите **Try for free**
3. Создайте аккаунт Atlassian
4. Следуйте инструкциям по настройке

**Получение API токена:**
1. Откройте https://id.atlassian.com/manage-profile/security/api-tokens
2. Нажмите **Create API token**
3. Введите метку (например, "Migration script")
4. Скопируйте токен (показывается только один раз!)

**Получение username:**
- Это ваш email, указанный при регистрации

---

### 3. Confluence Server / Data Center (корпоративный)

**Требования:**
- Java 11 или 17
- PostgreSQL / MySQL / Oracle
- Минимум 2 GB RAM (рекомендуется 4+ GB)

**Установка:**

1. **Скачайте дистрибутив:**
   - https://www.atlassian.com/software/confluence/download-archives

2. **Распакуйте:**
   ```bash
   tar -xzf atlassian-confluence-*.tar.gz
   ```

3. **Настройте базу данных:**
   ```sql
   CREATE DATABASE confluence CHARACTER SET UTF8;
   CREATE USER 'confluence'@'localhost' IDENTIFIED BY 'password';
   GRANT ALL PRIVILEGES ON confluence.* TO 'confluence'@'localhost';
   ```

4. **Скопируйте JDBC драйвер:**
   - Скачайте драйвер PostgreSQL/MySQL
   - Поместите в `<confluence-install>/lib`

5. **Запустите:**
   ```bash
   cd <confluence-install>/bin
   ./start-confluence.sh
   ```

6. **Настройте через веб-интерфейс:**
   - Откройте http://localhost:8090
   - Выберите **Production installation**
   - Укажите параметры БД
   - Создайте администратора

---

## Настройка для работы со скриптами

Настройки разделены на два файла:

- **`config.toml`** — нечувствительные настройки: URL, ключи пространств, ID, лимиты, пути.
- **`.env`** — только секреты: cookie, token, username.

### `config.toml`

```toml
[source]
url = "https://your-domain.atlassian.net/wiki"   # URL исходного Confluence
space_key = "ДИТ Москва"                          # ключ исходного пространства
root_page_id = "92209311"                         # ID корневой страницы ("" — всё пространство)
max_concurrent_requests = 20

[target]
url = "https://target-domain.atlassian.net/wiki"  # URL целевого Confluence
space = "SPACE"                                   # ключ целевого пространства
# parent_id = "123456789"

[download]
dir = "downloads"
```

### Для Confluence Cloud (`.env`)

```bash
# Исходный Confluence
CONFLUENCE_USERNAME=your@email.com
CONFLUENCE_TOKEN=your_api_token

# Целевой Confluence
TARGET_CONFLUENCE_USERNAME=target@email.com
TARGET_CONFLUENCE_TOKEN=target_api_token
```

### Для Confluence Server / Data Center (`.env`)

**Получение cookie:**

1. Откройте DevTools в браузере (F12)
2. Перейдите на страницу Confluence
3. Откройте вкладку **Network**
4. Обновите страницу
5. Выберите любой запрос
6. Найдите заголовок `Cookie`
7. Скопируйте **всё значение** заголовка целиком, например:
   `confluence.list.pages.cookie=list-content-tree; JSESSIONID=02830861AE89BC4E0E99D5AA79B44BA8`

```bash
# Исходный Confluence
CONFLUENCE_COOKIE=confluence.list.pages.cookie=list-content-tree; JSESSIONID=02830861AE89BC4E0E99D5AA79B44BA8

# Целевой Confluence
TARGET_CONFLUENCE_COOKIE=confluence.list.pages.cookie=list-content-tree; JSESSIONID=XXXXXXXX
```

> ⚠️ **Важно:** Cookie имеет срок действия. После истечения сессии потребуется обновить значение.

---

## Проверка подключения

**Проверить страницы пространства (наполнить БД):**
```bash
uv run main.py check
```

**Скачать одну страницу:**
```bash
uv run main.py download <PAGE_ID>
```

**Скачать все изменённые страницы (или все, если изменённых нет):**
```bash
uv run main.py download
```
Без аргумента: `needs_update=1` → иначе все страницы БД → иначе обход пространства источника.

**Загрузить одну страницу:**
```bash
uv run main.py upload downloads/page_<ID>/page_<ID>.json
```

**Загрузить все страницы из downloads/:**
```bash
uv run main.py upload
```

Справка: `uv run main.py help`. Пространство и родительская страница задаются в `.env` (`TARGET_SPACE`, `PARENT_ID`).

---

## Поиск ID страницы

ID страницы можно найти в URL:

```
https://wiki.company.com/pages/viewpage.action?pageId=184077730
                                                 ^^^^^^^^^^^
                                                 ID страницы
```

Или в режиме редактирования:
```
https://wiki.company.com/pages/editpage.action?pageId=184077730
```

---

## Поиск ключа пространства

Ключ пространства (Space Key) виден в URL:

```
https://wiki.company.com/spaces/DITM/pages/184077730
                             ^^^^
                             Space Key
```

Или на странице пространства:
```
https://wiki.company.com/spaces/~username
                             ^^^^^^^^^^^^
                             Space Key (личное пространство)
```

---

## Устранение проблем

### Ошибка 401 Unauthorized

**Cloud:**
- Проверьте правильность токена
- Убедитесь, что у пользователя есть права на чтение/запись

**Server/Data Center:**
- Обновите cookie (сессия истекла)
- Проверьте, что пользователь активен

### Ошибка 403 Forbidden

- У пользователя нет прав на доступ к пространству
- Проверьте права в **Space Settings → Permissions**

### Ошибка подключения к Docker Confluence

```bash
# Проверьте логи
docker-compose logs confluence

# Перезапустите
docker-compose restart

# Полное удаление и запуск
docker-compose down -v
docker-compose up -d
```

### Долгий запуск Confluence

Первый запуск может занимать 5-10 минут. Это нормально — происходит инициализация базы данных и индексов.
