"""Рендер тела страницы Confluence (storage-формат) в безопасный HTML.

Storage — это XHTML с Confluence-специфичными тегами (`ac:*`, `ri:*`).
Полностью воспроизвести страницу нельзя (часть — макросы), поэтому:

- разметка Confluence (`ac:layout*`, `ac:link`, `ac:image`, вложения, ссылки
  на страницы) преобразуется в обычный HTML;
- панельные макросы (`warning`/`info`/`note`/`tip`/`panel`) рисуются плашкой,
  их содержимое сохраняется;
- `status` рисуется бейджем;
- остальные макросы (`pivot-table`, `excerpt`, ...) — плашкой с именем макроса,
  их содержимое (`rich-text-body`) сохраняется;
- всё остальное экранируется; пропускаются только разрешённые теги и
  атрибуты (никаких `on*`, `style` отбрасывается).
"""

import html
import re
from html.parser import HTMLParser
from urllib.parse import quote, urlsplit, parse_qs

# Теги, которые переносим как есть (структура и форматирование текста).
ALLOWED_TAGS = {
    "p", "br", "hr", "div", "span", "strong", "em", "b", "i", "u", "s", "del",
    "sub", "sup", "code", "pre", "blockquote",
    "h1", "h2", "h3", "h4", "h5", "h6",
    "ul", "ol", "li", "dl", "dt", "dd",
    "table", "thead", "tbody", "tfoot", "tr", "td", "th", "caption", "colgroup", "col",
    "a", "img",
}

# Теги, которые переносим вместе с их детьми (контейнеры Confluence).
TRANSPARENT_TAGS = {"ac:link", "ac:rich-text-body", "ac:plain-text-body"}

PANEL_MACROS = {"warning", "info", "note", "tip", "panel"}
VOID_TAGS = {"br", "hr", "img", "col"}
HEADING_TAGS = {"h1", "h2", "h3", "h4", "h5", "h6"}

# Атрибуты, которые оставляем у разрешённых тегов.
ALLOWED_ATTRS = {
    "a": {"href", "title"},
    "img": {"src", "alt", "title"},
    "td": {"colspan", "rowspan"},
    "th": {"colspan", "rowspan", "scope"},
    "col": {"span"},
    "colgroup": {"span"},
    "div": {"class"},
    "span": {"class"},
    "table": {"class"},
}


def _scan_headings(storage: str) -> list[tuple[int, str, str]]:
    """Предварительный проход: (уровень, текст, id) для всех заголовков страницы.

    Нужен для макроса `toc`: он стоит в начале, а заголовки идут дальше — без
    предварительного сканирования оглавление не построить. Порядок совпадает с
    порядком вывода `<h*>` (оба прохода идут по документу слева направо), поэтому
    счётчик при выводе заголовков даёт те же id.
    """
    headings: list[tuple[int, str, str]] = []
    for m in re.finditer(r"<h([1-6])\b[^>]*>(.*?)</h\1>", storage, re.S | re.I):
        level = int(m.group(1))
        text = html.unescape(re.sub(r"<[^>]+>", "", m.group(2)))
        text = re.sub(r"\s+", " ", text).strip()
        headings.append((level, text, f"cf-h-{len(headings) + 1}"))
    return headings


def _rewrite_confluence_link(href: str, source_url: str | None) -> str:
    """Заменить ссылку на страницу источника локальной.

    Понимает обе формы URL на хосте источника (`SOURCE_URL`):
      - `https://wiki.lanit.ru/pages/viewpage.action?pageId=NNN[#anchor]`
      - `https://wiki.lanit.ru/spaces/<KEY>/pages/NNN/<Title>[#anchor]`
    Обе → `/page/NNN[#anchor]`. Прочие хосты и нестраничные ссылки — без изменений.
    """
    if not href or not source_url:
        return href
    try:
        parts = urlsplit(href)
    except ValueError:
        return href
    # Строго только наш Confluence.
    if parts.netloc != urlsplit(source_url).netloc:
        return href

    pid = None
    if parts.path.endswith("viewpage.action"):
        page_ids = parse_qs(parts.query).get("pageId")
        if page_ids and page_ids[0].isdigit():
            pid = page_ids[0]
    else:
        # /spaces/DITM/pages/831066226/Title  или  /pages/831066226/...
        m = re.search(r"/pages/(\d+)(?:/|$)", parts.path)
        if m:
            pid = m.group(1)

    if not pid:
        return href
    local = f"/page/{pid}"
    if parts.fragment:
        local += f"#{parts.fragment}"
    return local


class _StorageRenderer(HTMLParser):
    def __init__(self, page_id: str, title_to_id: dict[str, str],
                 headings: list[tuple[int, str, str]] | None = None,
                 attachment_names: set[str] | None = None,
                 source_url: str | None = None):
        super().__init__(convert_charrefs=True)
        self.page_id = str(page_id)
        self.title_to_id = title_to_id
        self._headings = headings or []
        self._heading_i = 0
        self._attachments = attachment_names or set()
        self._source_url = source_url
        self._buf: list[list[str]] = [[]]
        self._macro: list[dict] = []          # стек макросов
        self._param_name: str | None = None
        self._param_owner: dict | None = None
        self._in_image = False
        self._suppress_depth = 0          # внутри ac:task-id / ac:task-uuid — текст не выводим
        self._status_text: list[str] | None = None  # накопление ac:task-status

    # --- служебное -----------------------------------------------------------

    def _emit(self, text: str) -> None:
        self._buf[-1].append(text)

    def _collect(self) -> str:
        return "".join(self._buf.pop())

    @staticmethod
    def _cls(value: str) -> str:
        return "".join(ch for ch in value if ch.isalnum() or ch in "-_") or "single"

    # --- теги ----------------------------------------------------------------

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)

        if tag == "ac:parameter":
            self._param_name = (a.get("ac:name") or "").strip()
            if self._macro:
                self._macro[-1]["params"].setdefault(self._param_name, "")
                self._param_owner = self._macro[-1]
            return

        if tag == "ac:structured-macro":
            name = (a.get("ac:name") or "macro").strip()
            self._macro.append({"name": name, "params": {}})
            self._buf.append([])
            return

        # Списки задач (To Do List): ac:task-list / ac:task.
        if tag == "ac:task-list":
            self._emit('<ul class="cf-tasks">')
            return
        if tag == "ac:task":
            self._emit('<li class="cf-task">')
            return
        if tag == "ac:task-body":
            self._emit('<div class="cf-task-body">')
            return
        if tag == "ac:task-status":
            self._status_text = []
            return
        if tag in ("ac:task-id", "ac:task-uuid"):
            self._suppress_depth += 1
            return

        if tag in TRANSPARENT_TAGS:
            return

        if tag == "ac:layout":
            self._emit('<div class="cf-layout">')
            return
        if tag == "ac:layout-section":
            self._emit(f'<div class="cf-section cf-section-{self._cls(a.get("ac:type", "single"))}">')
            return
        if tag == "ac:layout-cell":
            self._emit('<div class="cf-cell">')
            return

        if tag == "ac:image":
            self._in_image = True
            return

        if tag == "ri:page":
            title = a.get("ri:content-title") or ""
            page_id = self.title_to_id.get(title)
            label = html.escape(title)
            if page_id:
                self._emit(f'<a class="cf-pagelink" href="/page/{html.escape(page_id)}">{label}</a>')
            else:
                self._emit(label)
            return

        if tag == "ri:attachment":
            filename = a.get("ri:filename") or ""
            if not filename:
                return
            src = f"/files/{html.escape(self.page_id)}/{html.escape(filename)}"
            self._emit(f'<img class="cf-img" src="{src}" alt="{html.escape(filename)}">')
            return

        if tag == "ri:url":
            url = a.get("ri:value") or ""
            if self._in_image:
                self._emit(f'<img class="cf-img" src="{html.escape(url)}" alt="">')
            else:
                self._emit(f'<a href="{html.escape(url)}">{html.escape(url)}</a>')
            return

        if tag == "time":
            return

        if tag == "a" and "href" in a:
            a["href"] = _rewrite_confluence_link(a["href"], self._source_url)

        if tag in ALLOWED_TAGS:
            if tag in VOID_TAGS:
                self._emit(self._render_void(tag, a))
                return
            extra = ""
            if tag in HEADING_TAGS:
                idx = self._heading_i
                self._heading_i += 1
                if idx < len(self._headings):
                    extra = f' id="{self._headings[idx][2]}"'
            self._emit(f"<{tag}{extra}{self._attrs(tag, a)}>")
            return

        # Прочие ac:*/ri:* и неизвестные — тег выкидываем, детей сохраняем.
        return

    def handle_startendtag(self, tag, attrs):
        self.handle_starttag(tag, attrs)
        self.handle_endtag(tag)

    def handle_endtag(self, tag):
        if tag == "ac:parameter":
            self._param_name = None
            self._param_owner = None
            return

        if tag == "ac:structured-macro":
            inner = self._collect()
            macro = self._macro.pop() if self._macro else {"name": "macro", "params": {}}
            self._emit(self._render_macro(macro, inner))
            return

        # Списки задач (To Do List).
        if tag == "ac:task-list":
            self._emit("</ul>")
            return
        if tag == "ac:task":
            self._emit("</li>")
            return
        if tag == "ac:task-body":
            self._emit("</div>")
            return
        if tag == "ac:task-status":
            status = "".join(self._status_text or []).strip().lower()
            self._status_text = None
            done = status == "complete"
            box = "☑" if done else "☐"
            cls = "cf-task-box done" if done else "cf-task-box"
            self._emit(f'<span class="{cls}" title="{html.escape(status or "incomplete")}">{box}</span>')
            return
        if tag in ("ac:task-id", "ac:task-uuid"):
            self._suppress_depth = max(0, self._suppress_depth - 1)
            return

        if tag in TRANSPARENT_TAGS:
            return

        if tag == "ac:layout":
            self._emit("</div>")
            return
        if tag in ("ac:layout-section", "ac:layout-cell"):
            self._emit("</div>")
            return

        if tag == "ac:image":
            self._in_image = False
            return

        if tag in ("ri:page", "ri:attachment", "ri:url", "time"):
            return

        if tag in ALLOWED_TAGS and tag not in VOID_TAGS:
            self._emit(f"</{tag}>")

    def handle_data(self, data):
        self._text(data)

    def unknown_decl(self, data):
        # `<![CDATA[ ... ]]>` — так Confluence хранит тела макросов `code`/`noformat`.
        # HTMLParser отдаёт CDATA сюда, а не в handle_data; без этого содержимое
        # теряется и блок кода рендерится пустым.
        if data[:6].upper() == "CDATA[":
            data = data[6:]
        self._text(data)

    def _text(self, data: str) -> None:
        if self._suppress_depth:
            return
        if self._status_text is not None:
            self._status_text.append(data)
            return
        if self._param_name is not None and self._param_owner is not None:
            self._param_owner["params"][self._param_name] = (
                self._param_owner["params"].get(self._param_name, "") + data
            )
            return
        self._emit(html.escape(data))

    # --- сборка --------------------------------------------------------------

    def _attrs(self, tag: str, a: dict) -> str:
        allowed = ALLOWED_ATTRS.get(tag, set())
        parts = []
        for key, value in a.items():
            if key in allowed and value is not None:
                parts.append(f' {key}="{html.escape(value, quote=True)}"')
        return "".join(parts)

    def _render_void(self, tag: str, a: dict) -> str:
        return f"<{tag}{self._attrs(tag, a)}>"

    def _render_macro(self, macro: dict, inner: str) -> str:
        name = macro["name"]
        params = macro["params"]

        if name == "status":
            title = (params.get("title") or "").strip()
            colour = self._cls(params.get("colour", "grey")).lower()
            return f'<span class="cf-status cf-status-{colour}">{html.escape(title)}</span>'

        if name == "expand":
            # Раскрывающийся блок: заголовок из параметра title, тело сворачивается.
            title = (params.get("title") or "Развернуть").strip() or "Развернуть"
            return (f'<details class="cf-expand"><summary>{html.escape(title)}</summary>'
                    f'<div class="cf-expand-body">{inner}</div></details>')

        if name == "toc":
            # Оглавление по заголовкам страницы (собрано предварительным проходом).
            # Пустые заголовки (напр. сам <h2>, внутри которого стоит toc) пропускаем.
            entries = [(lv, text, aid) for lv, text, aid in self._headings if text]
            if not entries:
                return ""
            items = "".join(
                f'<li class="cf-toc-l{lv}"><a href="#{aid}">{html.escape(text)}</a></li>'
                for lv, text, aid in entries
            )
            return (f'<nav class="cf-toc"><div class="cf-toc-title">Содержание</div>'
                    f'<ul>{items}</ul></nav>')

        if name in PANEL_MACROS:
            label = {"warning": "Внимание", "info": "Инфо", "note": "Заметка",
                     "tip": "Совет", "panel": "Панель"}.get(name, name)
            return (f'<div class="cf-panel cf-panel-{self._cls(name)}">'
                    f'<div class="cf-panel-title">{html.escape(label)}</div>{inner}</div>')

        if name in ("code", "noformat"):
            lang = (params.get("language") or "").strip()
            cls = f' class="language-{self._cls(lang)}"' if lang else ""
            return f'<pre class="cf-code"><code{cls}>{inner}</code></pre>'

        if name == "jira":
            # Макрос вставки задачи Jira: показываем ключ (MOSRU-12345).
            # URL Jira-сервера в storage не хранится (только его имя), поэтому
            # это текст с подсказкой об имени сервера, а не ссылка.
            key = (params.get("key") or "").strip()
            if key:
                server = (params.get("server") or "Jira").strip()
                return (f'<span class="cf-jira" title="{html.escape(server)}">'
                        f'Jira {html.escape(key)}</span>')

        if name == "drawio":
            # Диаграмма drawio: тело пустое, но рядом лежит вложение-превью
            # `<diagramName>.png`. Показываем его; иначе — подпись с именем.
            diagram = html.unescape(
                (params.get("diagramName") or params.get("diagramDisplayName") or "").strip()
            )
            png = f"{diagram}.png"
            if diagram and png in self._attachments:
                src = f"/files/{self.page_id}/{quote(png)}"
                alt = html.escape(diagram)
                return (f'<figure class="cf-drawio"><img src="{src}" alt="{alt}" '
                        f'title="{alt}" loading="lazy"></figure>')
            return (f'<div class="cf-macro">диаграмма drawio: '
                    f'{html.escape(diagram or "без названия")}</div>')

        return (f'<div class="cf-macro"><div class="cf-macro-name">макрос: {html.escape(name)}</div>'
                f'{inner}</div>')

    def result(self) -> str:
        return "".join(self._buf[0])


def render_storage(storage: str | None, page_id: str, title_to_id: dict[str, str] | None = None,
                   attachment_names: list[str] | None = None,
                   source_url: str | None = None) -> str:
    """Преобразует storage-тело страницы в безопасный HTML."""
    if not storage:
        return '<p class="muted">У страницы нет сохранённого тела.</p>'
    renderer = _StorageRenderer(
        page_id, title_to_id or {}, _scan_headings(storage), set(attachment_names or []),
        source_url,
    )
    renderer.feed(storage)
    renderer.close()
    return renderer.result()
