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
from html.parser import HTMLParser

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

PANEL_MACROS = {"warning", "info", "note", "tip", "panel", "expand"}
VOID_TAGS = {"br", "hr", "img", "col"}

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


class _StorageRenderer(HTMLParser):
    def __init__(self, page_id: str, title_to_id: dict[str, str]):
        super().__init__(convert_charrefs=True)
        self.page_id = str(page_id)
        self.title_to_id = title_to_id
        self._buf: list[list[str]] = [[]]
        self._macro: list[dict] = []          # стек макросов
        self._param_name: str | None = None
        self._param_owner: dict | None = None
        self._in_image = False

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

        if tag in ALLOWED_TAGS:
            if tag in VOID_TAGS:
                self._emit(self._render_void(tag, a))
                return
            self._emit(f"<{tag}{self._attrs(tag, a)}>")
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

        if name in PANEL_MACROS:
            label = {"warning": "Внимание", "info": "Инфо", "note": "Заметка",
                     "tip": "Совет", "panel": "Панель", "expand": "Развернуть"}.get(name, name)
            return (f'<div class="cf-panel cf-panel-{self._cls(name)}">'
                    f'<div class="cf-panel-title">{html.escape(label)}</div>{inner}</div>')

        return (f'<div class="cf-macro"><div class="cf-macro-name">макрос: {html.escape(name)}</div>'
                f'{inner}</div>')

    def result(self) -> str:
        return "".join(self._buf[0])


def render_storage(storage: str | None, page_id: str, title_to_id: dict[str, str] | None = None) -> str:
    """Преобразует storage-тело страницы в безопасный HTML."""
    if not storage:
        return '<p class="muted">У страницы нет сохранённого тела.</p>'
    renderer = _StorageRenderer(page_id, title_to_id or {})
    renderer.feed(storage)
    renderer.close()
    return renderer.result()
