"""Построение дерева скачанных страниц из `ancestors` в JSON-файлах.

Вложенность физически в `downloads/` не хранится (папки плоские:
`downloads/page_<ID>/`), но каждый `page_<ID>.json` несёт `ancestors` —
цепочку предков до корня. Из неё и собираем дерево.
"""

import json
from dataclasses import dataclass, field
from pathlib import Path


@dataclass
class TreeNode:
    """Узел дерева: страница (скачанная или только предок)."""

    page_id: str
    title: str
    downloaded: bool
    children: list["TreeNode"] = field(default_factory=list)


def _read_page_json(page_dir: Path) -> dict | None:
    """Читает JSON страницы из папки. Битый/отсутствующий — None."""
    matches = sorted(page_dir.glob("page_*.json"))
    if not matches:
        return None
    try:
        return json.loads(matches[0].read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def build_tree(downloads_dir: Path, positions: dict[str, int] | None = None) -> list[TreeNode]:
    """Строит лес узлов (корни) по всем скачанным страницам.

    `positions` — карта `page_id -> position` из БД (ручной порядок Confluence);
    если порядок для узла неизвестен, он уходит в конец и сортируется по имени.
    """
    positions = positions or {}
    if not downloads_dir.exists():
        return []

    nodes: dict[str, TreeNode] = {}
    child_ids: set[str] = set()

    def ensure(page_id: str, title: str | None, downloaded: bool) -> TreeNode:
        node = nodes.get(page_id)
        if node is None:
            node = TreeNode(
                page_id=page_id,
                title=title or f"page_{page_id}",
                downloaded=downloaded,
            )
            nodes[page_id] = node
        else:
            if title and node.title.startswith("page_"):
                node.title = title
            node.downloaded = node.downloaded or downloaded
        return node

    def link(parent: TreeNode, child: TreeNode) -> None:
        if child not in parent.children:
            parent.children.append(child)
            child_ids.add(child.page_id)

    for page_dir in sorted(downloads_dir.glob("page_*")):
        if not page_dir.is_dir():
            continue
        data = _read_page_json(page_dir)
        if not isinstance(data, dict):
            continue

        page_id = data.get("id")
        if not page_id:
            continue
        page_id = str(page_id)
        node = ensure(page_id, data.get("title"), True)

        ancestors = data.get("ancestors") or []
        if not isinstance(ancestors, list):
            ancestors = []

        prev: TreeNode | None = None
        for ancestor in ancestors:
            if not isinstance(ancestor, dict):
                continue
            anc_id = ancestor.get("id")
            if not anc_id:
                continue
            anc_node = ensure(str(anc_id), ancestor.get("title"), False)
            if prev is not None:
                link(prev, anc_node)
            prev = anc_node

        if prev is not None:
            link(prev, node)

    roots = [node for pid, node in nodes.items() if pid not in child_ids]

    def sort_nodes(items: list[TreeNode]) -> None:
        # Порядок как в Confluence (position), затем — по имени; без позиции в конец.
        items.sort(key=lambda n: (
            positions.get(n.page_id) is None,
            positions.get(n.page_id, 0),
            not n.downloaded,
            n.title.lower(),
        ))
        for item in items:
            sort_nodes(item.children)

    sort_nodes(roots)
    return roots
