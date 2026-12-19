"""Keep the connector documentation catalog and redirects consistent."""

from __future__ import annotations

import importlib.util
import re
from pathlib import Path

import pytest

DOCS_ROOT = Path(__file__).resolve().parents[2] / "docs"
CONNECT_ROOT = DOCS_ROOT / "connect"
CATEGORIES = ("api", "database", "filesystem", "format", "stream")
ANCHOR_RE = re.compile(r"^\(([^()\n]+)\)=\s*$", re.MULTILINE)
CARD_LINK_RE = re.compile(r"^:link:\s*(\S+)\s*$", re.MULTILINE)


def _category_files(category: str) -> list[Path]:
    """Return connector pages in a category, excluding its index page."""
    return sorted(
        page
        for page in (CONNECT_ROOT / category).glob("*.md")
        if page.name != "index.md"
    )


def _anchors_by_page(pages: list[Path]) -> dict[str, Path]:
    """Map MyST reference labels found in pages to their page."""
    anchors: dict[str, Path] = {}
    for page in pages:
        for anchor in ANCHOR_RE.findall(page.read_text(encoding="utf-8")):
            anchors[anchor] = page
    return anchors


@pytest.mark.parametrize("category", CATEGORIES)
def test_category_grid_links_every_connector_page(category: str) -> None:
    """Every connector page has a grid card in its category index."""
    pages = _category_files(category)
    assert pages, f"No connector pages found for category {category}"

    anchors = _anchors_by_page(pages)
    index_text = (CONNECT_ROOT / category / "index.md").read_text(encoding="utf-8")
    linked_pages = {
        anchors[link] for link in CARD_LINK_RE.findall(index_text) if link in anchors
    }
    unresolved = set(CARD_LINK_RE.findall(index_text)) - set(anchors)

    assert not unresolved, (
        f"{category}/index.md links to unknown reference labels: {sorted(unresolved)}"
    )
    assert set(pages) - linked_pages == set(), (
        f"{category}/index.md is missing grid cards for: "
        f"{[page.name for page in sorted(set(pages) - linked_pages)]}"
    )
    assert linked_pages - set(pages) == set(), (
        f"{category}/index.md links to pages outside its category: "
        f"{[page.name for page in sorted(linked_pages - set(pages))]}"
    )


def test_redirects_target_existing_documentation_pages() -> None:
    """Every sphinx-reredirects entry resolves to an existing Markdown page."""
    module_path = DOCS_ROOT / "redirects" / "__init__.py"
    spec = importlib.util.spec_from_file_location("docs_redirects", module_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    missing: list[str] = []
    for source, target in module.redirects.items():
        # Targets are absolute HTML paths relative to the docs root.
        relative = target.removeprefix("/")
        if relative.endswith("/index.html"):
            page = DOCS_ROOT / relative.removesuffix("index.html") / "index.md"
        else:
            page = DOCS_ROOT / relative.removesuffix(".html")
            page = page.with_suffix(".md")
        if not page.is_file():
            missing.append(f"{source} -> {target} ({page.relative_to(DOCS_ROOT)})")

    assert not missing, "Redirect targets do not exist:\n" + "\n".join(missing)
