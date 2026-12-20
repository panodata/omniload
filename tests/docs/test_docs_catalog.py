"""Keep the connector documentation catalog and redirects consistent."""

from __future__ import annotations

import importlib.util
import re
from collections import Counter
from pathlib import Path

import pytest

DOCS_ROOT = Path(__file__).resolve().parents[2] / "docs"
CONNECT_ROOT = DOCS_ROOT / "connect"
CATEGORIES = ("database", "filesystem", "stream", "api", "format")
MATRIX_CATEGORIES = ("database", "filesystem", "stream", "api")
ANCHOR_RE = re.compile(r"^\(([^()\n]+)\)=\s*$", re.MULTILINE)
CARD_LINK_RE = re.compile(r"^:link:\s*(\S+)\s*$", re.MULTILINE)
REF_RE = re.compile(r"\{ref\}`([^`]+)`")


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


def _ref_targets(text: str) -> list[str]:
    """Extract reference label targets from MyST roles in text."""
    targets: list[str] = []
    for role in REF_RE.findall(text):
        explicit = re.search(r"<([^<>]+)>\s*$", role)
        targets.append(explicit.group(1).strip() if explicit else role.strip())
    return targets


def _table_refs(text: str) -> list[str]:
    """Extract reference label targets from Markdown table rows."""
    return [
        target
        for line in text.splitlines()
        if line.startswith("|")
        for target in _ref_targets(line)
    ]


def _table_refs_in_section(text: str, heading: str) -> list[str]:
    """Extract Markdown table references from the section under a heading."""
    start = text.index(heading)
    end = text.find("\n## ", start + len(heading))
    return _table_refs(text[start : end if end != -1 else len(text)])


@pytest.mark.parametrize("category", CATEGORIES)
def test_category_grid_links_every_connector_page(category: str) -> None:
    """Every connector page has exactly one grid card in its category index."""
    pages = _category_files(category)
    assert pages, f"No connector pages found for category {category}"

    anchors = _anchors_by_page(
        [page for name in CATEGORIES for page in _category_files(name)]
    )
    index_text = (CONNECT_ROOT / category / "index.md").read_text(encoding="utf-8")
    links = CARD_LINK_RE.findall(index_text)
    unresolved = sorted(set(links) - set(anchors))
    linked_pages = [anchors[link] for link in links if link in anchors]
    counts = Counter(linked_pages)
    page_set = set(pages)

    assert not unresolved, (
        f"{category}/index.md links to unknown reference labels: {unresolved}"
    )
    assert page_set - set(linked_pages) == set(), (
        f"{category}/index.md is missing grid cards for: "
        f"{[page.name for page in sorted(page_set - set(linked_pages))]}"
    )
    assert set(linked_pages) - page_set == set(), (
        f"{category}/index.md links to pages outside its category: "
        f"{[page.name for page in sorted(set(linked_pages) - page_set)]}"
    )
    duplicates = {page.name: count for page, count in counts.items() if count > 1}
    assert not duplicates, (
        f"{category}/index.md has duplicate grid cards for: {duplicates}"
    )


def test_connector_matrix_links_every_connector_once() -> None:
    """The connector matrix lists every non-format connector page exactly once."""
    anchors = _anchors_by_page(
        [page for name in CATEGORIES for page in _category_files(name)]
    )
    matrix_pages = {
        page for name in MATRIX_CATEGORIES for page in _category_files(name)
    }
    matrix_text = (CONNECT_ROOT / "index.md").read_text(encoding="utf-8")
    refs = _table_refs(matrix_text)
    unresolved = sorted(set(refs) - set(anchors))
    linked_pages = [anchors[ref] for ref in refs if ref in anchors]
    counts = Counter(linked_pages)

    assert not unresolved, (
        f"connect/index.md links to unknown reference labels: {unresolved}"
    )
    assert matrix_pages - set(linked_pages) == set(), (
        "connect/index.md is missing matrix rows for: "
        f"{[page.name for page in sorted(matrix_pages - set(linked_pages))]}"
    )
    assert set(linked_pages) - matrix_pages == set(), (
        "connect/index.md has matrix rows outside its categories: "
        f"{[page.name for page in sorted(set(linked_pages) - matrix_pages)]}"
    )
    duplicates = {page.name: count for page, count in counts.items() if count > 1}
    assert not duplicates, (
        f"connect/index.md has duplicate matrix rows for: {duplicates}"
    )


def test_filesystem_format_table_links_every_format_page() -> None:
    """The supported formats table cites every format connector page."""
    pages = set(_category_files("format"))
    anchors = _anchors_by_page(
        [page for name in CATEGORIES for page in _category_files(name)]
    )
    index_text = (CONNECT_ROOT / "filesystem" / "index.md").read_text(encoding="utf-8")
    refs = _table_refs_in_section(index_text, "## Supported formats")
    unresolved = sorted(set(refs) - set(anchors))
    linked_pages = {anchors[ref] for ref in refs if ref in anchors}

    assert not unresolved, (
        "filesystem/index.md format table links to unknown reference labels: "
        f"{unresolved}"
    )
    assert pages - linked_pages == set(), (
        "filesystem/index.md format table is missing: "
        f"{[page.name for page in sorted(pages - linked_pages)]}"
    )
    assert linked_pages - pages == set(), (
        "filesystem/index.md format table links to pages outside the format category: "
        f"{[page.name for page in sorted(linked_pages - pages)]}"
    )


def test_filesystem_support_table_links_every_filesystem_page_once() -> None:
    """The supported filesystems table cites every filesystem connector page once."""
    pages = set(_category_files("filesystem"))
    anchors = _anchors_by_page(
        [page for name in CATEGORIES for page in _category_files(name)]
    )
    index_text = (CONNECT_ROOT / "filesystem" / "index.md").read_text(encoding="utf-8")
    refs = _table_refs_in_section(index_text, "## Supported filesystems")
    unresolved = sorted(set(refs) - set(anchors))
    linked_pages = [anchors[ref] for ref in refs if ref in anchors]
    counts = Counter(linked_pages)

    assert not unresolved, (
        "filesystem/index.md filesystem table links to unknown reference labels: "
        f"{unresolved}"
    )
    assert pages - set(linked_pages) == set(), (
        "filesystem/index.md filesystem table is missing: "
        f"{[page.name for page in sorted(pages - set(linked_pages))]}"
    )
    assert set(linked_pages) - pages == set(), (
        "filesystem/index.md filesystem table links to pages outside the filesystem category: "
        f"{[page.name for page in sorted(set(linked_pages) - pages)]}"
    )
    duplicates = {page.name: count for page, count in counts.items() if count > 1}
    assert not duplicates, (
        f"filesystem/index.md filesystem table has duplicate rows for: {duplicates}"
    )


def test_redirects_target_existing_documentation_pages() -> None:
    """Every internal redirect target resolves to an existing Markdown page."""
    module_path = DOCS_ROOT / "redirects" / "__init__.py"
    spec = importlib.util.spec_from_file_location("docs_redirects", module_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    missing: list[str] = []
    for source, target in module.redirects.items():
        if target.startswith(("http://", "https://")):
            continue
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
