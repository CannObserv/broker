"""The doc section an operator message names, and whether the text is there.

A message that says ``docs/X.md, "Title"`` is the operator's next step. The
pointers are prose inside strings, so a doc split moves the section and nothing
notices: ``tests/test_doc_pointers.py`` and ``tests/test_bus_health.py`` hold
them with the check here (CannObserv/broker#226).
"""

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent

#: Double quotes in the probe's findings, single ones in bash and ``restore``.
_POINTER = re.compile(r"""docs/(?P<doc>[A-Z][A-Z-]*\.md), (?P<q>["'])(?P<title>.+?)(?P=q)""")
_LINK = r"\[[^\]]+\]\([^)]+\.md(?:#[^)]*)?\)"
#: What a split leaves under the old heading so inbound links resolve: "Moved
#: to ...", or a first item that opens with a link to the new home, or that is
#: a summary ending in one ("what each carries: [X.md](X.md), *Section*.").
_STUB = re.compile(rf"Moved to|{_LINK}|[^\[\]]*: {_LINK}(?:, \*[^*]+\*)?\.?$")


def pointers(message: str) -> list[tuple[str, str]]:
    """Each ``(doc, title)`` the message names."""
    return [(m["doc"], m["title"]) for m in _POINTER.finditer(message)]


def _sections(path: Path) -> list[tuple[str, list[str]]]:
    """``(heading, lines under it)``, backticks dropped from the heading. A
    fenced block's ``#`` lines are shell comments, never headings."""
    sections: list[tuple[str, list[str]]] = []
    fenced = False
    for line in path.read_text().splitlines():
        if line.startswith("```"):
            fenced = not fenced
        if not fenced and line.startswith("#"):
            sections.append((line.lstrip("#").strip().replace("`", ""), []))
        elif sections:
            sections[-1][1].append(line)
    return sections


def _first_item(lines: list[str]) -> str:
    """The first paragraph or list item, on one line."""
    item: list[str] = []
    for line in lines:
        if item and (not line.strip() or line.startswith("- ")):
            break
        if line.strip():
            item.append(line.strip())
    return " ".join(item).removeprefix("- ")


def is_stub(path: Path, title: str) -> bool:
    """Whether the section starting ``title`` only says where its text went."""
    body = next(lines for heading, lines in _sections(path) if heading.startswith(title))
    return bool(_STUB.match(_first_item(body)))


def assert_section_holds_text(doc: str, title: str, label: str) -> None:
    """``docs/<doc>`` exists, has a heading starting ``title``, and the text is
    under it. A stub resolves while the operator lands on a redirect: the
    2026-09-29 split of STREAMS.md did exactly that to the DLQ findings."""
    path = REPO_ROOT / "docs" / doc
    assert path.is_file(), f"{label} points at docs/{doc}, which does not exist"
    assert any(heading.startswith(title) for heading, _ in _sections(path)), (
        f"{label} points at docs/{doc}, {title!r} - no heading there starts that way"
    )
    assert not is_stub(path, title), (
        f"{label} points at docs/{doc}, {title!r}, which is a moved-section stub - "
        "point it at where the section went"
    )
