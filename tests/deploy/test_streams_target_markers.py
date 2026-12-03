"""No *(target)* marker in STREAMS.md outlives its stream's go-live (CannObserv/broker#157).

``docs/STREAMS.md`` defines *(target)* as "an arrangement not yet running". Four
rows kept it for weeks after their streams ran: ``content.revisions`` from
watcher#253 (closed 2026-08-10), and ``info.watch-events``, ``info.watch-check``
and ``content.capture``, each with its group in place and entries delivered. A
reader working a restore or an incident from the table was told those streams
were not running, the false excuse #85 removed from ``$GROUPED``'s comment.

So the node decides, not the prose. A row fails when all of these hold:

- one of its cells carries the marker's shape, ``*(target`` or ``*(producer
  target``;
- its ``Consumer group`` cell names groups rather than saying ``none``;
- every group it names exists on the running broker; and
- the stream holds entries.

That spares ``info.changes`` by its own cells: Archiver produces it and nothing
consumes it in a group yet (``none *yet*``), so its markers are true. A row
whose named group is not yet on the node is a target that has not run either.

Read-only, as ``acladmin`` through ``live_client``: ``XINFO STREAM`` and
``XINFO GROUPS``, both on the user's line. Skips off the node, as the other
live tests do.
"""

import re

import redis as redis_pkg

from tests.deploy.test_redis_acl import GROUP_CELL, inventory_rows

TARGET_MARKER = re.compile(r"\*\((?:[a-z]+ )?target\b")
"""A cell's *(target ...)* annotation, or *(producer target: ...)*."""

GROUP_NAME = re.compile(r"`([a-z]+\.[a-z-]+)`")
"""A backticked group name in the ``Consumer group`` cell, ``archiver.revisions``.

Read only before the cell's first ``(``: what follows is prose, and names
streams too - ``(exactly one - competing consumers, `content.persist`'s posture)``.
"""


def marked_grouped_rows() -> dict[str, frozenset[str]]:
    """``stream -> the groups its row names``, for every row still marked *(target)*.

    Rows whose ``Consumer group`` cell says ``none`` are left out: with no group
    to look for, the node cannot say the arrangement runs.
    """
    found: dict[str, frozenset[str]] = {}
    for topic, cells in inventory_rows().items():
        if not any(TARGET_MARKER.search(cell) for cell in cells[1:]):
            continue
        if cells[GROUP_CELL].strip(" *").lower().startswith("none"):
            continue
        groups = frozenset(GROUP_NAME.findall(cells[GROUP_CELL].split("(")[0]))
        assert groups, f"{topic}'s Consumer group cell names no group: {cells[GROUP_CELL]!r}"
        found[topic] = groups
    return found


def test_the_rule_reads_the_inventory() -> None:
    """Not vacuous: the table parses, and ``info.changes`` is still marked and
    still spared by its ``none`` group cell rather than by a parse that missed it."""
    rows = inventory_rows()
    assert "info.changes" in rows, "the inventory has no info.changes row - has the table moved?"
    assert any(TARGET_MARKER.search(cell) for cell in rows["info.changes"][1:])
    assert "info.changes" not in marked_grouped_rows()


def _no_such_key(e: redis_pkg.exceptions.ResponseError) -> bool:
    """The one refusal that means "nothing has run". Any other - a ``NOPERM``
    above all, a ``ResponseError`` too - re-raises: read as an empty stream it
    would turn this test green on a lost grant, and leave an ``ACL LOG`` entry."""
    return "no such key" in str(e).lower()


def _length(client: redis_pkg.Redis, stream: str) -> int:
    try:
        return int(client.xinfo_stream(stream)["length"])
    except redis_pkg.exceptions.ResponseError as e:
        if not _no_such_key(e):
            raise
        return 0


def _groups(client: redis_pkg.Redis, stream: str) -> set[str]:
    try:
        return {g["name"] for g in client.xinfo_groups(stream)}
    except redis_pkg.exceptions.ResponseError as e:
        if not _no_such_key(e):
            raise
        return set()


def test_no_running_stream_is_marked_target(live_client: redis_pkg.Redis) -> None:
    running = {
        stream: sorted(groups)
        for stream, groups in marked_grouped_rows().items()
        if groups <= _groups(live_client, stream) and _length(live_client, stream) > 0
    }
    assert not running, (
        f"docs/STREAMS.md marks running streams *(target)*: {running} - each has its "
        "named groups on the node and entries. State when it went live, with its "
        "evidence, or name the gate that keeps it a target (CannObserv/broker#157)."
    )
