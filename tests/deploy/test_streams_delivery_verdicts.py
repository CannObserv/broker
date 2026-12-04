"""Every delivery cell in STREAMS.md opens with its verdict (CannObserv/broker#158).

The *Producer durability under OOM* column of ``docs/STREAMS.md``'s inventory
says what a producer does when the broker refuses a publish. #157 moved two cells
off unverified claims onto the evidence for them, in one form: the verdict first,
in bold, then how it is known - ``**retries indefinitely** - coded, not stated``.
``content.persist``'s cell kept the older shape, an italic ``*(unverified)*``
annotation ahead of prose, for two months after archiver's shared outbox drain
was the evidence for it.

A verdict can still be weak - ``**inferred, not stated**`` is one - so this pins
the shape, not the strength: a reader scanning the column for the posture finds
it at the front of every cell, and a cell whose evidence is missing says so
there in the same form.
"""

from tests.canonical import CANONICAL_STREAMS
from tests.deploy.test_redis_acl import STREAMS_MD, inventory_rows

DELIVERY_HEADER = "Producer durability under OOM"


def delivery_cells() -> dict[str, str]:
    """``stream -> its Producer durability under OOM cell``, by the header's position.

    The header is the table's own row, not the first line naming the column: prose
    above the table may name it too, as ``docs/MEMORY-PROTECTION.md`` does.
    """
    header = next(
        line
        for line in STREAMS_MD.read_text().splitlines()
        if line.startswith("| Stream |") and DELIVERY_HEADER in line
    )
    column = [c.strip() for c in header.strip().strip("|").split("|")].index(DELIVERY_HEADER)
    return {topic: cells[column] for topic, cells in inventory_rows().items()}


def test_every_stream_has_a_delivery_cell() -> None:
    """Not vacuous: the column is found and every canonical stream has a row."""
    cells = delivery_cells()
    assert set(cells) == set(CANONICAL_STREAMS)
    assert all(cells.values())


def test_every_delivery_cell_opens_with_its_verdict_in_bold() -> None:
    unled = {
        topic: cell[:40] for topic, cell in delivery_cells().items() if not cell.startswith("**")
    }
    assert not unled, (
        f"docs/STREAMS.md delivery cells not led by a bold verdict: {unled} - state the "
        "posture first, then how it is known, as `**retries indefinitely** - coded, not "
        "stated: ...`; a posture nothing shows yet reads `**unverified** - <why>` "
        "(CannObserv/broker#158)."
    )
