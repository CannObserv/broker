"""Tests for the broker-side bus-health probe.

Moved from CannObserv/archiver's ``tests/core/test_bus_health.py`` under
archiver#193 D6, minus the two collectors that stayed with archiver (the
``changes_outbox`` probe and the dashboard's group-lag reader).

The pure ``evaluate_*`` functions carry the thresholds; the ``collect_*``
functions are exercised against fakeredis so the Redis command surface
(XINFO STREAM / XINFO GROUPS / SCAN) is real, not mocked. The two-tick
pending rule and the state file that carries it between oneshot runs get
their own coverage because the timer is stateless without them.
"""

from __future__ import annotations

import ast
import http.client
import io
import itertools
import json
import logging
import re
import subprocess
import time
from collections import deque
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import get_args
from unittest.mock import AsyncMock, MagicMock

import pytest
from co_core.pure.adapters.bus.streams import (
    CONTENT_ARTIFACTS,
    CONTENT_BLOBS,
    CONTENT_CAPTURE,
    CONTENT_DERIVED,
    CONTENT_FETCH,
    CONTENT_FETCH_POLICY,
    CONTENT_MEDIA,
    CONTENT_PERSIST,
    CONTENT_PROCESS,
    CONTENT_REPLICATE,
    CONTENT_REVISIONS,
    INFO_CHANGES,
    INFO_REGISTRY,
    INFO_WATCH_CHECK,
    INFO_WATCH_EVENTS,
    INFO_WATCH_STATUS,
    StreamKind,
    dlq_name,
    group_name,
    stream_kind,
)
from fakeredis import aioredis as fakeredis_aio
from redis.exceptions import ResponseError

from src.broker import bus_health
from src.broker.bus_health import (
    BACKUP_WARN_MAX_AGE_SECONDS,
    BROKER_EVICTION_POLICY,
    CHANGES_PRODUCER_MAXLEN,
    CHANGES_WARN_LENGTH,
    CONTINUITY_ENTRIES_KEY,
    DISK_WARN_MIN_FREE_BYTES,
    LWW_PRODUCER_MAXLEN,
    LWW_REPUBLISH_PERIOD_SECONDS,
    LWW_RETAINED_FULL_SETS,
    LWW_WARN_LAST_ENTRY_AGE_SECONDS,
    REGISTRY_PRODUCER_MAXLEN,
    REGISTRY_REPUBLISH_PERIOD_SECONDS,
    REGISTRY_RETAINED_FULL_SETS,
    REGISTRY_WARN_LAST_ENTRY_AGE_SECONDS,
    STREAM_CHECKS,
    FullSetFloor,
    GroupCheck,
    RememberedSet,
    SetBaseline,
    StreamCheck,
    collect_broker_findings,
    evaluate_backup,
    evaluate_disk,
    evaluate_memory,
    evaluate_pending,
    evaluate_persistence,
    evaluate_stream,
    evaluate_undelivered,
    load_state,
    read_set_size,
    republished_set_size,
    save_state,
    with_margin,
)
from src.broker.logging import build_json_formatter
from tests.canonical import CANONICAL_STREAMS


@pytest.fixture
async def fake_redis():
    r = fakeredis_aio.FakeRedis()
    yield r
    await r.aclose()


class _DelegatingClient:
    """Forwards every call to a real client except the one a subclass overrides.

    The probe's behaviour against a server that answers *differently* - an older
    Redis with no ``entries-added``, a read that races a deletion - has no other
    seam, and a full mock would stop exercising the real command surface the
    rest of these tests are built on.
    """

    def __init__(self, delegate):
        self._delegate = delegate

    def __getattr__(self, name):
        return getattr(self._delegate, name)


# --- memory ---


def test_memory_healthy_below_fraction() -> None:
    assert evaluate_memory(used_memory=100, maxmemory=1000) == []


def test_memory_warns_at_fraction() -> None:
    findings = evaluate_memory(used_memory=750, maxmemory=1000)
    assert len(findings) == 1
    assert findings[0].check == "memory"


def test_memory_warns_when_maxmemory_unset() -> None:
    """maxmemory 0 makes noeviction inert (CannObserv/archiver#128) - that is a finding."""
    findings = evaluate_memory(used_memory=100, maxmemory=0)
    assert len(findings) == 1
    assert "maxmemory" in findings[0].message


def test_memory_healthy_under_the_required_policy() -> None:
    assert evaluate_memory(used_memory=100, maxmemory=1000, policy=BROKER_EVICTION_POLICY) == []


def test_memory_warns_on_a_volatile_eviction_policy() -> None:
    """The silent one, and the whole reason this check exists (CannObserv/broker#9).

    Replicator's dedupe keys are the only volatile keys on the instance, so a
    ``volatile-*`` policy makes that one namespace the entire eviction candidate
    set. Nothing reports the eviction, so without this the probe calls the
    broker healthy on every tick while the keys are being deleted.
    """
    findings = evaluate_memory(used_memory=100, maxmemory=1000, policy="volatile-lru")
    assert [f.check for f in findings] == ["eviction-policy"]
    assert "volatile-lru" in findings[0].message
    assert "dedupe" in findings[0].message


def test_memory_warns_on_an_allkeys_eviction_policy() -> None:
    """The other family, with a different consequence worth naming: it evicts
    stream entries, which is the loss the continuity check catches after the
    fact rather than before it."""
    findings = evaluate_memory(used_memory=100, maxmemory=1000, policy="allkeys-lru")
    assert [f.check for f in findings] == ["eviction-policy"]
    assert "stream entries" in findings[0].message


def test_memory_policy_unreported_is_not_a_finding() -> None:
    """A server that does not report it (fakeredis) is a probe limitation, the
    same rule ``evaluate_persistence`` follows for its missing fields."""
    assert evaluate_memory(used_memory=100, maxmemory=1000, policy=None) == []


def test_memory_reports_the_policy_and_the_absent_cap_together() -> None:
    """Both are ways the protection becomes inert and they are independent, so
    one must not hide the other behind an early return."""
    findings = evaluate_memory(used_memory=100, maxmemory=0, policy="volatile-ttl")
    assert {f.check for f in findings} == {"eviction-policy", "memory"}


def test_memory_finding_names_the_largest_streams_by_length() -> None:
    """Since #60 nothing else names the seven ``content.*`` streams, so the 75%
    finding says which streams are longest, and the operator starts there rather
    than at an ``XLEN`` sweep as ``acladmin`` (CannObserv/broker#61, #52)."""
    (finding,) = evaluate_memory(
        used_memory=750,
        maxmemory=1000,
        stream_lengths={
            INFO_CHANGES: 40_000,
            CONTENT_BLOBS: 900_000,
            CONTENT_REVISIONS: 120_000,
            CONTENT_FETCH: 7,
            CONTENT_REPLICATE: 0,
        },
    )
    assert finding.subject == "redis"
    assert (
        f"longest checked streams: {CONTENT_BLOBS} 900000, {CONTENT_REVISIONS} 120000, "
        f"{INFO_CHANGES} 40000" in finding.message
    )
    assert CONTENT_FETCH not in finding.message


def test_memory_stream_lengths_are_a_naming_aid_not_a_threshold() -> None:
    """No retention opinion on the ``content.*`` streams (AGENTS.md): a length
    alone never raises a finding, only rides on one the headroom already
    raised."""
    assert (
        evaluate_memory(used_memory=100, maxmemory=1000, stream_lengths={CONTENT_BLOBS: 10**9})
        == []
    )


def test_memory_finding_without_stream_lengths_names_none() -> None:
    (finding,) = evaluate_memory(
        used_memory=750, maxmemory=1000, stream_lengths={CONTENT_REPLICATE: 0}
    )
    assert "longest checked streams" not in finding.message


async def test_collect_memory_finding_names_the_streams_the_tick_read(fake_redis) -> None:
    """The lengths come out of the ``XINFO STREAM`` each stream check already
    reads: no ``XLEN``, no new grant, no extra round trip."""
    for _ in range(3):
        await fake_redis.xadd(CONTENT_BLOBS, {"k": "v"})
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    dlq = dlq_name(CONTENT_BLOBS)
    for _ in range(5):
        await fake_redis.xadd(dlq, {"k": "v"})

    class _NearTheCap(_DelegatingClient):
        async def info(self, section=None, *a, **kw):
            assert section in {"memory", "persistence"}
            if section == "memory":
                return {"used_memory": 800, "maxmemory": 1000, "maxmemory_policy": "noeviction"}
            return await self._delegate.info(section, *a, **kw)

        async def xlen(self, *a, **kw):
            raise AssertionError("the length is already in XINFO STREAM's reply")

        async def xinfo_stream(self, topic, *a, **kw):
            reads[topic] = reads.get(topic, 0) + 1
            return await self._delegate.xinfo_stream(topic, *a, **kw)

    reads: dict[str, int] = {}
    findings, _ = await collect_broker_findings(_NearTheCap(fake_redis), previous_state={})

    (memory,) = [f for f in findings if f.check == "memory"]
    assert f"longest checked streams: {CONTENT_BLOBS} 3, {CONTENT_REVISIONS} 1" in memory.message
    # Longer than both, and not named: its depth is its own finding.
    assert dlq not in memory.message
    assert any(f.check == "dlq" and f.subject == dlq for f in findings)
    # The length check's own read, not a second one for the name.
    assert reads[CONTENT_BLOBS] == reads[CONTENT_REVISIONS] == 1


async def test_collect_memory_reads_the_policy_from_the_section_it_already_fetches(
    monkeypatch,
) -> None:
    """No second call and no new grant: ``maxmemory_policy`` rides the same
    ``INFO memory`` the headroom check already pays for."""

    class Server:
        async def info(self, section):
            assert section == "memory"
            return {"used_memory": 1, "maxmemory": 1000, "maxmemory_policy": "volatile-lru"}

    findings = await bus_health._collect_memory(Server())
    assert [f.check for f in findings] == ["eviction-policy"]


# --- disk ---


def test_disk_healthy() -> None:
    total = 100 * 1024**3
    assert evaluate_disk(total=total, free=total // 2) == []


def test_disk_warns_at_used_fraction() -> None:
    total = 100 * 1024**3
    findings = evaluate_disk(total=total, free=total // 20)  # 95% used
    assert any(f.check == "disk" for f in findings)


def test_disk_warns_below_min_free() -> None:
    """Small disks: an absolute floor fires even under the fraction."""
    total = 10 * 1024**3
    free = DISK_WARN_MIN_FREE_BYTES - 1  # < 2 GiB free but only 80% used
    findings = evaluate_disk(total=total, free=free)
    assert any(f.check == "disk" for f in findings)


# --- stream length + last-entry age ---

_CHECK = StreamCheck(
    topic="t",
    warn_length=100,
    warn_last_entry_age_seconds=900.0,
)


def test_stream_healthy() -> None:
    now_ms = 10_000_000
    assert evaluate_stream(_CHECK, length=50, last_entry_ms=now_ms, now_ms=now_ms) == []


def test_stream_warns_over_length() -> None:
    now_ms = 10_000_000
    findings = evaluate_stream(_CHECK, length=101, last_entry_ms=now_ms, now_ms=now_ms)
    assert [f.check for f in findings] == ["stream-length"]


def test_stream_warns_on_stale_last_entry() -> None:
    now_ms = 10_000_000
    stale = now_ms - 901_000
    findings = evaluate_stream(_CHECK, length=50, last_entry_ms=stale, now_ms=now_ms)
    assert [f.check for f in findings] == ["stream-age"]


def test_stream_empty_skips_age() -> None:
    """A never-written or empty stream has no last entry to age-check; an empty
    registry publishes nothing by design (the corpus-size guard, #147)."""
    findings = evaluate_stream(_CHECK, length=0, last_entry_ms=None, now_ms=10_000_000)
    assert findings == []


def test_stream_without_age_threshold_skips_age() -> None:
    check = StreamCheck(topic="t", warn_length=100)
    findings = evaluate_stream(check, length=50, last_entry_ms=0, now_ms=10_000_000)
    assert findings == []


# --- two-tick pending ---


def test_pending_first_tick_is_grace() -> None:
    check = StreamCheck(topic="t", groups=(GroupCheck("g"),))
    assert evaluate_pending(check, _only_group(check), pending_now=5, pending_prev=0) == []


def test_pending_two_consecutive_ticks_warn() -> None:
    check = StreamCheck(topic="t", groups=(GroupCheck("g"),))
    findings = evaluate_pending(check, _only_group(check), pending_now=5, pending_prev=3)
    assert [f.check for f in findings] == ["pending"]


def test_pending_recovered_is_healthy() -> None:
    check = StreamCheck(topic="t", groups=(GroupCheck("g"),))
    assert evaluate_pending(check, _only_group(check), pending_now=0, pending_prev=5) == []


def test_pending_message_names_no_specific_stream() -> None:
    """CR round 1, finding 2. The check runs for both archiver-owned groups, so
    a wedged artifacts consumer must not be reported as lost revisions - wrong
    stream, wrong remedy. The subject already carries topic/group."""
    check = _check_for(CONTENT_ARTIFACTS)
    (finding,) = evaluate_pending(check, _only_group(check), pending_now=5, pending_prev=3)
    assert finding.subject == f"{CONTENT_ARTIFACTS}/archiver.artifacts"
    assert "revision" not in finding.message.lower()


# --- undelivered age: the consumer that stopped reading ---
#
# CannObserv/broker#20. After the 2026-09-16 reboot replicator never
# reconnected, `replicator.fetch` held one undelivered command for hours, and
# the probe reported 0 findings on every tick. Each existing signal is blind to
# a consumer that has stopped *reading*: pending counts what was delivered, so
# a consumer that never calls XREADGROUP keeps it at the healthy 0; last-entry
# age catches a stopped producer and exists only for the groupless streams; and
# `lag` is wrong in both directions on this Redis.

_GROUPED = StreamCheck(topic="t", groups=(GroupCheck("g", warn_undelivered_age_seconds=300.0),))


def test_a_group_at_the_streams_last_id_is_caught_up() -> None:
    """Positions equal is the whole healthy case, and it is checked before
    anything is read: no XRANGE, no age, nothing to be wrong about."""
    assert (
        evaluate_undelivered(
            _GROUPED,
            _only_group(_GROUPED),
            last_generated_id="1000-0",
            last_delivered_id="1000-0",
            oldest_undelivered_id=None,
            now_ms=10_000_000,
            pending=0,
        )
        == []
    )


def test_a_group_behind_by_a_fresh_entry_is_healthy() -> None:
    """Being behind is not the finding - every delivery is momentarily behind.
    The finding is being behind *for longer than a delivery takes*."""
    now_ms = 10_000_000
    assert (
        evaluate_undelivered(
            _GROUPED,
            _only_group(_GROUPED),
            last_generated_id="9999999-0",
            last_delivered_id="9000000-0",
            oldest_undelivered_id=f"{now_ms - 1000}-0",
            now_ms=now_ms,
            pending=0,
        )
        == []
    )


def test_a_group_behind_by_a_stale_entry_warns() -> None:
    now_ms = 10_000_000
    (finding,) = evaluate_undelivered(
        _GROUPED,
        _only_group(_GROUPED),
        last_generated_id="9999999-0",
        last_delivered_id="9000000-0",
        oldest_undelivered_id=f"{now_ms - 301_000}-0",
        now_ms=now_ms,
        pending=0,
    )
    assert finding.check == "group-undelivered"
    assert finding.subject == "t/g"


def test_undelivered_entries_that_no_longer_exist_are_their_own_condition() -> None:
    """A stream trimmed past its group's position is not an age.

    The group is behind and the entries it is behind by are gone, so there is
    nothing to date and nothing that will ever be delivered. Reporting that as
    "0 seconds old" would read as healthy, and reporting it as an age at all
    would send the reader looking for a stopped consumer rather than for what
    deleted undelivered entries.
    """
    (finding,) = evaluate_undelivered(
        _GROUPED,
        _only_group(_GROUPED),
        last_generated_id="9999999-0",
        last_delivered_id="1000-0",
        oldest_undelivered_id=None,
        now_ms=10_000_000,
        pending=0,
    )
    assert finding.check == "group-undelivered-lost"


def test_a_group_row_without_a_threshold_says_nothing() -> None:
    check = StreamCheck(topic="t", groups=(GroupCheck("g"),))
    assert (
        evaluate_undelivered(
            check,
            _only_group(check),
            last_generated_id="9999999-0",
            last_delivered_id="1000-0",
            oldest_undelivered_id=None,
            now_ms=10_000_000,
            pending=0,
        )
        == []
    )


def test_a_group_ahead_of_the_last_id_the_probe_read_is_caught_up() -> None:
    """The two ids come from two replies, so an XADD can land between them.

    ``XINFO STREAM`` is read first, then ``XINFO GROUPS``: a group that took
    delivery of an entry added in that window reports a position *newer* than
    the ``last-generated-id`` the probe holds. Compared for inequality that
    reads as behind, and the XRANGE after it finds nothing - which would be
    reported as entries deleted before delivery, on the healthiest possible
    broker.
    """
    assert (
        evaluate_undelivered(
            _GROUPED,
            _only_group(_GROUPED),
            last_generated_id="1000-0",
            last_delivered_id="1001-0",
            oldest_undelivered_id=None,
            now_ms=10_000_000,
            pending=0,
        )
        == []
    )


def test_positions_are_compared_as_numbers_not_strings() -> None:
    """``"9-0" > "10-0"`` lexicographically while ``9 < 10``.

    The same hazard CannObserv/broker#1 recorded against the watcher#285 group
    rename, and it bites here in the direction that goes quiet: a group at
    ``9-0`` on a stream whose last id is ``10-0`` is behind, and a string
    comparison calls it caught up.
    """
    now_ms = 10_000_000
    (finding,) = evaluate_undelivered(
        _GROUPED,
        _only_group(_GROUPED),
        last_generated_id="10-0",
        last_delivered_id="9-0",
        oldest_undelivered_id=f"{now_ms - 301_000}-0",
        now_ms=now_ms,
        pending=0,
    )
    assert finding.check == "group-undelivered"


def test_behind_and_holding_nothing_is_a_stopped_reader() -> None:
    """The 2026-09-16 shape: behind, and nothing delivered is outstanding.

    A consumer that acks after handling holds the entry it is handling, so for
    one a pending count of 0 means nothing is in flight, and what is left to
    explain the age is a consumer not reading. Replicator's does
    (CannObserv/replicator#96); archiver's and watcher's are not measured here,
    and one that acked first would be busy at 0.
    """
    now_ms = 10_000_000
    (finding,) = evaluate_undelivered(
        _GROUPED,
        _only_group(_GROUPED),
        last_generated_id="9999999-0",
        last_delivered_id="9000000-0",
        oldest_undelivered_id=f"{now_ms - 301_000}-0",
        now_ms=now_ms,
        pending=0,
    )
    assert "stopped READING" in finding.message


def test_behind_a_held_delivery_is_not_called_a_stopped_reader() -> None:
    """The states no handler duration sizes (CannObserv/broker#30).

    Replicator named two in CannObserv/replicator#96: one stalled-provider
    attempt, and recovery re-claiming its own failing entry every cycle so that
    ``XREADGROUP`` is never issued - a live consumer, logging, whose group has
    not moved. Replicator fixed its own case of the second in
    CannObserv/replicator#98; any consumer can still take the shape. Both hold a
    delivered entry. "XPENDING
    reads the healthy 0" is false there, and "check it is connected" sends the
    reader to the one thing that will look fine.
    """
    now_ms = 10_000_000
    (finding,) = evaluate_undelivered(
        _GROUPED,
        _only_group(_GROUPED),
        last_generated_id="9999999-0",
        last_delivered_id="9000000-0",
        oldest_undelivered_id=f"{now_ms - 301_000}-0",
        now_ms=now_ms,
        pending=1,
    )
    assert finding.check == "group-undelivered"
    assert "healthy 0" not in finding.message
    assert "stopped READING" not in finding.message
    assert "Pending is 1 - delivered and not acked" in finding.message
    # replicator had this shape until CannObserv/replicator#98 fixed it on
    # 2026-09-22; the state stays possible for any consumer, the attribution not
    assert "the shape replicator had until CannObserv/replicator#98" in finding.message
    assert "XPENDING t g - + 10" in finding.message


# --- inventory ---


def test_an_undelivered_threshold_without_a_group_is_refused() -> None:
    """CR 1. The invariant the test below states, in its other direction.

    A threshold with no group is a row nothing can evaluate, and the evaluator
    would render ``subject`` as ``topic/None`` - a string an alert rule would
    carry. Since CannObserv/broker#78 a threshold lives on a ``GroupCheck``, so
    the row cannot be spelled at all: the refusal is the constructor's.
    """
    with pytest.raises(TypeError, match="warn_undelivered_age_seconds"):
        StreamCheck(topic="t", warn_undelivered_age_seconds=300.0)  # type: ignore[call-arg]


def test_a_group_named_twice_on_one_stream_is_refused() -> None:
    """Its pending count keys the state file as ``<topic>/<group>``, so two
    rules for one group write one key and one of them is lost
    (CannObserv/broker#78)."""
    with pytest.raises(ValueError, match="twice"):
        StreamCheck(topic="t", groups=(GroupCheck("g"), GroupCheck("g")))


@pytest.mark.parametrize(
    "field", ["warn_undelivered_age_seconds", "warn_pending_entry_age_seconds"]
)
def test_a_group_threshold_must_be_positive(field) -> None:
    """A zero threshold fires on every entry; it is a typo, refused at import."""
    with pytest.raises(ValueError, match="positive"):
        GroupCheck("g", **{field: 0.0})


def test_keeps_no_dlq_needs_the_entry_age_rule_it_words() -> None:
    """The flag only chooses an entry-age finding's reason; alone it is a typo."""
    with pytest.raises(ValueError, match="keeps_no_dlq"):
        GroupCheck("g", keeps_no_dlq=True)


def test_keeps_no_dlq_is_provisioners_alone() -> None:
    """Replicator dead-letters media (`content.media.dlq`, CannObserv/broker#185);
    provisioner alone declined a queue (CannObserv/broker#78)."""
    flagged = [g.name for c in STREAM_CHECKS for g in c.groups if g.keeps_no_dlq]
    assert flagged == ["provisioner.revisions"]


def test_every_probed_group_carries_an_undelivered_threshold() -> None:
    """A group row without one is a group nobody watches for a stopped reader.

    Asserted over the declared tuple rather than per row, so an eighth group
    arrives with the threshold or fails here - which is the half of broker#20
    that outlives the seven groups declared today.

    No exception: `replicator.media` was the one, owed by
    CannObserv/replicator#362 until its deadline reached Replicator's `main`
    (CannObserv/broker#185), and the exemption went with it.
    """
    missing = {
        g.name for c in STREAM_CHECKS for g in c.groups if g.warn_undelivered_age_seconds is None
    }
    assert missing == set(), f"groups with no undelivered threshold: {sorted(missing)}"
    assert not hasattr(bus_health, "UNDELIVERED_THRESHOLD_OWED")


def test_content_blobs_carries_no_retention_opinion() -> None:
    """The surviving half of the content.blobs boundary (CannObserv/broker#1
    Phase 5).

    The unqualified "never content.blobs" rule was Archiver's *role* boundary
    and came here verbatim; a neutral node has no role to be out of bounds of,
    so the group is now probed. What still holds is the part that was never
    about roles: this repo owns no cap for this stream, so it states no
    retention opinion on it - no length row, no age row. A regression here
    would be someone adding one from the LWW or fact cap, neither of which
    governs this stream.
    """
    check = _check_for("content.blobs")
    assert check.warn_length is None
    assert check.warn_last_entry_age_seconds is None
    assert [g.name for g in check.groups] == ["watcher.blobs"]


def test_inventory_covers_every_consumer_group_on_the_node() -> None:
    """Widened from Archiver's two to all five (CannObserv/broker#1 Phase 5),
    then to seven with the processing pair (CannObserv/broker#62), then to
    eight with `replicator.persist` (CannObserv/broker#64), nine with
    `provisioner.revisions` (CannObserv/broker#78), eleven with the
    headless-Watcher pair, `archiver.watch-events` and `watcher.watch-check`
    (CannObserv/broker#93), twelve with `replicator.capture`
    (CannObserv/broker#114), thirteen with `replicator.media`
    (CannObserv/broker#185), and fourteen with `archiver.derived` (the same
    issue's PR B, CannObserv/archiver#662 slice C).

    The exclusion was inherited from a probe that ran on Archiver's own host,
    where a downstream service's group lag was plausibly its own alerting
    problem. On a neutral node it is not: nobody else watches these, and this
    is the one place that can. Cost is one more group read per tick per group.

    The two #62 groups are declared ahead of their consumers - cannobserv
    v0.19.4 marks both *pending broker#62* under the #384 rule that a documented
    group exists on the broker - and the probe asks for them the way it asks
    for the rest: a stream nothing has written is dormant and says nothing,
    and a stream its producer has written without the group is `group-missing`
    every tick, which for `content.process` is the "Processor is down" the
    design surfaces on the watcher side.

    Pinned as an exact set rather than a subset, so a group silently dropped
    from the inventory fails here instead of going quiet in production.
    """
    groups = [g.name for c in STREAM_CHECKS for g in c.groups]
    assert len(groups) == len(set(groups)), f"a group is probed twice: {groups}"
    assert set(groups) == {
        "archiver.revisions",
        "provisioner.revisions",
        "archiver.artifacts",
        "watcher.blobs",
        "watcher.derived",
        "replicator.fetch",
        "replicator.replicate",
        "replicator.persist",
        "processor.process",
        "archiver.watch-events",
        "watcher.watch-check",
        "replicator.capture",
        "replicator.media",
        "archiver.derived",
    }


def test_the_processing_pair_carries_its_groups_and_no_retention_opinion() -> None:
    """The two streams CannObserv/broker#62 adds, each with the posture of the
    stream it is shaped like.

    `content.process` is a command stream like `content.replicate`: one worker
    pool, `processor.process` (CannObserv/broker#75), and **never trimmed** - a
    cap deletes commands the group has not been delivered and orphans the PEL
    entries naming them, so no
    `+xtrim` selector in deploy/redis-acl.conf names it and any decrease in its
    length is a fault. Not like `content.fetch`, whose producer still holds an
    unissued `+xtrim` from the observed-inventory era.

    `content.derived` is a fact stream like `content.blobs`: one group per
    consuming service, `watcher.derived` first, and no length or age opinion -
    a cap there is its producer's call and rides the publish, so the row does
    not claim nothing shortens it.
    """
    process = _check_for(CONTENT_PROCESS)
    assert _only_group(process) == GroupCheck(
        "processor.process",
        warn_undelivered_age_seconds=bus_health.PROCESS_WARN_UNDELIVERED_AGE_SECONDS,
        warn_pending_entry_age_seconds=bus_health.PROCESS_WARN_PENDING_ENTRY_AGE_SECONDS,
    )
    assert process.never_trimmed is True
    assert process.warn_length is None
    assert process.warn_last_entry_age_seconds is None

    derived = _check_for(CONTENT_DERIVED)
    assert derived.groups == (
        GroupCheck(
            "watcher.derived",
            warn_undelivered_age_seconds=bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS,
        ),
        GroupCheck(
            "archiver.derived",
            warn_undelivered_age_seconds=bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS,
            dormant_until_seen=True,
        ),
    )
    assert bus_health.ARCHIVER_DERIVED_GROUP == group_name(CONTENT_DERIVED, "archiver")
    assert derived.never_trimmed is False
    assert derived.warn_length is None
    assert derived.warn_last_entry_age_seconds is None


def test_archiver_derived_keeps_the_shared_rules() -> None:
    """Archiver's handler is a row write, and it acks every fact - unknown
    command ids dropped, unapplicable ones recorded `failed`, undecodable frames
    logged and acked (CannObserv/broker#185, Archiver's answer (a)) - so the
    shared five minutes and the two-tick rule fit, and it writes no queue:
    `content.derived.dlq` stays Watcher's. Dormant until slice C's deploy
    creates it."""
    derived = _check_for(CONTENT_DERIVED)
    archiver = next(g for g in derived.groups if g.name == "archiver.derived")
    assert archiver.warn_pending_entry_age_seconds is None
    assert bus_health.DLQ_DRAINERS[dlq_name(CONTENT_DERIVED)] == "watcher"


def test_the_process_thresholds_at_today_s_values() -> None:
    """The arithmetic, at the mirrored values (CannObserv/broker#185 PR B).

    One run at its ceiling, `H`, is the longest transform timeout (align,
    240 s) plus Processor's post-transform allowance for the store write and
    publish (60 s): 300 s. An extraction, `E`, is 120 + 60 = 180 s.

    Undelivered: Processor's own bound shape (`settings.py`, "Archiver's N
    outstanding commands x max_attempts x the longest, plus one extraction")
    with every run at its ceiling: 2 x 3 x 300 + 180 = 1,980 s.

    Pending-entry age, from publish: that wait, then up to two reruns - each the
    claim idle (from delivery, covering the run before it), one walk interval,
    the same wait for the walk to reach it - then the last run:
    1,980 + 2 x (600 + 60 + 1,980) + 300 = 7,560 s.
    """
    assert bus_health.PROCESSOR_EXTRACTION_TIMEOUT_SECONDS == 120.0
    assert bus_health.PROCESSOR_AUDIO_FEATURES_TIMEOUT_SECONDS == 120.0
    assert bus_health.PROCESSOR_ALIGN_TIMEOUT_SECONDS == 240.0
    assert bus_health.PROCESSOR_POST_TRANSFORM_ALLOWANCE_SECONDS == 60.0
    assert bus_health.PROCESSOR_MAX_ATTEMPTS == 3
    assert bus_health.PROCESSOR_RECLAIM_MIN_IDLE_SECONDS == 600.0
    assert bus_health.PROCESSOR_RECLAIM_INTERVAL_SECONDS == 60.0
    assert bus_health.ARCHIVER_PROCESS_IN_FLIGHT == 2
    assert bus_health.PROCESS_HANDLER_CEILING_SECONDS == 300.0
    assert bus_health.PROCESS_WARN_UNDELIVERED_AGE_SECONDS == 1_980.0
    assert bus_health.PROCESS_WARN_PENDING_ENTRY_AGE_SECONDS == 7_560.0
    for name in (
        "PROCESSOR_EXTRACTION_TIMEOUT_SECONDS",
        "PROCESSOR_AUDIO_FEATURES_TIMEOUT_SECONDS",
        "PROCESSOR_ALIGN_TIMEOUT_SECONDS",
        "PROCESSOR_MAX_ATTEMPTS",
        "PROCESSOR_RECLAIM_MIN_IDLE_SECONDS",
        "PROCESSOR_RECLAIM_INTERVAL_SECONDS",
        "ARCHIVER_PROCESS_IN_FLIGHT",
    ):
        assert "**Movers, which no commit records:**" in _constant_docstring(name), name
    assert "settings.py" in _constant_docstring("PROCESSOR_POST_TRANSFORM_ALLOWANCE_SECONDS")


def test_the_process_thresholds_move_with_their_mirrors() -> None:
    """Derived, never spelled: each mover moves both, and the row passes both by name."""
    assert (
        _evaluated(
            "PROCESS_HANDLER_CEILING_SECONDS",
            {
                "PROCESSOR_EXTRACTION_TIMEOUT_SECONDS": 10.0,
                "PROCESSOR_AUDIO_FEATURES_TIMEOUT_SECONDS": 50.0,
                "PROCESSOR_ALIGN_TIMEOUT_SECONDS": 20.0,
                "PROCESSOR_POST_TRANSFORM_ALLOWANCE_SECONDS": 1.0,
                "max": max,
            },
        )
        == 51.0
    )
    assert (
        _evaluated(
            "PROCESS_WARN_UNDELIVERED_AGE_SECONDS",
            {
                "ARCHIVER_PROCESS_IN_FLIGHT": 3,
                "PROCESSOR_MAX_ATTEMPTS": 2,
                "PROCESS_HANDLER_CEILING_SECONDS": 100.0,
                "PROCESSOR_EXTRACTION_TIMEOUT_SECONDS": 10.0,
                "PROCESSOR_POST_TRANSFORM_ALLOWANCE_SECONDS": 1.0,
            },
        )
        == 611.0
    )
    assert (
        _evaluated(
            "PROCESS_WARN_PENDING_ENTRY_AGE_SECONDS",
            {
                "PROCESS_WARN_UNDELIVERED_AGE_SECONDS": 1000.0,
                "PROCESSOR_MAX_ATTEMPTS": 4,
                "PROCESSOR_RECLAIM_MIN_IDLE_SECONDS": 100.0,
                "PROCESSOR_RECLAIM_INTERVAL_SECONDS": 10.0,
                "PROCESS_HANDLER_CEILING_SECONDS": 50.0,
            },
        )
        == 1000.0 + 3 * (100.0 + 10.0 + 1000.0) + 50.0
    )
    tree = ast.parse(Path(bus_health.__file__).read_text())
    passed = {
        kw.arg: ast.unparse(kw.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "GroupCheck"
        and node.args
        and getattr(node.args[0], "id", None) == "PROCESS_GROUP"
        for kw in node.keywords
    }
    assert passed == {
        "warn_undelivered_age_seconds": "PROCESS_WARN_UNDELIVERED_AGE_SECONDS",
        "warn_pending_entry_age_seconds": "PROCESS_WARN_PENDING_ENTRY_AGE_SECONDS",
    }


def test_each_archiver_throttle_mirror_names_its_own_stream() -> None:
    """Per stream since the cli ruling (CannObserv/archiver#662,
    issuecomment-7862538710): neither docstring calls the knob shared."""
    for name, stream, knob in (
        ("ARCHIVER_MEDIA_IN_FLIGHT", "content.media", "ARCHIVER_MEDIA_MAX_IN_FLIGHT"),
        ("ARCHIVER_PROCESS_IN_FLIGHT", "content.process", "ARCHIVER_PROCESSING_MAX_IN_FLIGHT"),
    ):
        doc = _constant_docstring(name)
        assert stream in doc, name
        assert "shared" not in doc, name
        # Named by Archiver on archiver#662 at 2026-12-19T07:01:09Z.
        assert f"``{knob}``" in doc, name
        assert "not chosen" not in doc, name


def test_the_processing_pairs_queues_are_owed_to_their_consumers() -> None:
    """Writer and drainer are one role: processor dead-letters an undecodable
    `content.process` frame and is the one party that can read it; watcher the
    same for `content.derived` (CannObserv/broker#62)."""
    assert bus_health.DLQ_DRAINERS[dlq_name(CONTENT_PROCESS)] == "processor"
    assert bus_health.DLQ_DRAINERS[dlq_name(CONTENT_DERIVED)] == "watcher"


def test_content_persist_is_a_never_trimmed_command_stream_with_one_pool() -> None:
    """The persist command CannObserv/broker#64 adds (cannobserv#493), in
    `content.replicate`'s posture: replicator's one worker pool,
    `replicator.persist`, and **never trimmed** - no producer maxlen, no
    `+xtrim` on the instance naming it, so any decrease in its length is a fault
    and there is no cap for a length threshold to mirror.

    The shared undelivered threshold, on replicator's own timing of the handler
    (CannObserv/broker#76): 265-571 ms for the first three persists, and a
    64 MiB ceiling inferred from `content.replicate`'s measured 5.4 s
    (CannObserv/broker#30) plus a SHA-256 over the same bytes.
    """
    persist = _check_for(CONTENT_PERSIST)
    assert _only_group(persist).name == "replicator.persist"
    assert persist.never_trimmed is True
    assert persist.warn_length is None
    assert persist.warn_last_entry_age_seconds is None
    assert (
        _only_group(persist).warn_undelivered_age_seconds
        == bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS
    )
    assert bus_health.DLQ_DRAINERS[dlq_name(CONTENT_PERSIST)] == "replicator"


# --- the headless-Watcher pair (CannObserv/broker#93) ---


def test_info_watch_events_is_an_uncapped_fact_stream_archivers_group_awaits() -> None:
    """Watcher's observed edges, Archiver's group (cannobserv#563): a fact
    stream in `content.revisions`' posture - one group per consuming service,
    no length or age opinion, since a fact publish carries no `maxlen`
    (CannObserv/watcher#327, #369) and nothing on the instance trims it.

    **Dormant until seen**, provisioner's shape: Watcher deploys its outbox
    first and the facts accumulate ungrouped until Archiver's consumer
    (CannObserv/archiver#369) creates the group, at `0`. Before that, absence
    is go-live not yet run; once seen, it is `group-missing` every tick.
    """
    events = _check_for(INFO_WATCH_EVENTS)
    assert _only_group(events) == GroupCheck(
        "archiver.watch-events",
        warn_undelivered_age_seconds=bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS,
        dormant_until_seen=True,
    )
    assert events.never_trimmed is False
    assert events.warn_length is None
    assert events.warn_last_entry_age_seconds is None
    assert bus_health.DLQ_DRAINERS[dlq_name(INFO_WATCH_EVENTS)] == "archiver"


def test_info_watch_check_is_a_never_trimmed_command_stream_with_one_pool() -> None:
    """Archiver's "check this item now" (cannobserv#564), Watcher's one
    worker pool, `watcher.watch-check`: `content.persist`'s posture - never
    trimmed, so any decrease in its length is a fault.

    **Not dormant.** Watcher's consumer runs live before anyone issues
    (CannObserv/watcher#371; Archiver issues at F4), so the group exists
    before the first command. A stream Archiver has written without it is the
    go-live order inverted, and commands a later `$` create would skip.
    """
    check = _check_for(INFO_WATCH_CHECK)
    assert _only_group(check) == GroupCheck(
        "watcher.watch-check",
        warn_undelivered_age_seconds=bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS,
    )
    assert check.never_trimmed is True
    assert check.warn_length is None
    assert check.warn_last_entry_age_seconds is None
    assert bus_health.DLQ_DRAINERS[dlq_name(INFO_WATCH_CHECK)] == "watcher"


async def test_the_headless_watcher_pair_is_silent_before_either_end_ships(fake_redis) -> None:
    """Neither stream exists on the node at registration (CannObserv/broker#93),
    and a stream nothing has written is dormant: both rows are probed, neither
    warns, and neither records a baseline, so a stream that never existed
    cannot later read as a `stream-reset`."""
    topics = (INFO_WATCH_EVENTS, INFO_WATCH_CHECK)
    assert set(topics) <= {c.topic for c in STREAM_CHECKS}, "a pair row is not probed"
    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert not [f for f in findings if f.subject.startswith(topics)]
    assert not [k for k in state if any(t in k for t in topics)], state


async def test_watch_events_written_before_archivers_group_is_not_a_finding(fake_redis) -> None:
    """Watcher's outbox ships ahead of Archiver's consumer (watcher#369's
    stated order): facts with no group yet are the expected interval, and the
    group arms on its first sighting."""
    await fake_redis.xadd(INFO_WATCH_EVENTS, {"k": "v"})
    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert not [f for f in findings if f.subject.startswith(INFO_WATCH_EVENTS)]
    assert f"{INFO_WATCH_EVENTS}/archiver.watch-events" not in state

    await fake_redis.xgroup_create(INFO_WATCH_EVENTS, "archiver.watch-events", id="0")
    _, state = await collect_broker_findings(fake_redis, previous_state=state)
    assert f"{INFO_WATCH_EVENTS}/archiver.watch-events" in state


async def test_a_check_issued_before_watchers_group_is_group_missing(fake_redis) -> None:
    """The inverted go-live order on the command stream: Archiver's first
    `WatchCheckCommand` lands where no `watcher.watch-check` exists, and a
    consumer that then creates at `$` skips it."""
    await fake_redis.xadd(INFO_WATCH_CHECK, {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [f for f in findings if f.check == "group-missing"]
    assert finding.subject == INFO_WATCH_CHECK
    assert "'watcher.watch-check' does not exist" in finding.message


# --- the capture command (CannObserv/broker#114) ---


def test_content_capture_is_a_never_trimmed_command_stream_with_one_pool() -> None:
    """Archiver's viewport capture (cannobserv#571), Replicator's fourth worker
    pool, `replicator.capture`: `content.persist`'s posture - never trimmed, so
    any decrease in its length is a fault, and no cap for a length threshold to
    mirror.

    **Not dormant.** Replicator's consumer (CannObserv/replicator#138) deploys
    before Archiver issues anything (CannObserv/archiver#380, after #397), so
    the group exists before the first command. A stream Archiver has written
    without it is the go-live order inverted.

    Its undelivered threshold is the fetch handler's, two handlers at
    replicator's fetch ceiling (CR 2, CannObserv/broker#117): see the tests
    below.
    """
    check = _check_for(CONTENT_CAPTURE)
    assert _only_group(check) == GroupCheck(
        "replicator.capture",
        warn_undelivered_age_seconds=bus_health.FETCH_HANDLER_WARN_UNDELIVERED_AGE_SECONDS,
    )
    assert check.never_trimmed is True
    assert check.warn_length is None
    assert check.warn_last_entry_age_seconds is None
    assert bus_health.DLQ_DRAINERS[dlq_name(CONTENT_CAPTURE)] == "replicator"


# The groups whose handler is replicator's fetch handler: `replicator.fetch`'s
# own, and `replicator.capture`'s, since a render runs within the fetch ceiling
# (CannObserv/replicator#138).
_ON_THE_FETCH_HANDLER = {"replicator.fetch", "replicator.capture"}


def test_both_fetch_handler_groups_clear_two_handlers_at_replicators_ceiling() -> None:
    """The bound, as arithmetic (CannObserv/broker#114 CR 2, #117).

    One fetch handler at replicator's ceiling is 160 s, its own stop-budget
    sum. The stream's head can wait two: the handler in flight when an entry
    arrives, then at most one reclaim before the stream gets its turn -
    "two handler durations, which is the figure an undelivered-age threshold has
    to clear" (replicator's `PollCadence`, CannObserv/replicator#98). 320 s is
    over the shared 300, so both rows carry it; `replicator.fetch`, a live
    group, took the shared value until #117.

    The rule moves no other row: `replicator.replicate` and `replicator.persist`
    keep five minutes on measured handlers (CannObserv/broker#30, #76).
    """
    assert bus_health.FETCH_HANDLER_CEILING_SECONDS == 160.0
    doc = _constant_docstring("FETCH_HANDLER_CEILING_SECONDS")
    assert "**Movers, which no commit records:**" in doc
    thresholds = {g.name: g.warn_undelivered_age_seconds for c in STREAM_CHECKS for g in c.groups}
    for name in _ON_THE_FETCH_HANDLER:
        assert thresholds[name] >= 2 * bus_health.FETCH_HANDLER_CEILING_SECONDS, name
    off_shared = {
        n: t
        for n, t in thresholds.items()
        if n not in _ON_THE_FETCH_HANDLER
        and n not in ("replicator.media", "processor.process")
        and t != bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS
    }
    assert off_shared == {}


def test_the_fetch_handler_threshold_moves_with_its_ceiling() -> None:
    """Derived, never spelled: a mover in the ceiling's sum moves both rows.

    Value equality cannot tell `2 * ceiling` from a spelled 320.0, so this reads
    the source: the threshold's assignment, evaluated with a moved ceiling, and
    each fetch-handler row passing the constant by name.
    """
    moved = _evaluated(
        "FETCH_HANDLER_WARN_UNDELIVERED_AGE_SECONDS", {"FETCH_HANDLER_CEILING_SECONDS": 200.0}
    )
    assert moved == 400.0
    tree = ast.parse(Path(bus_health.__file__).read_text())

    by_constant = ("FETCH_GROUP", "CAPTURE_GROUP")
    assert {getattr(bus_health, k) for k in by_constant} == _ON_THE_FETCH_HANDLER
    passed = {
        node.args[0].id: kw.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "GroupCheck"
        and node.args
        and isinstance(node.args[0], ast.Name)
        and node.args[0].id in by_constant
        for kw in node.keywords
        if kw.arg == "warn_undelivered_age_seconds"
    }
    assert set(passed) == set(by_constant)
    for constant, value in passed.items():
        assert ast.unparse(value) == "FETCH_HANDLER_WARN_UNDELIVERED_AGE_SECONDS", constant


async def test_content_capture_is_silent_before_archiver_issues(fake_redis) -> None:
    """The stream does not exist at registration (CannObserv/broker#114), and
    a stream nothing has written is dormant: the row may not warn until
    archiver issues its first capture."""
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert not [f for f in findings if f.subject.startswith(CONTENT_CAPTURE)]


async def test_a_capture_issued_before_replicators_group_is_group_missing(fake_redis) -> None:
    """The inverted go-live order: Archiver's first `ContentCaptureCommand`
    lands where no `replicator.capture` exists, and a consumer that then creates
    at `$` skips it."""
    await fake_redis.xadd(CONTENT_CAPTURE, {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [f for f in findings if f.check == "group-missing"]
    assert finding.subject == CONTENT_CAPTURE
    assert "'replicator.capture' does not exist" in finding.message


# --- the media command (CannObserv/broker#185) ---


def test_content_media_is_a_never_trimmed_command_stream_with_one_pool() -> None:
    """Archiver's media command (cannobserv#861, CannObserv/archiver#662),
    Replicator's fifth worker pool, `replicator.media` (CannObserv/replicator#362):
    `content.capture`'s posture - never trimmed, so any decrease in its length is
    a fault, and no cap for a length threshold to mirror.

    **Not dormant**, capture's reason: Replicator creates the group before
    Archiver's first command, so a stream Archiver has written without it is
    the go-live order inverted.

    **Its own two thresholds.** Media runs for hours per command, so neither
    the shared undelivered age nor the fetch handler's fits, and a command in
    flight across two ticks would trip the two-tick rule: both are sized from
    Replicator's deadline instead (CannObserv/broker#185).
    """
    check = _check_for(CONTENT_MEDIA)
    assert _only_group(check) == GroupCheck(
        "replicator.media",
        warn_undelivered_age_seconds=bus_health.MEDIA_WARN_UNDELIVERED_AGE_SECONDS,
        warn_pending_entry_age_seconds=bus_health.MEDIA_WARN_PENDING_ENTRY_AGE_SECONDS,
    )
    assert bus_health.MEDIA_GROUP == group_name(CONTENT_MEDIA, "replicator")
    assert check.never_trimmed is True
    assert check.warn_length is None
    assert check.warn_last_entry_age_seconds is None
    assert bus_health.DLQ_DRAINERS[dlq_name(CONTENT_MEDIA)] == "replicator"


def test_the_media_thresholds_are_replicators_deadline_and_idle_at_today_s_values() -> None:
    """The arithmetic, at the mirrored values (CannObserv/broker#185).

    Undelivered: Archiver's in-flight cap of commands, each up to one deadline,
    is the longest the head can wait on one serial worker (`PollCadence`'s two
    handlers at N=2), plus the owner's hour: 9 h, replicator#362's own figure.

    Pending-entry age, read off the id so it starts at publish: that wait, then
    the claim idle (counted from the delivery, so it covers the first run), then
    the handler in flight when the idle expires, then the rerun: 21 h 10 m.
    """
    assert bus_health.REPLICATOR_MEDIA_MAX_SECONDS == 14_400.0
    assert bus_health.REPLICATOR_MEDIA_CLAIM_MIN_IDLE_SECONDS == 15_000.0
    assert bus_health.ARCHIVER_MEDIA_IN_FLIGHT == 2
    assert bus_health.MEDIA_UNDELIVERED_MARGIN_SECONDS == 3_600.0
    assert bus_health.MEDIA_WARN_UNDELIVERED_AGE_SECONDS == 9 * 3600.0
    assert bus_health.MEDIA_WARN_PENDING_ENTRY_AGE_SECONDS == 21 * 3600.0 + 600.0
    for name in (
        "REPLICATOR_MEDIA_MAX_SECONDS",
        "REPLICATOR_MEDIA_CLAIM_MIN_IDLE_SECONDS",
        "ARCHIVER_MEDIA_IN_FLIGHT",
    ):
        assert "**Movers, which no commit records:**" in _constant_docstring(name), name
    assert "replicator#362" in _constant_docstring("MEDIA_UNDELIVERED_MARGIN_SECONDS")


def _evaluated(name: str, names: dict[str, float]) -> float:
    """A module-level assignment in bus_health.py, evaluated with `names`."""
    tree = ast.parse(Path(bus_health.__file__).read_text())
    (assigned,) = [
        node.value
        for node in tree.body
        if isinstance(node, ast.Assign)
        and any(isinstance(t, ast.Name) and t.id == name for t in node.targets)
    ]
    # Safe to eval: one expression from this repo's own module, its names supplied.
    return eval(compile(ast.Expression(assigned), "bus_health.py", "eval"), names)


def test_the_media_thresholds_move_with_their_mirrors() -> None:
    """Derived, never spelled: each mover moves both thresholds, and the row
    passes both constants by name."""
    assert (
        _evaluated(
            "MEDIA_WARN_UNDELIVERED_AGE_SECONDS",
            {
                "ARCHIVER_MEDIA_IN_FLIGHT": 3,
                "REPLICATOR_MEDIA_MAX_SECONDS": 100.0,
                "MEDIA_UNDELIVERED_MARGIN_SECONDS": 7.0,
            },
        )
        == 307.0
    )
    assert (
        _evaluated(
            "MEDIA_WARN_PENDING_ENTRY_AGE_SECONDS",
            {
                "MEDIA_WARN_UNDELIVERED_AGE_SECONDS": 1000.0,
                "REPLICATOR_MEDIA_CLAIM_MIN_IDLE_SECONDS": 110.0,
                "REPLICATOR_MEDIA_MAX_SECONDS": 100.0,
            },
        )
        == 1310.0
    )
    tree = ast.parse(Path(bus_health.__file__).read_text())
    passed = {
        kw.arg: ast.unparse(kw.value)
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and getattr(node.func, "id", None) == "GroupCheck"
        and node.args
        and getattr(node.args[0], "id", None) == "MEDIA_GROUP"
        for kw in node.keywords
    }
    assert passed == {
        "warn_undelivered_age_seconds": "MEDIA_WARN_UNDELIVERED_AGE_SECONDS",
        "warn_pending_entry_age_seconds": "MEDIA_WARN_PENDING_ENTRY_AGE_SECONDS",
    }


async def test_a_media_command_in_flight_across_ticks_is_quiet(fake_redis, monkeypatch) -> None:
    """A command running for hours is pending every tick: no two-tick finding,
    and no entry-age one inside the bound. fakeredis's `XINFO STREAM ... FULL`
    carries no pending lists, so that read is stood in for, as for provisioner."""
    now_ms = int(time.time() * 1000)
    young = f"{now_ms - 10 * 3600 * 1000}-0"

    async def oldest(_client, _topic):
        return {"replicator.media": bus_health.OldestPending(young, "replicator-media-1", 1)}

    monkeypatch.setattr(bus_health, "_read_oldest_pending", oldest)
    await fake_redis.xadd(CONTENT_MEDIA, {"k": "v"}, id=young)
    await fake_redis.xgroup_create(CONTENT_MEDIA, "replicator.media", id="0")
    await fake_redis.xreadgroup("replicator.media", "replicator-media-1", {CONTENT_MEDIA: ">"})

    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    assert not [f for f in findings if f.subject.startswith(CONTENT_MEDIA)]


def test_a_media_command_held_past_the_bound_names_its_reclaim_not_a_missing_dlq() -> None:
    """Replicator dead-letters what it cannot process, so the finding must not
    say its consumer keeps no dead-letter queue: past the bound, the entry is
    held by a worker that keeps failing on it, or by one that is gone."""
    now_ms = 10**13
    over = int(bus_health.MEDIA_WARN_PENDING_ENTRY_AGE_SECONDS * 1000) + 1000
    oldest = bus_health.OldestPending(f"{now_ms - over}-0", "replicator-media-1", 2)
    check = _check_for(CONTENT_MEDIA)
    (finding,) = bus_health.evaluate_pending_age(
        check, _only_group(check), oldest=oldest, pending=1, now_ms=now_ms
    )
    assert finding.subject == "content.media/replicator.media"
    assert "delivered 2 times, held by replicator-media-1; 1 pending" in finding.message
    assert "no dead-letter queue" not in finding.message
    assert "reclaim" in finding.message
    assert 'see docs/BUS-HEALTH.md, "Pending age"' in finding.message


async def test_content_media_is_silent_before_archiver_issues(fake_redis) -> None:
    """The stream does not exist at registration (CannObserv/broker#185), and
    a stream nothing has written is dormant: the row may not warn until
    Archiver issues its first media command."""
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert not [f for f in findings if f.subject.startswith(CONTENT_MEDIA)]


async def test_a_media_command_issued_before_replicators_group_is_group_missing(
    fake_redis,
) -> None:
    """The inverted go-live order: Archiver's first `ContentMediaCommand`
    lands where no `replicator.media` exists, and a consumer that then creates
    at `$` skips it."""
    await fake_redis.xadd(CONTENT_MEDIA, {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [f for f in findings if f.check == "group-missing"]
    assert finding.subject == CONTENT_MEDIA
    assert "'replicator.media' does not exist" in finding.message


# --- content.revisions' second group: provisioner (CannObserv/broker#78) ---

_PROVISIONER = GroupCheck(
    "provisioner.revisions",
    warn_undelivered_age_seconds=300.0,
    warn_pending_entry_age_seconds=660.0,
    keeps_no_dlq=True,
)
_REVISIONS = StreamCheck(CONTENT_REVISIONS, groups=(_PROVISIONER,))


def test_content_revisions_carries_one_group_per_consuming_service() -> None:
    """Archiver's group keeps exactly the rules it had; provisioner's is the
    second, with its own.

    `archiver.revisions` is the regression net the generalisation had to keep:
    the two-tick rule (no entry-age threshold), the shared undelivered age, and
    `group-missing` from the first tick. `provisioner.revisions` holds entries
    pending on purpose and keeps no dead-letter queue, so its pending rule is an
    entry age; it is dormant until its consumer first creates it at `$`.
    """
    archiver, provisioner = _check_for(CONTENT_REVISIONS).groups
    assert archiver == GroupCheck(
        "archiver.revisions",
        warn_undelivered_age_seconds=bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS,
    )
    assert provisioner == GroupCheck(
        group_name(CONTENT_REVISIONS, "provisioner"),
        warn_undelivered_age_seconds=bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS,
        warn_pending_entry_age_seconds=bus_health.PROVISIONER_WARN_PENDING_ENTRY_AGE_SECONDS,
        keeps_no_dlq=True,
        dormant_until_seen=True,
    )


def test_three_groups_trade_the_two_tick_rule_for_an_entry_age() -> None:
    """An entry-age rule is a consumer's declaration that it holds entries
    pending in normal operation: provisioner on purpose, Replicator's media
    loop for a command's hours, and Processor through Archiver's backfill, two
    commands in flight on one serial worker, a strike pending until its reclaim
    (CannObserv/broker#185). Every other group's pending is in-flight delivery
    or a wedge."""
    aged = [g.name for c in STREAM_CHECKS for g in c.groups if g.warn_pending_entry_age_seconds]
    assert aged == ["provisioner.revisions", "processor.process", "replicator.media"]


def test_the_provisioner_threshold_is_its_mirrored_terms_summed() -> None:
    """The text's latest legitimate arrival, then one reclaim cycle to pick it
    up: each term a mirror naming its movers (`docs/BUS-HEALTH.md`, "Mirrored
    constants"), so the sum is never a third number to keep in step."""
    assert bus_health.PROVISIONER_WARN_PENDING_ENTRY_AGE_SECONDS == (
        bus_health.PROVISIONER_TEXT_WAIT_SECONDS
        + bus_health.PROVISIONER_RECLAIM_MIN_IDLE_SECONDS
        + bus_health.PROVISIONER_RECLAIM_INTERVAL_SECONDS
    )
    # The owner's hold window is 0 since watcher#326: the text is stored before
    # the revision is published (CannObserv/broker#78, 2026-10-12).
    assert bus_health.PROVISIONER_TEXT_WAIT_SECONDS == 0.0
    assert bus_health.PROVISIONER_WARN_PENDING_ENTRY_AGE_SECONDS == 660.0
    for name in ("TEXT_WAIT", "RECLAIM_MIN_IDLE", "RECLAIM_INTERVAL"):
        doc = _constant_docstring(f"PROVISIONER_{name}_SECONDS")
        assert "**Movers, which no commit records:**" in doc, name


def test_a_held_entry_younger_than_the_hold_is_quiet() -> None:
    now_ms = 10_000_000
    oldest = bus_health.OldestPending(f"{now_ms - 600_000}-0", "co-provisioner", 4)
    assert (
        bus_health.evaluate_pending_age(
            _REVISIONS, _PROVISIONER, oldest=oldest, pending=1, now_ms=now_ms
        )
        == []
    )


def test_an_entry_held_past_the_hold_is_the_stuck_entry_alarm() -> None:
    """The alarm the owner chose in place of a dead-letter queue."""
    now_ms = 10_000_000
    oldest = bus_health.OldestPending(f"{now_ms - 661_000}-0", "co-provisioner", 5)
    (finding,) = bus_health.evaluate_pending_age(
        _REVISIONS, _PROVISIONER, oldest=oldest, pending=2, now_ms=now_ms
    )
    assert finding.check == "pending-age"
    assert finding.subject == "content.revisions/provisioner.revisions"
    assert "published 661s ago (warn over 660s)" in finding.message
    assert "delivered 5 times, held by co-provisioner; 2 pending" in finding.message
    assert "no dead-letter queue" in finding.message


def test_the_entry_age_is_its_id_not_its_idle_time() -> None:
    """A reclaim every ten minutes resets idle, so a poison entry never looks
    older than one window by idle. Its id never changes: the age is read off it
    and nothing else is an input."""
    now_ms = 10_000_000_000
    oldest = bus_health.OldestPending(f"{now_ms - 86_400_000}-3", "c", 144)
    (finding,) = bus_health.evaluate_pending_age(
        _REVISIONS, _PROVISIONER, oldest=oldest, pending=1, now_ms=now_ms
    )
    assert "published 86400s ago" in finding.message


def test_nothing_pending_or_no_rule_says_nothing() -> None:
    oldest = bus_health.OldestPending("1-0", "c", 1)
    assert (
        bus_health.evaluate_pending_age(
            _REVISIONS, _PROVISIONER, oldest=None, pending=0, now_ms=10**12
        )
        == []
    )
    no_rule = GroupCheck("archiver.revisions", warn_undelivered_age_seconds=300.0)
    assert (
        bus_health.evaluate_pending_age(
            _REVISIONS, no_rule, oldest=oldest, pending=1, now_ms=10**12
        )
        == []
    )


def test_group_names_are_derived_not_spelled() -> None:
    """cannobserv#384's whole payoff, and this repo's reason to depend on
    co-core rather than hardcode strings: a group name is computable from its
    stream name, so the broker needs no agreement with archiver about the
    literal. A regression here would be someone replacing ``group_name`` with a
    literal, which reads identically until archiver's convention moves.

    Checked for every probed group, not just Archiver's: the three added in
    Phase 5 name services this repo has no other contract with, which is
    exactly where a hand-typed literal would be tempting.
    """
    for check in STREAM_CHECKS:
        for group in check.groups:
            service, _, _ = group.name.partition(".")
            assert group.name == f"{service}.{check.topic.split('.', 1)[1]}"
    assert bus_health.REVISIONS_GROUP == f"archiver.{CONTENT_REVISIONS.split('.', 1)[1]}"


def _check_for(topic: str) -> StreamCheck:
    return next(c for c in STREAM_CHECKS if c.topic == topic)


def _constant_docstring(name: str) -> str:
    """The string literal after a module-level assignment in bus_health.py -
    the docstring a mirrored constant carries, which Python does not keep."""
    body = ast.parse(Path(bus_health.__file__).read_text()).body
    for node, after in itertools.pairwise(body):
        targets = node.targets if isinstance(node, ast.Assign) else []
        if any(isinstance(t, ast.Name) and t.id == name for t in targets):
            assert isinstance(after, ast.Expr) and isinstance(after.value, ast.Constant), name
            return after.value.value
    raise AssertionError(f"{name} is not assigned in bus_health.py")


def _as_prose(source: str) -> str:
    """Source text with each comment line's marker dropped and whitespace
    collapsed, so a sentence wrapped across ``#`` lines reads as one: without it
    a phrase split by a wrap is absent whatever the comment says."""
    return " ".join(re.sub(r"\n[ \t]*#:?", "\n", source).split())


def test_the_archiver_caps_cite_where_archiver_keeps_the_obligation() -> None:
    """Archiver's note-to-broker obligation for each `*_STREAM_MAXLEN` override
    lives in its `docs/ENVIRONMENT.md` since CannObserv/archiver#326, not
    `docs/DEPLOYMENT.md`: a stale pointer sends the reader to a file that no
    longer says it (CannObserv/broker#120)."""
    docstring = " ".join(_constant_docstring("CHANGES_PRODUCER_MAXLEN").split())
    assert "archiver's ``docs/ENVIRONMENT.md`` obliges" in docstring
    doc = (Path(__file__).resolve().parents[1] / "docs" / "BUS-HEALTH.md").read_text()
    assert "archiver's `docs/ENVIRONMENT.md` obliges" in " ".join(doc.split())
    for text in (Path(bus_health.__file__).read_text(), doc):
        text = " ".join(text.split())
        assert "archiver's ``docs/DEPLOYMENT.md``" not in text
        assert "archiver's `docs/DEPLOYMENT.md`" not in text


def _only_group(check: StreamCheck) -> GroupCheck:
    (group,) = check.groups
    return group


def test_registry_threshold_tracks_its_own_producer_cap() -> None:
    """info.registry is excluded from archiver's operator-side XTRIM loop and
    capped on publish instead, so reusing the fact-stream threshold would let it
    reach 2.2x its cap before warning - defeating the "a breach means the trim
    contract broke" contract for the one stream whose retention floor is a
    consumer boot contract (CannObserv/archiver#141)."""
    assert _check_for(INFO_REGISTRY).warn_length == with_margin(REGISTRY_PRODUCER_MAXLEN)
    assert _check_for(INFO_REGISTRY).warn_length < CHANGES_WARN_LENGTH


def test_info_changes_threshold_tracks_the_operator_xtrim_cap() -> None:
    """Derived from the mirrored cap, not written as a second literal: the
    repo split already costs one copy of each number (see the module's
    "Mirrored constants" comment), and a threshold spelled independently would
    make it two."""
    assert _check_for(INFO_CHANGES).warn_length == with_margin(CHANGES_PRODUCER_MAXLEN)
    assert CHANGES_WARN_LENGTH > CHANGES_PRODUCER_MAXLEN


# The streams nothing trims: no producer passes a maxlen, and archiver's
# `trim_topics` allowlist names `info.changes` alone (CannObserv/broker#60).
# The processing pair joined with no cap of its own (CannObserv/broker#62), and
# the persist command with none by contract (CannObserv/broker#64), as did the
# capture command (CannObserv/broker#114).
UNCAPPED_STREAMS = (
    CONTENT_FETCH,
    CONTENT_REVISIONS,
    CONTENT_ARTIFACTS,
    CONTENT_REPLICATE,
    CONTENT_BLOBS,
    CONTENT_PROCESS,
    CONTENT_DERIVED,
    CONTENT_PERSIST,
    CONTENT_CAPTURE,
)


def test_only_a_stream_with_a_retention_owner_carries_a_length_threshold() -> None:
    """A length threshold is a copy of somebody's cap. Archiver's 100k trims
    `info.changes` and nothing else, so lending it to four `content.*` streams
    gave them a number no mechanism enforces - and a breach worded "the
    retention cap is not being applied" on streams where no cap exists to break
    (CannObserv/broker#60). `content.blobs` had the rule first (#20); these
    four are the same case."""
    thresholded = {c.topic for c in STREAM_CHECKS if c.warn_length is not None}
    assert thresholded == {INFO_CHANGES, INFO_REGISTRY, CONTENT_FETCH_POLICY, INFO_WATCH_STATUS}
    assert [c.topic for c in STREAM_CHECKS if c.warn_length == CHANGES_WARN_LENGTH] == [
        INFO_CHANGES
    ]


@pytest.mark.parametrize("topic", UNCAPPED_STREAMS)
def test_an_uncapped_stream_is_not_a_length_finding_at_any_size(topic: str) -> None:
    """The only bound these streams have is `maxmemory`, which the memory check
    watches at 75%. A per-stream number here would say traffic grew, which is
    the opposite of what a length finding tells an operator."""
    assert evaluate_stream(_check_for(topic), length=10**7, last_entry_ms=None, now_ms=0) == []


def test_a_never_trimmed_row_refuses_a_length_threshold() -> None:
    """A stream nothing may cap has no cap for a threshold to mirror, so the row
    that says so cannot also carry one - held at import, where the floor's
    invariant is."""
    with pytest.raises(ValueError, match="never trimmed"):
        StreamCheck(topic="t", warn_length=with_margin(123), never_trimmed=True)


@pytest.mark.parametrize("topic", [CONTENT_FETCH_POLICY, INFO_WATCH_STATUS])
def test_lww_threshold_catches_the_backlog_its_cap_was_cut_for(topic: str) -> None:
    """A cap lowered at home and not here does not fail safe
    (CannObserv/broker#40).

    Under the old 50k cap `content.fetch-policy` reached 29,770 entries, and
    replicator#85 measured a 950 s boot replay; watcher#292 cut both LWW caps to
    500 for it. A threshold still derived from 50k sat at 55k and would have let
    a broken cap climb through that whole range unreported. The other half: the
    node read 511 under `MAXLEN ~ 500` on 2026-09-22, so the margin has to
    absorb one macro node of approximate-trim overshoot. It does because these
    nodes fill by bytes (`stream-node-max-bytes`, Redis's 4096 default, which
    `deploy/redis.conf.broker` does not pin) at ~8-13 entries; filling by count
    (`stream-node-max-entries` 100) they would overshoot the 50-entry margin.
    """
    check = _check_for(topic)
    assert check.warn_length == with_margin(LWW_PRODUCER_MAXLEN)
    (finding,) = evaluate_stream(check, length=29_770, last_entry_ms=None, now_ms=0)
    assert finding.check == "stream-length"
    assert evaluate_stream(check, length=511, last_entry_ms=None, now_ms=0) == []


# --- the producer's full-set floor, read off the stream (CannObserv/broker#44) ---
#
# `LWW_PRODUCER_MAXLEN` mirrors the producer's *default*, and the default is not
# the whole rule: each producer floors each cap at `RETAINED_FULL_SETS`
# copies of the set being republished, so the cap in force is
# `max(500, 10 x set)`. Every case below is about which of the two governs.

_NOW_MS = 1_700_000_000_000
_PERIOD_MS = int(LWW_REPUBLISH_PERIOD_SECONDS * 1000)


def _spanning(periods: int) -> dict[str, int]:
    """The two ids a set size is read off, for a window holding `periods`
    republish intervals and ending now."""
    return {"first_entry_ms": _NOW_MS - periods * _PERIOD_MS, "last_entry_ms": _NOW_MS}


@pytest.mark.parametrize("topic", [CONTENT_FETCH_POLICY, INFO_WATCH_STATUS])
def test_a_set_past_50_entries_raises_the_lww_threshold_with_the_cap(topic: str) -> None:
    """Past ~50 entries per set the floor overtakes the mirrored 500, and a
    threshold that stayed at 550 would call a correctly applied cap broken on
    every tick (CannObserv/broker#44).

    A 62-entry set is capped at 620, and `MAXLEN ~` leaves one macro node of
    overshoot above it: 631 entries in a window spanning ten republishes.
    """
    check = _check_for(topic)
    assert 631 > with_margin(LWW_PRODUCER_MAXLEN)  # the standing false WARN #44 is about
    assert evaluate_stream(check, length=631, now_ms=_NOW_MS, **_spanning(10)) == []


def test_the_floor_does_not_hide_a_cap_that_stopped_being_applied() -> None:
    """An untrimmed stream grows its span in step with its length, so the set
    size the probe reads stays put and the threshold with it.

    This is the property that makes the reading safe to raise a threshold on:
    it measures entries *per republish*, which the cap does not change.
    """
    check = _check_for(CONTENT_FETCH_POLICY)
    (finding,) = evaluate_stream(check, length=41 * 62, now_ms=_NOW_MS, **_spanning(40))
    assert finding.check == "stream-length"
    assert "not being applied" in finding.message
    assert "full-set floor" in finding.message


def test_the_floor_never_lowers_the_mirrored_lww_threshold() -> None:
    """Below 50 entries per set the mirrored default is the cap in force, so
    the reading changes nothing - the state the node was in on 2026-09-22, with
    sets of 3 and 4. Read off the live broker that day: `content.fetch-policy`
    500 entries over 830 minutes (a 3-host set read as 4), `info.watch-status`
    504 over 625 (a 4-item set read as 5), both nowhere near the floor.

    The check is `max(500, 10 x set)`, not `10 x set`: a reading that lowered
    the threshold would hand back the blindness #40 closed.
    """
    check = _check_for(INFO_WATCH_STATUS)
    assert evaluate_stream(check, length=504, now_ms=_NOW_MS, **_spanning(125)) == []
    (finding,) = evaluate_stream(check, length=29_770, now_ms=_NOW_MS, **_spanning(7442))
    assert f"exceeds {with_margin(LWW_PRODUCER_MAXLEN)}" in finding.message


def test_a_window_holding_one_republish_holds_a_whole_one() -> None:
    """A span under one period cannot be divided into sets, and does not need
    to be: the floor is what makes the single reading safe to take at face
    value.

    Trimming inside one set would leave the stream below a full set, which is
    the partial-replay failure `RETAINED_FULL_SETS` exists to prevent, so the
    one republish a narrow window holds is a complete one.
    """
    floor = _check_for(CONTENT_FETCH_POLICY).full_set_floor
    assert floor is not None
    assert (
        republished_set_size(
            floor, length=700, first_entry_ms=_NOW_MS - 1_000, last_entry_ms=_NOW_MS
        )
        == 700
    )


def test_the_set_size_is_read_high_rather_than_low() -> None:
    """The oldest retained entries are a *partial* set - an approximate trim
    drops whole macro nodes, not whole republishes - so the window is one
    fragment followed by whole sets.

    Charging the fragment to the whole sets rounds the reading up, and up is
    the direction that cannot invent a broken cap.
    """
    floor = _check_for(CONTENT_FETCH_POLICY).full_set_floor
    assert floor is not None
    # 10 whole 62-entry sets plus an 11-entry fragment of an eleventh, over a
    # span of 10 periods: 631/10 read up to 64, never down to 62 or below
    assert republished_set_size(floor, length=631, **_spanning(10)) == 64


@pytest.mark.parametrize("set_size", [62, 100, 200, 1000])
def test_one_missed_republish_is_absorbed_and_two_are_not(set_size: int) -> None:
    """The direction this derivation fails in, and how far, pinned rather than
    left to be discovered.

    A gap inside the retained window counts as republishes that did not happen,
    so the set reads low and the threshold with it - the stale-low, warns-early
    direction, where the probe stays loud rather than going quiet. The 10%
    margin covers exactly one missed republish at `RETAINED_FULL_SETS` of 10,
    and only because the reading is ceilinged; two warn. Parametrized over the
    set sizes docs/LWW-CAP.md says it was measured at, so the claim there
    has an artifact rather than a memory.

    Two missed republishes is ten minutes of silence and `stream-age` needs
    fifteen, so between them sits a window with no finding naming the cause.
    **This is the single-reply reading only** - a caller with no baseline, which
    the collector is on its first tick after a deploy or a lost state file. With
    one, the remembered reading absorbs a gap of any length (CannObserv/broker#45):
    `test_a_remembered_reading_outlasts_a_gap_until_the_gap_trims_out`.
    """
    check = _check_for(CONTENT_FETCH_POLICY)
    assert LWW_WARN_LAST_ENTRY_AGE_SECONDS == 3 * LWW_REPUBLISH_PERIOD_SECONDS
    # the cap the floor puts in force, with one macro node of overshoot above it
    length = set_size * LWW_RETAINED_FULL_SETS + 11
    assert evaluate_stream(check, length=length, now_ms=_NOW_MS, **_spanning(10)) == []
    assert evaluate_stream(check, length=length, now_ms=_NOW_MS, **_spanning(11)) == []
    findings = evaluate_stream(check, length=length, now_ms=_NOW_MS, **_spanning(12))
    assert [f.check for f in findings] == ["stream-length"]


# --- a window that is not uniform (CannObserv/broker#45, #51) ---
#
# The span reading has two unknowns - the set size and the republishes per
# period - and one equation. Each case below is one way the window stops being
# `retained_full_sets` sets of one size, one period apart.


def _lww_floor() -> FullSetFloor:
    floor = _check_for(CONTENT_FETCH_POLICY).full_set_floor
    assert floor is not None
    return floor


def test_a_trimmed_window_narrower_than_the_floor_keeps_is_refused() -> None:
    """Republishing twice a period, a 100-entry set capped at 1,000 fits in five
    periods, so the span reads 200 and the threshold 2,200 - twice the cap in
    force, in the direction that goes quiet (CannObserv/broker#51).

    A trimmed stream is at its cap, and at one republish a period a floor of ten
    full sets cannot be held in fewer than nine periods. So the reading is
    refused and, from the second such tick in a row, the mirrored default
    governs and the finding says which of the two causes it cannot tell apart.
    The first is withheld: a set that shrinks past a whole republish cuts the
    stream narrow for exactly one tick.
    """
    check = _check_for(CONTENT_FETCH_POLICY)
    first = read_set_size(_lww_floor(), length=1_000, entries_added=50_000, **_spanning(5))
    assert first.set_size is None
    assert first.narrow_periods == 5
    assert first.withheld
    assert (
        evaluate_stream(check, length=1_000, now_ms=_NOW_MS, set_reading=first, **_spanning(5))
        == []
    )

    second = read_set_size(
        _lww_floor(),
        length=1_000,
        entries_added=51_000,
        baseline=first.carry,
        **_spanning(5),
    )
    assert not second.withheld
    (finding,) = evaluate_stream(
        check, length=1_000, now_ms=_NOW_MS, set_reading=second, **_spanning(5)
    )
    assert finding.check == "stream-length"
    assert f"exceeds {with_margin(LWW_PRODUCER_MAXLEN)}" in finding.message
    assert "more often than every 300s" in finding.message
    assert "spans 5 republish periods" in finding.message
    assert "CannObserv/broker#51" in finding.message


def test_on_a_narrow_window_the_length_vouches_for_the_set_since_last_tick() -> None:
    """At its cap a stream holds `retained_full_sets` sets, so the length is a
    second equation there. A set that just shrank to 62 has ten of itself in a
    631-entry stream and stands; a 100-entry set republished twice a period
    reads 200 since the last tick, and ten of those do not fit in 1,000."""
    floor = _lww_floor()
    shrank = read_set_size(
        floor,
        length=631,
        entries_added=20_124,
        baseline=SetBaseline(entries_added=20_000, last_entry_ms=_NOW_MS - 2 * _PERIOD_MS),
        **_spanning(3),
    )
    assert (shrank.set_size, shrank.source, shrank.narrow_periods) == (62, "since-last-tick", 3)
    faster = read_set_size(
        floor,
        length=1_000,
        entries_added=20_400,
        baseline=SetBaseline(entries_added=20_000, last_entry_ms=_NOW_MS - 2 * _PERIOD_MS),
        **_spanning(5),
    )
    assert faster.set_size is None


def test_a_window_still_filling_is_not_refused() -> None:
    """The same narrow span on a stream nothing has trimmed yet is a stream
    filling towards its cap - a new stream, or one whose set just grew - and
    there the span reading is right. `entries-added` equal to the length is what
    says so, out of the same reply."""
    reading = read_set_size(_lww_floor(), length=500, entries_added=500, **_spanning(4))
    assert reading.narrow_periods is None
    assert reading.set_size == 125
    assert reading.source == "span"


def test_the_one_republish_branch_is_refused_once_trimmed() -> None:
    """The sharpest row of #51's table: ten republishes inside one period read
    as one set ten times too large. A window narrower than a period holds a
    whole republish only on a stream that is not yet at its cap."""
    reading = read_set_size(
        _lww_floor(),
        length=700,
        entries_added=7_000,
        first_entry_ms=_NOW_MS - 1_000,
        last_entry_ms=_NOW_MS,
    )
    assert reading.set_size is None
    assert reading.narrow_periods == 0


def test_a_healthy_trimmed_window_is_not_narrow() -> None:
    """Ten whole sets and no fragment span nine periods, the fencepost, and that
    is the narrowest a correctly floored cap can leave: `MAXLEN ~` never trims
    below the cap."""
    reading = read_set_size(_lww_floor(), length=620, entries_added=6_200, **_spanning(9))
    assert reading.narrow_periods is None
    assert reading.set_size == 69


def test_a_remembered_reading_outlasts_a_gap_until_the_gap_trims_out() -> None:
    """Two missed republishes read a 62-entry set as 53 and the single-reply
    threshold goes under the stream (CannObserv/broker#45). The reading taken
    before the gap entered the window is carried, anchored to that window's
    newest entry, and believed while the entry is still retained - which is
    exactly while the gap is inside the window, so no staleness constant."""
    check = _check_for(CONTENT_FETCH_POLICY)
    anchor = _NOW_MS - 5 * _PERIOD_MS
    baseline = SetBaseline(remembered=RememberedSet(set_size=64, anchor_ms=anchor))
    reading = read_set_size(
        _lww_floor(), length=631, entries_added=9_000, baseline=baseline, **_spanning(12)
    )
    assert reading.set_size == 64
    assert reading.source == "remembered"
    assert (
        evaluate_stream(check, length=631, now_ms=_NOW_MS, set_reading=reading, **_spanning(12))
        == []
    )
    # not refreshed by a lower reading: the anchor stays where the gap-free window ended
    assert reading.carry.remembered == RememberedSet(set_size=64, anchor_ms=anchor)

    trimmed_past = read_set_size(
        _lww_floor(),
        length=631,
        entries_added=9_000,
        baseline=baseline,
        first_entry_ms=anchor + 1,
        last_entry_ms=anchor + 1 + 10 * _PERIOD_MS,
    )
    assert trimmed_past.source == "span"


def test_a_remembered_reading_is_dropped_for_a_window_that_no_longer_holds_it() -> None:
    """A restore from an older snapshot puts the anchor *after* the newest entry;
    a recreated stream puts it before the oldest. Either way the window it
    described is gone."""
    baseline = SetBaseline(remembered=RememberedSet(set_size=900, anchor_ms=_NOW_MS + 1))
    reading = read_set_size(
        _lww_floor(), length=631, entries_added=9_000, baseline=baseline, **_spanning(10)
    )
    assert reading.source == "span"
    assert reading.carry.remembered == RememberedSet(set_size=64, anchor_ms=_NOW_MS)


def test_the_set_since_last_tick_reads_a_step_up_at_its_new_size() -> None:
    """A set that triples in one republish leaves the window averaging old and
    new, and the span reads it low for most of an hour. What arrived between two
    ticks is the set as it is *now*: `entries-added` and the newest id come out
    of one reply each time, so the difference counts exactly the entries after
    the last tick's newest one."""
    floor = _lww_floor()
    baseline = SetBaseline(entries_added=10_000, last_entry_ms=_NOW_MS - 2 * _PERIOD_MS)
    reading = read_set_size(
        floor, length=620 + 2 * 186, entries_added=10_372, baseline=baseline, **_spanning(12)
    )
    assert reading.set_size == 186
    assert reading.source == "since-last-tick"


def test_the_set_since_last_tick_declines_what_it_cannot_divide() -> None:
    """No republish period between the two newest entries, a counter that went
    backwards (a recreated stream), or nothing added: no reading, rather than a
    guess."""
    floor = _lww_floor()
    for baseline in (
        SetBaseline(entries_added=9_000, last_entry_ms=_NOW_MS - 1_000),
        SetBaseline(entries_added=99_000, last_entry_ms=_NOW_MS - 2 * _PERIOD_MS),
        SetBaseline(entries_added=10_000, last_entry_ms=_NOW_MS - 2 * _PERIOD_MS),
    ):
        reading = read_set_size(
            floor, length=631, entries_added=10_000, baseline=baseline, **_spanning(10)
        )
        assert reading.source == "span"


def test_the_carried_baseline_round_trips_through_the_state_file() -> None:
    """Flat `@`-namespaced int keys, the convention `@entries-added/<topic>`
    set, and the entries-added key *is* that one: one counter, one spelling."""
    carry = SetBaseline(
        entries_added=10_372,
        last_entry_ms=_NOW_MS,
        remembered=RememberedSet(set_size=64, anchor_ms=_NOW_MS - 1),
        narrow_ticks=1,
    )
    state = carry.to_state(INFO_WATCH_STATUS)
    assert all(k.startswith("@") and isinstance(v, int) for k, v in state.items())
    assert state[CONTINUITY_ENTRIES_KEY.format(topic=INFO_WATCH_STATUS)] == 10_372
    assert SetBaseline.from_state(INFO_WATCH_STATUS, state) == carry
    assert SetBaseline.from_state(INFO_WATCH_STATUS, {}) == SetBaseline()


# A replay of the producer against a model of `MAXLEN ~`, ticked the way the
# timer ticks, with the state carried between ticks the way the collector
# carries it. The tables in docs/LWW-CAP.md, "A window that is not uniform",
# are this simulation's output, so the claims there have an artifact.

# Entries per macro node, and so the most `MAXLEN ~` overshoots a cap by. The
# 100-entry default never binds here: the 4096-byte one does, and on 2026-09-24
# the live node held content.fetch-policy at 506 entries in 39 nodes and
# info.watch-status at 500 in 63 (XINFO STREAM's radix-tree-keys) - 13 and 8.
# What the readings need is a node smaller than one set, so the overshoot stays
# inside the 10% margin; every set the floor governs is over 50.
_NODE_ENTRIES = 13
_TICK_MS = 600_000  # broker-bus-health.timer's OnUnitActiveSec
_TICK_OFFSET_MS = 137_000  # off the cron's phase, so a tick never lands mid-burst


class _SimStream:
    """Whole macro nodes are the only unit `MAXLEN ~` removes, and it removes
    one only while what is left still holds the cap."""

    def __init__(self) -> None:
        self.nodes: deque[list[int]] = deque()
        self.length = 0
        self.added = 0

    def xadd(self, ms: int, maxlen: int | None) -> None:
        if not self.nodes or len(self.nodes[-1]) >= _NODE_ENTRIES:
            self.nodes.append([])
        self.nodes[-1].append(ms)
        self.length += 1
        self.added += 1
        while maxlen is not None and len(self.nodes) > 1:
            if self.length - len(self.nodes[0]) < maxlen:
                break
            self.length -= len(self.nodes.popleft())


def _replay(
    republishes: list[tuple[int, int, bool]],
    *,
    until_ms: int,
    history: bool = True,
    offset_ms: int = _TICK_OFFSET_MS,
) -> list[tuple[int, list[str]]]:
    """``(at_ms, set_size, capped)`` per republish -> ``(tick_ms, findings)`` per
    tick, for ticks after the first hour (the stream is still filling before).

    ``history=False`` is the span alone, CannObserv/broker#44 as it landed: the
    baseline the tables' *before* columns are measured against."""
    check = _check_for(CONTENT_FETCH_POLICY)
    floor = _lww_floor()
    stream = _SimStream()
    events = iter(sorted(republishes))
    pending = next(events, None)
    state: dict[str, int] = {}
    out: list[tuple[int, list[str]]] = []
    tick = offset_ms
    while tick <= until_ms:
        while pending is not None and pending[0] <= tick:
            at, size, capped = pending
            maxlen = max(floor.default_maxlen, size * floor.retained_full_sets)
            for i in range(size):
                stream.xadd(at + i, maxlen if capped else None)
            pending = next(events, None)
        first, last = stream.nodes[0][0], stream.nodes[-1][-1]
        reading = read_set_size(
            floor,
            length=stream.length,
            entries_added=stream.added,
            first_entry_ms=first,
            last_entry_ms=last,
            baseline=SetBaseline.from_state(check.topic, state),
        )
        findings = evaluate_stream(
            check,
            length=stream.length,
            last_entry_ms=last,
            first_entry_ms=first,
            now_ms=tick,
            set_reading=reading if history else None,
        )
        state = reading.carry.to_state(check.topic)
        if tick > 12 * _PERIOD_MS:
            out.append((tick, [f"{f.check}: {f.message}" for f in findings]))
        tick += _TICK_MS
    return out


def _cron(
    size: int, *, start_ms: int = 0, end_ms: int, every_ms: int = _PERIOD_MS, capped: bool = True
) -> list[tuple[int, int, bool]]:
    return [(t, size, capped) for t in range(start_ms, end_ms, every_ms)]


def _length_findings(ticks: list[tuple[int, list[str]]]) -> list[str]:
    return [f for _, fs in ticks for f in fs if f.startswith("stream-length")]


_DAY_MS = 24 * 3600 * 1000


@pytest.mark.parametrize("set_size", [62, 100, 200, 1000])
def test_replay_a_steady_set_is_silent(set_size: int) -> None:
    assert _length_findings(_replay(_cron(set_size, end_ms=_DAY_MS), until_ms=_DAY_MS)) == []


@pytest.mark.parametrize("set_size", [62, 1000])
@pytest.mark.parametrize("missed", [1, 2, 3, 6, 24])
def test_replay_a_gap_of_any_length_is_absorbed(set_size: int, missed: int) -> None:
    """CannObserv/broker#45's first table: two missed republishes warned with
    nothing naming the cause, and an outage past the age threshold warned for
    the hour after it ended. Now neither does; `stream-age` alone reports the
    outage while it lasts."""
    gap_start = 30 * _PERIOD_MS
    schedule = [
        r
        for r in _cron(set_size, end_ms=_DAY_MS)
        if not gap_start <= r[0] < gap_start + missed * _PERIOD_MS
    ]
    assert _length_findings(_replay(schedule, until_ms=_DAY_MS)) == []


@pytest.mark.parametrize(
    "before, after", [(62, 68), (62, 78), (62, 93), (62, 124), (62, 186), (62, 620)]
)
def test_replay_a_set_that_steps_up_is_absorbed(before: int, after: int) -> None:
    """#45's second table: 1.5x warned for four periods, 3x for seven. The set
    read since the last tick is the new size from the first tick whose pair
    lies wholly after the step."""
    step = 30 * _PERIOD_MS
    schedule = _cron(before, end_ms=step) + _cron(after, start_ms=step, end_ms=_DAY_MS)
    assert _length_findings(_replay(schedule, until_ms=_DAY_MS)) == []


@pytest.mark.parametrize("before, after", [(620, 62), (186, 62), (124, 62)])
def test_replay_a_set_that_steps_down_is_absorbed(before: int, after: int) -> None:
    """A shrink leaves the window briefly narrower than ten sets of the new
    size - the #51 signature - and the reading remembered from before it covers
    the window until the old sets trim out."""
    step = 30 * _PERIOD_MS
    schedule = _cron(before, end_ms=step) + _cron(after, start_ms=step, end_ms=_DAY_MS)
    assert _length_findings(_replay(schedule, until_ms=_DAY_MS)) == []


@pytest.mark.parametrize("set_size", [62, 1000])
def test_replay_a_cap_that_stops_being_applied_is_reported_within_the_hour(set_size: int) -> None:
    """The failure all of this exists to report, and none of the readings added
    for #45 may report it later than the span alone did - each can only raise
    the threshold, so this is the property to pin rather than to assume."""
    broken = 30 * _PERIOD_MS
    schedule = _cron(set_size, end_ms=broken) + _cron(
        set_size, start_ms=broken, end_ms=_DAY_MS, capped=False
    )

    def first_finding(ticks: list[tuple[int, list[str]]]) -> int:
        return next(t for t, fs in ticks if any(f.startswith("stream-length") for f in fs))

    ticks = _replay(schedule, until_ms=_DAY_MS)
    first = first_finding(ticks)
    assert first == first_finding(_replay(schedule, until_ms=_DAY_MS, history=False))
    assert first - broken <= 3 * _PERIOD_MS
    assert all(any(f.startswith("stream-length") for f in fs) for t, fs in ticks if t >= first)


@pytest.mark.parametrize("before", [124, 186, 310, 558])
def test_replay_a_cap_lost_just_after_a_shrink_is_not_reported_later(before: int) -> None:
    """The case a remembered reading could make worse: it outlives its window
    only while its anchor is retained, and a broken cap retains everything. What
    stops it holding the old, larger set is the refresh on every window no wider
    than `retained_full_sets` periods, which the window reaches as it settles
    after the cut - so the remembered reading is never more than the span
    alone, and at 9x the narrow refusal reports it outright."""
    shrink, broken = 30 * _PERIOD_MS, 32 * _PERIOD_MS
    schedule = (
        _cron(before, end_ms=shrink)
        + _cron(62, start_ms=shrink, end_ms=broken)
        + _cron(62, start_ms=broken, end_ms=_DAY_MS, capped=False)
    )

    def first_finding(ticks: list[tuple[int, list[str]]]) -> int:
        return next(
            t for t, fs in ticks if t >= broken and any(f.startswith("stream-length") for f in fs)
        )

    assert first_finding(_replay(schedule, until_ms=_DAY_MS)) <= first_finding(
        _replay(schedule, until_ms=_DAY_MS, history=False)
    )


@pytest.mark.parametrize("into_burst_ms", [1, 300, 500, 999])
@pytest.mark.parametrize(
    "schedule",
    [
        _cron(1000, end_ms=_DAY_MS),
        [r for r in _cron(1000, end_ms=_DAY_MS) if not 30 * _PERIOD_MS <= r[0] < 32 * _PERIOD_MS],
        _cron(500, end_ms=30 * _PERIOD_MS) + _cron(1000, start_ms=30 * _PERIOD_MS, end_ms=_DAY_MS),
        _cron(2000, end_ms=30 * _PERIOD_MS) + _cron(1000, start_ms=30 * _PERIOD_MS, end_ms=_DAY_MS),
    ],
    ids=["steady", "gap-of-2", "steps-up-2x", "shrinks-2x"],
)
def test_replay_a_tick_that_lands_mid_burst_is_absorbed(
    schedule: list[tuple[int, int, bool]], into_burst_ms: int
) -> None:
    """Every other replay ticks off the cron's phase. A 1,000-entry republish
    takes a second in the model, and a tick inside it reads a partial set -
    the one place the since-last-tick reading is documented as reading high,
    and the span as reading a fragment it did not expect."""
    ticks = _replay(schedule, until_ms=_DAY_MS, offset_ms=2 * _PERIOD_MS + into_burst_ms)
    assert _length_findings(ticks) == []


@pytest.mark.parametrize("per_period", [2, 3, 5, 10])
def test_replay_republishing_more_often_than_the_period_is_named_not_absorbed(
    per_period: int,
) -> None:
    """CannObserv/broker#51: at `R` republishes a period the span read `R` times
    the set and the threshold went quiet by the same factor. Now the window is
    refused once trimmed, the reading remembered from before the change carries
    it until its anchor trims out, and from then on the length finding stands
    and names the cause - a mirror that stopped holding, reported the loud
    way."""
    change = 30 * _PERIOD_MS
    schedule = _cron(100, end_ms=change) + _cron(
        100, start_ms=change, end_ms=_DAY_MS, every_ms=_PERIOD_MS // per_period
    )
    ticks = _replay(schedule, until_ms=_DAY_MS)
    settled = [fs for t, fs in ticks if t > change + LWW_RETAINED_FULL_SETS * _PERIOD_MS]
    assert settled
    assert all(
        any(f.startswith("stream-length") and "more often than every 300s" in f for f in fs)
        for fs in settled
    )


# Two writers on one LWW stream: content.fetch-policy's F1 window
# (CannObserv/broker#93 until #95), and since then a producer publishing twice.
# docs/LWW-CAP.md, "Two writers on one stream", is this replay's output.
_DUAL_RUN_FROM = 30 * _PERIOD_MS


def _dual_run(watcher_set: int, archiver_set: int) -> list[tuple[int, list[str]]]:
    """Each writer on its own `*/5`, the second a minute behind the first, both
    writing from `_DUAL_RUN_FROM` - the D8 failure, which the ACL refuses to
    Watcher since #95 but not to a second copy of Archiver's producer."""
    schedule = _cron(watcher_set, end_ms=_DAY_MS) + _cron(
        archiver_set, start_ms=_DUAL_RUN_FROM + 60_000, end_ms=_DAY_MS
    )
    return [(t, fs) for t, fs in _replay(schedule, until_ms=_DAY_MS) if t > _DUAL_RUN_FROM]


@pytest.mark.parametrize(("watcher_set", "archiver_set"), [(3, 4), (4, 4), (30, 30)])
def test_replay_two_producers_below_the_floor_are_silent(watcher_set, archiver_set) -> None:
    """Below the floor each producer caps at its own `MAXLEN ~500`, and the
    threshold never falls under 550, so the length cannot breach - whatever
    the summed set read off the stream does to the threshold, it only raises
    it. At today's sizes dual-run is invisible to this probe."""
    after = _dual_run(watcher_set, archiver_set)
    assert after
    assert not [f for _, fs in after for f in fs if f.startswith("stream-length")]


@pytest.mark.parametrize("each", [60, 100])
def test_replay_two_producers_above_the_floor_are_named(each: int) -> None:
    """Once each set is big enough for its floor to govern, the stream sits at a
    cap with too few periods in it for ten summed sets, the window is refused,
    and the mirrored default governs: a standing finding from 8.5 periods,
    naming a faster republish or a producer publishing twice - the `R > 1` path."""
    ticks = _dual_run(each, each)
    flagged = [
        t
        for t, fs in ticks
        if any(f.startswith("stream-length") and "more often than every 300s" in f for f in fs)
    ]
    assert flagged
    assert (flagged[0] - _DUAL_RUN_FROM) / _PERIOD_MS == pytest.approx(8.5, abs=0.5)
    # One producer holds +xadd since #95, so the suspect is it, running twice.
    assert all(
        "or a producer is publishing it twice" in f
        for _, fs in ticks
        for f in fs
        if f.startswith("stream-length")
    )
    assert flagged == [t for t, _ in ticks if t >= flagged[0]], "the finding does not stand"


def test_a_floor_must_agree_with_the_row_it_sits_on() -> None:
    """The mirrored cap would otherwise have two spellings on one row - the
    `warn_length` the length check uses and the `default_maxlen` the floor
    compares against - and nothing would notice them diverging.

    A never-trimmed row carrying a floor is refused by the same guard: a stream
    nothing caps has no cap for a floor to raise.
    """
    # deliberately not the LWW numbers: what is under test is the guard, and
    # test_the_floor_constants_mirror_watchers already owns the real values
    floor = FullSetFloor(default_maxlen=123, retained_full_sets=7, republish_period_seconds=60.0)
    with pytest.raises(ValueError, match="full-set floor"):
        StreamCheck(topic="t", warn_length=999, full_set_floor=floor)
    with pytest.raises(ValueError, match="full-set floor"):
        StreamCheck(topic="t", full_set_floor=floor)
    with pytest.raises(ValueError, match="never trimmed"):
        StreamCheck(
            topic="t", warn_length=with_margin(123), never_trimmed=True, full_set_floor=floor
        )


def test_a_floor_refuses_a_period_it_cannot_divide_by() -> None:
    """`republished_set_size` divides by the period, so a zero is a crash in a
    WARN-only probe - caught at import, where the module's other invariants are."""
    with pytest.raises(ValueError, match="positive republish period"):
        FullSetFloor(default_maxlen=500, retained_full_sets=10, republish_period_seconds=0)
    with pytest.raises(ValueError, match="positive republish period"):
        FullSetFloor(default_maxlen=500, retained_full_sets=0, republish_period_seconds=300.0)


def test_both_lww_floors_are_built_from_the_three_mirrors() -> None:
    """One floor serves both streams while their owners hold the same numbers
    (docs/BUS-HEALTH.md, "Mirrored constants"; CannObserv/broker#94)."""
    for topic in (CONTENT_FETCH_POLICY, INFO_WATCH_STATUS):
        floor = _check_for(topic).full_set_floor
        assert floor is not None
        assert floor.default_maxlen == LWW_PRODUCER_MAXLEN
        assert floor.retained_full_sets == LWW_RETAINED_FULL_SETS
        assert floor.republish_period_seconds == LWW_REPUBLISH_PERIOD_SECONDS


def test_the_lww_mirrors_name_archiver_alone_on_content_fetch_policy() -> None:
    """`content.fetch-policy`'s producer moved from Watcher to Archiver at F1,
    and Watcher's code and grant are gone (CannObserv/watcher#374,
    CannObserv/broker#95), so each of the three numbers cites Archiver alone for
    it (CannObserv/broker#135). `info.watch-status` stays Watcher's. Under the
    names archiver's and watcher's docstrings point at (CannObserv/broker#94)."""
    archiver_module = "(``src/core/changes/fetch_policy_snapshot.py``)"
    archivers = {
        "LWW_PRODUCER_MAXLEN": (
            "``DEFAULT_FETCH_POLICY_STREAM_MAXLEN``",
            "``ARCHIVER_FETCH_POLICY_STREAM_MAXLEN``",
        ),
        "LWW_RETAINED_FULL_SETS": ("``RETAINED_FULL_SETS``", "Archiver's has none"),
        "LWW_REPUBLISH_PERIOD_SECONDS": ("``REPUBLISH_PERIOD_SECONDS``", "Archiver's has none"),
    }
    for name, (constant, mover) in archivers.items():
        docstring = " ".join(_constant_docstring(name).split())
        assert f"``content.fetch-policy``: Archiver's {constant} {archiver_module}" in docstring, (
            name
        )
        assert mover in docstring, name
        assert "``info.watch-status``: Watcher's" in docstring, name
        assert "until CannObserv/watcher#374" not in docstring, name
    # Watcher's fetch-policy paths and mover, removed by watcher#374 part 2.
    for gone in (
        "WATCHER_FETCH_POLICY_STREAM_MAXLEN",
        "src/workers/fetch_policy.py",
        "src/core/fetch_policy.py",
        "Watcher's fetch-policy cron",
    ):
        assert gone not in Path(bus_health.__file__).read_text(), gone
    source = _as_prose(Path(bus_health.__file__).read_text())
    assert "watcher gives them one rule" not in source
    assert "If either owner moves one, the floor splits per stream" in source
    doc = (Path(__file__).resolve().parents[1] / "docs" / "BUS-HEALTH.md").read_text()
    assert "`ARCHIVER_FETCH_POLICY_STREAM_MAXLEN`" in doc


def test_trimmed_stream_names_the_broken_cap() -> None:
    check = _check_for(INFO_CHANGES)
    (finding,) = evaluate_stream(check, length=check.warn_length + 1, last_entry_ms=None, now_ms=0)
    assert "retention cap for this stream is not being applied" in finding.message


# --- collectors against fakeredis ---


async def test_collect_reports_stale_lww_stream(fake_redis) -> None:
    """An entry older than the age threshold on a groupless LWW stream warns."""
    await fake_redis.xadd(CONTENT_FETCH_POLICY, {"k": "v"}, id="1000-0")
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert any(f.check == "stream-age" and f.subject == CONTENT_FETCH_POLICY for f in findings)


async def test_collect_reads_the_full_set_floor_off_the_stream(fake_redis) -> None:
    """The collector has to hand `evaluate_stream` the *first* entry as well.

    Without it every tick falls back to the mirrored default, and a set past 50
    entries is the standing false WARN CannObserv/broker#44 is about - so this
    pins the wiring, not just the arithmetic.
    """
    now_ms = int(time.time() * 1000)
    first_ms = now_ms - 10 * int(LWW_REPUBLISH_PERIOD_SECONDS * 1000)
    step = (now_ms - first_ms) // 630
    for i in range(631):
        await fake_redis.xadd(CONTENT_FETCH_POLICY, {"k": "v"}, id=f"{first_ms + i * step}-0")
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert [f for f in findings if f.subject == CONTENT_FETCH_POLICY] == []


async def test_collect_carries_the_set_reading_between_ticks(fake_redis) -> None:
    """The half of CannObserv/broker#45 that lives in the collector: the
    baseline goes into the state file and comes back out of it.

    Two missed republishes of a 62-entry set, trimmed: alone, the span reads 53
    and the tick warns. Carrying a reading anchored inside the window - the one
    the tick before the gap would have written - it does not.
    """
    now_ms = int(time.time() * 1000)
    first_ms = now_ms - 12 * _PERIOD_MS
    step = (now_ms - first_ms) // 630
    for i in range(631):
        await fake_redis.xadd(CONTENT_FETCH_POLICY, {"k": "v"}, id=f"{first_ms + i * step}-0")
    await fake_redis.xadd(CONTENT_FETCH_POLICY, {"k": "v"}, id=f"{now_ms + 1}-0")
    await fake_redis.xtrim(CONTENT_FETCH_POLICY, maxlen=631, approximate=False)

    alone, state = await collect_broker_findings(fake_redis, previous_state={})
    assert [f.check for f in alone if f.subject == CONTENT_FETCH_POLICY] == ["stream-length"]
    carried = SetBaseline.from_state(CONTENT_FETCH_POLICY, state)
    assert carried.last_entry_ms == now_ms + 1
    assert carried.remembered is not None  # nothing carried, so this span is what is kept

    anchor = SetBaseline(remembered=RememberedSet(set_size=64, anchor_ms=now_ms - _PERIOD_MS))
    findings, _ = await collect_broker_findings(
        fake_redis, previous_state=anchor.to_state(CONTENT_FETCH_POLICY)
    )
    assert [f for f in findings if f.subject == CONTENT_FETCH_POLICY] == []


async def test_collect_reports_nonempty_dlq(fake_redis) -> None:
    """Resting state is depth 0 on every *.dlq key (CannObserv/archiver#162)."""
    await fake_redis.xadd("content.revisions.dlq", {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert any(f.check == "dlq" and f.subject == "content.revisions.dlq" for f in findings)


async def test_collect_missing_group_is_a_finding(fake_redis) -> None:
    """A consumer group that should exist but does not is silent, so the probe
    must say it - without guessing why. A consumer that never ran is one of
    three causes (docs/BUS-HEALTH.md), and a message asserting it would send
    whoever reads the alert after a wipe to the consumer's deployment instead of
    to the group that was lost with its stream.

    An empty stream of groups rules out exactly one of the three - a consumer
    reading under another name (broker#29) - so the message names the other two
    and says the stream carries none.
    """
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [
        f for f in findings if f.check == "group-missing" and f.subject == CONTENT_REVISIONS
    ]
    assert "never provisioned" not in finding.message, finding.message
    assert "recreated" in finding.message, finding.message
    assert "NO consumer group exists" in finding.message, finding.message


async def test_a_missing_group_names_the_groups_that_are_there_instead(fake_redis) -> None:
    """broker#29: the evidence the old finding had to hedge about.

    "The consumer runs its group under a name other than the one ``group_name()``
    derives" is the one cause no other check reports - the consumer looks healthy
    to itself, and its real group is probed by nobody. Reading the group list
    rather than asking ``XPENDING`` about one name means the finding can print
    what IS on the stream, which is that cause's whole evidence.
    """
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.content.revisions", id="0")

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [
        f for f in findings if f.check == "group-missing" and f.subject == CONTENT_REVISIONS
    ]
    assert "archiver.content.revisions" in finding.message, finding.message
    assert "NO consumer group exists" not in finding.message, finding.message


async def test_the_group_list_is_evidence_and_not_an_inference(fake_redis) -> None:
    """CR 1. A stream carrying one group per consuming service has other names
    on it by design, so the list must not be read as a rename.

    `content.blobs` broadcasts (docs/STREAMS.md), and there a group beside the
    missing one is ordinary rather than suspicious - while "the consumer never
    created its group" is the likeliest cause precisely when other consumers are
    present, which is the cause the first wording of this branch dropped. Three
    causes, and the reply narrows them without picking one: the names are the
    evidence, the inference is the reader's.
    """
    await fake_redis.xadd("content.blobs", {"k": "v"})
    await fake_redis.xgroup_create("content.blobs", "somewhere.blobs", id="0")

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [
        f for f in findings if f.check == "group-missing" and f.subject == "content.blobs"
    ]
    assert "somewhere.blobs" in finding.message, finding.message
    assert "never created" in finding.message, finding.message
    assert "per consuming service" in finding.message, finding.message


async def test_the_group_is_read_once_per_stream(fake_redis) -> None:
    """broker#29. Position and pending come out of one reply, not two.

    ``XINFO GROUPS`` has always carried ``pending``, so the ``XPENDING`` that
    used to precede it read the same group a round trip later - the shape
    broker#13 took out of the DLQ scan, where two reads an ``XADD`` can land
    between are not one observation. Asserted as "``XPENDING`` is not issued
    at all" rather than as a call count, because the cost is only half of it:
    the two halves of the group's state now cannot disagree.
    """

    class _CountingGroupReads(_DelegatingClient):
        def __init__(self, delegate):
            super().__init__(delegate)
            self.group_reads = 0

        async def xinfo_groups(self, topic, *a, **kw):
            self.group_reads += 1
            return await self._delegate.xinfo_groups(topic, *a, **kw)

        async def xpending(self, *a, **kw):
            raise AssertionError("XPENDING is the round trip broker#29 removed")

    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    client = _CountingGroupReads(fake_redis)

    findings, pending = await collect_broker_findings(client, previous_state={})

    # One read for the one grouped stream that exists here; the other four are
    # absent, and an absent stream is dormancy, not a group to check.
    assert client.group_reads == 1
    assert pending[f"{CONTENT_REVISIONS}/archiver.revisions"] == 0
    assert not any(f.check == "group-missing" and f.subject == CONTENT_REVISIONS for f in findings)


async def test_collect_pending_carries_state_between_ticks(fake_redis) -> None:
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    await fake_redis.xreadgroup(
        "archiver.revisions", "c1", {CONTENT_REVISIONS: ">"}, count=10
    )  # deliver without ack -> pending=1

    findings, pending = await collect_broker_findings(fake_redis, previous_state={})
    key = f"{CONTENT_REVISIONS}/archiver.revisions"
    assert pending[key] == 1
    assert not any(f.check == "pending" for f in findings)  # first tick: grace

    findings, _ = await collect_broker_findings(fake_redis, previous_state=pending)
    assert any(f.check == "pending" for f in findings)  # second tick: warn


async def test_collect_warns_when_a_group_stopped_reading(fake_redis) -> None:
    """The 2026-09-16 state, reproduced: a group that exists, has a stream with
    entries, and never calls XREADGROUP.

    Every other signal reads healthy here - nothing was delivered, so pending
    is 0 - which is why this is the check the event asked for.
    """
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [f for f in findings if f.check == "group-undelivered"]
    assert finding.subject == f"{CONTENT_REVISIONS}/archiver.revisions"
    assert "stopped READING" in finding.message
    assert not any(f.check == "pending" for f in findings)


async def test_collect_words_the_finding_by_the_pending_count_it_already_read(fake_redis) -> None:
    """One entry delivered and never acked, a stale one behind it never offered.

    The pending count rides the same ``XINFO GROUPS`` row as the position
    (CannObserv/broker#29), so telling a held delivery from a stopped reader
    costs no read (CannObserv/broker#30).
    """
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="2000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    await fake_redis.xreadgroup("archiver.revisions", "c1", {CONTENT_REVISIONS: ">"}, count=1)

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [f for f in findings if f.check == "group-undelivered"]
    assert "Pending is 1 - delivered and not acked" in finding.message
    assert "stopped READING" not in finding.message


async def test_collect_says_nothing_once_the_group_has_read(fake_redis) -> None:
    """A read clears it, and nothing about an ack is required: this check is
    about *delivery*, which is the half the pending count starts at."""
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    await fake_redis.xreadgroup("archiver.revisions", "c1", {CONTENT_REVISIONS: ">"}, count=10)

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert not any(f.check.startswith("group-undelivered") for f in findings)


_PROVISIONER_KEY = f"{CONTENT_REVISIONS}/provisioner.revisions"


async def test_a_dormant_group_is_silent_until_first_seen(fake_redis) -> None:
    """Declared ahead of its consumer (CannObserv/broker#78): absent and never
    seen is go-live not yet run, not a fault - while archiver's group, beside
    it on the same stream, is still `group-missing` from the first tick."""
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    missing = [f.message for f in findings if f.check == "group-missing"]
    assert len(missing) == 1 and "'archiver.revisions'" in missing[0], missing
    assert _PROVISIONER_KEY not in state


async def test_a_dormant_group_seen_once_is_missing_every_tick_after(fake_redis) -> None:
    """The first `ensure-group` arms it, through the state file, with no commit:
    once seen, absence is the finding, and the arming survives the finding."""
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="$")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "provisioner.revisions", id="$")
    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert state[_PROVISIONER_KEY] == 0
    assert not [f for f in findings if f.check == "group-missing"]

    await fake_redis.xgroup_destroy(CONTENT_REVISIONS, "provisioner.revisions")
    for _ in range(2):
        findings, state = await collect_broker_findings(fake_redis, previous_state=state)
        (finding,) = [f for f in findings if f.check == "group-missing"]
        assert "'provisioner.revisions' does not exist" in finding.message
        assert "'archiver.revisions'" in finding.message  # the group that IS there
        assert _PROVISIONER_KEY in state


async def test_a_dormant_groups_arming_survives_its_stream_going_missing(fake_redis) -> None:
    """A stream deleted and rewritten without its groups: `stream-reset` the
    tick it vanishes, and then both groups are missing - the dormant one too,
    since it was seen before the deletion."""
    seen = {
        _PROVISIONER_KEY: 0,
        CONTINUITY_ENTRIES_KEY.format(topic=CONTENT_REVISIONS): 5,
    }
    findings, state = await collect_broker_findings(fake_redis, previous_state=seen)
    assert any(f.check == "stream-reset" and f.subject == CONTENT_REVISIONS for f in findings)
    assert state[_PROVISIONER_KEY] == 0

    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    missing = sorted(f.message.split("'")[1] for f in findings if f.check == "group-missing")
    assert missing == ["archiver.revisions", "provisioner.revisions"]


async def test_an_entry_age_group_takes_no_two_tick_finding(fake_redis, monkeypatch) -> None:
    """provisioner holds an entry pending across ticks in normal operation;
    the two-tick rule would fire on it. Its rule is the entry age, read only
    when something is pending. fakeredis's `XINFO STREAM ... FULL` carries no
    pending lists, so the read is stood in for here and exercised on a real server in
    tests/deploy/test_bus_health_group_positions.py."""
    reads: list[str] = []

    async def oldest(_client, topic):
        reads.append(topic)
        return {"provisioner.revisions": bus_health.OldestPending("1000-0", "c", 3)}

    monkeypatch.setattr(bus_health, "_read_oldest_pending", oldest)
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="$")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "provisioner.revisions", id="0")
    await fake_redis.xreadgroup("provisioner.revisions", "c", {CONTENT_REVISIONS: ">"})

    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    checks = {(f.check, f.subject) for f in findings}
    assert ("pending", _PROVISIONER_KEY) not in checks
    assert ("pending-age", _PROVISIONER_KEY) in checks  # entry 1000-0 is decades old
    assert reads == [CONTENT_REVISIONS, CONTENT_REVISIONS]  # once per tick, not per group


async def test_archivers_two_tick_rule_is_unchanged_beside_a_second_group(fake_redis) -> None:
    """The regression net for archiver.revisions: a second group on its
    stream changes nothing about its own finding."""
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "provisioner.revisions", id="$")
    await fake_redis.xreadgroup("archiver.revisions", "c1", {CONTENT_REVISIONS: ">"})

    _, state = await collect_broker_findings(fake_redis, previous_state={})
    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    (finding,) = [f for f in findings if f.check == "pending"]
    assert finding.subject == f"{CONTENT_REVISIONS}/archiver.revisions"
    assert not [f for f in findings if f.check == "pending-age"]


async def test_collect_reports_undelivered_entries_that_were_trimmed_away(fake_redis) -> None:
    """The group is behind and what it is behind by is gone.

    Its own condition, not an age: there is nothing left to date, and the
    entries will never be delivered to anyone. This is the hazard
    ``content.replicate`` is carved out of every trim path for, arriving on a
    stream that is not carved out.
    """
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id="1000-0")
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    await fake_redis.xtrim(CONTENT_REVISIONS, maxlen=0)

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    (finding,) = [f for f in findings if f.check == "group-undelivered-lost"]
    assert finding.subject == f"{CONTENT_REVISIONS}/archiver.revisions"


async def test_collect_fresh_registry_is_healthy(fake_redis) -> None:
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert not any(f.subject == INFO_REGISTRY for f in findings)


async def test_collect_unreachable_broker_is_a_finding() -> None:
    class DownRedis:
        def __getattr__(self, name):
            async def _raise(*a, **kw):
                raise ConnectionError("refused")

            return _raise

    findings, pending = await collect_broker_findings(DownRedis(), previous_state={"x": 1})
    assert [f.check for f in findings] == ["broker"]
    assert pending == {"x": 1}  # state preserved so the grace tick is not reset


async def test_a_dlq_drained_between_ticks_is_reported_although_it_is_empty(
    fake_redis,
) -> None:
    """The blind spot CannObserv/broker#13 exists for.

    Evidence capture runs on the tick that first sees a non-resting queue, and
    the timer is every 10 minutes, so an entry written and deleted inside one
    interval left no dump, no finding and no trace. Depth alone cannot see it -
    the queue is empty at both observations. ``entries-added`` can: it is
    monotonic, it survives XDEL and XTRIM, and this repo already treats it as
    the authority on whether a stream was trimmed or wiped.
    """
    dlq = "content.fetch.dlq"
    for _ in range(3):
        entry = await fake_redis.xadd(dlq, {"k": "v"})
        await fake_redis.xdel(dlq, entry)
    assert await fake_redis.xlen(dlq) == 0

    findings, _ = await collect_broker_findings(
        fake_redis, previous_state={CONTINUITY_ENTRIES_KEY.format(topic=dlq): 1}
    )
    drained = [f for f in findings if f.check == "dlq-unobserved" and f.subject == dlq]
    assert drained, "an emptied queue that grew since the last tick must be reported"
    assert "at least 2" in drained[0].message, drained[0].message


async def test_a_dlq_entry_removed_after_being_seen_is_not_reported(fake_redis) -> None:
    """The ordinary, healthy drain must stay silent, or the check is noise.

    An entry that was present for a tick was captured to the evidence directory
    on that tick, so its later removal loses nothing. The counter was already
    advanced when it was observed, which is exactly why comparing against the
    stored total gets this right without needing to know what was deleted.
    """
    dlq = "content.fetch.dlq"
    entry = await fake_redis.xadd(dlq, {"k": "v"})
    _findings, state = await collect_broker_findings(fake_redis, previous_state={})
    await fake_redis.xdel(dlq, entry)

    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    assert not [f for f in findings if f.check == "dlq-unobserved"]


async def test_the_unobserved_count_is_a_floor_rather_than_a_guess(fake_redis) -> None:
    """Three added, one still present: at least two went unseen, and the finding
    must not claim to know it was exactly two.

    Depth can include entries added *before* the last tick, which were captured
    then, so ``added - before - depth`` is a lower bound on what passed through
    unseen rather than an exact count. Stated as a floor because the alternative
    is a number that is sometimes wrong in the direction of crying wolf.
    """
    dlq = "content.replicate.dlq"
    for _ in range(2):
        entry = await fake_redis.xadd(dlq, {"k": "v"})
        await fake_redis.xdel(dlq, entry)
    await fake_redis.xadd(dlq, {"k": "survivor"})

    findings, _ = await collect_broker_findings(
        fake_redis, previous_state={CONTINUITY_ENTRIES_KEY.format(topic=dlq): 0}
    )
    unobserved = [f for f in findings if f.check == "dlq-unobserved"]
    assert unobserved, "a non-empty queue does not excuse the entries that vanished"
    assert "at least 2" in unobserved[0].message, unobserved[0].message
    # And the depth finding still fires: they are independent facts about the queue.
    assert [f for f in findings if f.check == "dlq" and f.subject == dlq]


async def test_a_first_sighting_of_an_empty_dlq_says_nothing(fake_redis) -> None:
    """No stored total means no baseline, and inventing one would report every
    queue's whole history on the first tick after a deploy."""
    await fake_redis.xadd("content.blobs.dlq", {"k": "v"})
    await fake_redis.xtrim("content.blobs.dlq", maxlen=0)

    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert not [f for f in findings if f.check == "dlq-unobserved"]
    assert state[CONTINUITY_ENTRIES_KEY.format(topic="content.blobs.dlq")] == 1, (
        "but it must record the baseline"
    )


async def test_entries_added_going_backwards_on_a_dlq_is_a_worse_finding(fake_redis) -> None:
    """A counter that fell means the KEY was deleted, not the entries drained.

    ``entries-added`` only resets when the stream itself goes, so this is the
    queue's identity being reset - and any evidence dump still on disk now
    belongs to a stream that no longer exists. Reported apart from the drain
    case because the response is different: the drain is triage, this is
    "something deleted a dead-letter queue".
    """
    dlq = "content.revisions.dlq"
    await fake_redis.xadd(dlq, {"k": "v"})

    findings, _ = await collect_broker_findings(
        fake_redis, previous_state={CONTINUITY_ENTRIES_KEY.format(topic=dlq): 5}
    )
    reset = [f for f in findings if f.check == "stream-reset" and f.subject == dlq]
    assert reset, "entries-added 5 -> 1 is a deleted stream, not a drain"


async def test_a_server_without_entries_added_still_reports_the_depth(fake_redis) -> None:
    """The continuity half is additive, and it must not be able to take the
    load-bearing half with it.

    ``entries-added`` is a Redis 7.0 field and this repo's floor is a
    client-side assertion, not something the probe can assume. Reading it out of
    the same ``XINFO STREAM`` the depth comes from means one failure mode covers
    both, so the field's absence is handled *after* the depth finding and its
    evidence capture, never before.
    """
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    class _NoEntriesAdded(_DelegatingClient):
        async def xinfo_stream(self, topic, *a, **kw):
            info = dict(await self._delegate.xinfo_stream(topic, *a, **kw))
            info.pop("entries-added", None)
            return info

    findings, state = await collect_broker_findings(_NoEntriesAdded(fake_redis), previous_state={})

    assert [f.subject for f in findings if f.check == "dlq"] == ["content.fetch.dlq"]
    assert not [f for f in findings if f.check in {"dlq-unobserved", "stream-reset"}]
    assert CONTINUITY_ENTRIES_KEY.format(topic="content.fetch.dlq") not in state


async def test_a_dlq_key_that_vanished_is_reported_once(fake_redis) -> None:
    """The silent half of the reset case, and the worse one.

    ``entries-added`` cannot report its own stream's deletion, and the
    counter-went-backwards finding needs the queue recreated *before the next
    tick* to have anything to compare - so a queue deleted and left deleted used
    to pass unremarked while its evidence dumps sat on disk claiming to describe
    it. Every legitimate disposal leaves the key: ``XDEL`` per entry since
    broker#12, and the ``XTRIM MAXLEN 0`` it replaced.
    """
    dlq = "content.fetch.dlq"
    await fake_redis.xadd(dlq, {"k": "v"})
    _findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert CONTINUITY_ENTRIES_KEY.format(topic=dlq) in state

    await fake_redis.delete(dlq)  # not a drain - the key itself

    findings, after = await collect_broker_findings(fake_redis, previous_state=state)
    gone = [f for f in findings if f.check == "stream-reset" and f.subject == dlq]
    assert gone, "a dead-letter queue whose key is gone must not be silence"
    assert "replicator" in gone[0].message, gone[0].message

    # Once. The baseline is not carried forward, so the next tick has nothing to
    # compare and a permanently-absent queue does not become a permanent finding.
    assert CONTINUITY_ENTRIES_KEY.format(topic=dlq) not in after
    findings, _ = await collect_broker_findings(fake_redis, previous_state=after)
    assert not [f for f in findings if f.check == "stream-reset"]


async def test_a_queue_that_goes_between_the_scan_and_the_read_keeps_its_baseline(
    fake_redis,
) -> None:
    """The vanished-key finding must survive a ``DEL`` that races the tick.

    ``SCAN`` returns the key and the ``XINFO STREAM`` for it then fails, which
    is what a deletion landing between the two looks like from here. That tick
    cannot judge - the key was in the scan, so the vanished rule declines - so
    the baseline has to be carried forward for the *next* tick to judge with.
    Dropping it there would make exactly the deletion this check exists for
    unreportable, on any tick unlucky enough to straddle it.
    """
    dlq = "content.fetch.dlq"
    await fake_redis.xadd(dlq, {"k": "v"})
    _findings, state = await collect_broker_findings(fake_redis, previous_state={})
    entries_key = CONTINUITY_ENTRIES_KEY.format(topic=dlq)
    assert entries_key in state

    class _ReadRaces(_DelegatingClient):
        async def xinfo_stream(self, topic, *a, **kw):
            if topic == dlq:
                raise ResponseError("ERR no such key")
            return await self._delegate.xinfo_stream(topic, *a, **kw)

    findings, during = await collect_broker_findings(_ReadRaces(fake_redis), previous_state=state)
    assert not [f for f in findings if f.check == "stream-reset"], "the scan still returned it"
    assert during[entries_key] == state[entries_key], "the baseline must survive the race"

    await fake_redis.delete(dlq)
    findings, _ = await collect_broker_findings(fake_redis, previous_state=during)
    assert [f.check for f in findings if f.subject == dlq] == ["stream-reset"]


async def test_a_declared_stream_going_absent_is_not_a_vanished_dlq(fake_redis) -> None:
    """The vanished-key rule is keyed on the ``*.dlq`` suffix, because it rests on
    dead-letter disposal always leaving the key. A fact stream has no such
    guarantee - ``evaluate_stream_continuity`` owns those - so it must not be
    swept up by a prefix match on the shared state key."""
    for _ in range(3):
        await fake_redis.xadd(CONTENT_FETCH, {"k": "v"})
    _findings, state = await collect_broker_findings(fake_redis, previous_state={})

    await fake_redis.delete(CONTENT_FETCH)

    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    reset = [f for f in findings if f.check == "stream-reset"]
    assert not [f for f in reset if "dead-letter" in f.message], (
        "the *.dlq suffix filter is what keeps the DLQ rule off a fact stream"
    )


async def test_a_declared_stream_that_vanished_is_reported(fake_redis) -> None:
    """broker#10's failure mode, on the nine streams that carry the data.

    ``_collect_stream`` returns early when the key does not exist, calling it
    dormancy - true of a stream nothing has written **yet**, and false of one
    that was written and then destroyed. That early return happens before the
    continuity check, before the group check, and before the baselines are
    written, so a ``DEL`` or a ``FLUSHDB`` produced ``finding_count: 0`` and then
    erased the only record that the stream had ever existed. Verified against a
    real server: every subsequent tick was silent too.

    Which is exactly what ``evaluate_stream_continuity`` exists to prevent - it
    was only ever reached while the stream was still there to read a counter
    from. CannObserv/broker#13 closed the identical hole for dead-letter queues
    and left this one open, which is the wrong half to close first: these carry
    the cluster's data.
    """
    await fake_redis.xadd(CONTENT_FETCH, {"k": "v"})
    _findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert state[CONTINUITY_ENTRIES_KEY.format(topic=CONTENT_FETCH)] == 1

    await fake_redis.delete(CONTENT_FETCH)
    findings, after = await collect_broker_findings(fake_redis, previous_state=state)

    vanished = [f for f in findings if f.check == "stream-reset" and f.subject == CONTENT_FETCH]
    assert vanished, "a declared stream that was written and is now absent is not dormancy"
    # Fires once: the baseline is not carried forward, so the next tick has
    # nothing to compare and says nothing further.
    assert CONTINUITY_ENTRIES_KEY.format(topic=CONTENT_FETCH) not in after
    again, _ = await collect_broker_findings(fake_redis, previous_state=after)
    assert not [f for f in again if f.check == "stream-reset"]


async def test_a_stream_nothing_has_written_yet_is_still_dormancy(fake_redis) -> None:
    """The other half, and the reason the early return is there. No baseline
    means the stream was never seen, which on this cluster is an ordinary state -
    ``content.replicate`` sat at zero entries for the whole of broker#7."""
    findings, state = await collect_broker_findings(fake_redis, previous_state={})
    assert not [f for f in findings if f.check == "stream-reset"]
    assert CONTINUITY_ENTRIES_KEY.format(topic=CONTENT_FETCH) not in state


async def test_the_state_file_keeps_pending_and_dlq_totals_apart(fake_redis, tmp_path) -> None:
    """One flat file, and a dead-letter queue's baseline uses the key convention
    the declared streams already use.

    `@entries-added/<topic>` was already there for `evaluate_stream_continuity`;
    the `@` namespaces it away from the pending counters, which are keyed
    `<topic>/<group>`. Adding a second convention for DLQs would have meant two
    spellings of one idea in one file, and this test is what pins that it did
    not happen.
    """
    await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    await fake_redis.xreadgroup("archiver.revisions", "c1", {CONTENT_REVISIONS: ">"}, count=10)
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    state_path = tmp_path / "state.json"
    await bus_health.run_once(fake_redis, state_path=state_path, disk_usage=_healthy_disk)
    stored = json.loads(state_path.read_text())

    assert stored[f"{CONTENT_REVISIONS}/archiver.revisions"] == 1
    assert stored[CONTINUITY_ENTRIES_KEY.format(topic="content.fetch.dlq")] == 1
    assert all(isinstance(v, int) for v in stored.values())


async def test_collect_tolerates_a_non_stream_dlq_key(fake_redis) -> None:
    """A stray non-stream key named *.dlq must not raise
    WRONGTYPE out of the DLQ scan - that would surface as "broker unreachable"
    and discard every other finding on the tick."""
    await fake_redis.set("stray.dlq", "not-a-stream")
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    findings, _ = await collect_broker_findings(fake_redis, previous_state={})

    assert not any(f.check == "broker" for f in findings)
    assert [f.subject for f in findings if f.check == "dlq"] == ["content.fetch.dlq"]


# --- DLQ triage: who owns it, and the evidence that must outlive the entries ---
#
# CannObserv/broker#1 Phase 5 split the old single "drainer" role. Detection,
# evidence capture and escalation are the broker's, because they are mechanical
# and suffix-keyed; triage and the XTRIM belong to whoever can read the payload,
# which is the stream's own consumer. These tests pin both halves.


def _dlq_finding(findings, subject: str):
    return next(f for f in findings if f.check == "dlq" and f.subject == subject)


def test_every_dlq_drainer_is_derived_from_its_topic() -> None:
    """The assignment is per-stream data; the *key* is still computed.

    ``dlq_name`` is co-core's, the same helper the writers use, so the mapping
    cannot drift into naming a queue no service actually writes.
    """
    for key in bus_health.DLQ_DRAINERS:
        topic = key.removesuffix(".dlq")
        assert dlq_name(topic) == key


async def test_dlq_finding_names_its_drainer(fake_redis) -> None:
    """A finding with no addressee is how content.fetch.dlq reached 110
    (CannObserv/archiver#162). The journald line is the only artifact anyone
    sees, so the owner has to be in it."""
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    assert "replicator" in _dlq_finding(findings, "content.fetch.dlq").message


async def test_dlq_with_no_named_drainer_falls_to_the_broker(fake_redis) -> None:
    """The backstop, and the reason the mapping is allowed to be incomplete.

    A ``*.dlq`` key nobody claims is exactly the "DLQ with nobody named"
    failure, and the broker is the only party that can see one - the per-service
    ACL users cannot SCAN the instance. So an unknown queue is reported as
    unassigned rather than skipped.
    """
    await fake_redis.xadd("unknown.topic.dlq", {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state={})
    message = _dlq_finding(findings, "unknown.topic.dlq").message
    assert "no drainer assigned" in message
    assert "backstop" in message


async def test_dlq_evidence_is_captured_before_anyone_can_trim(fake_redis, tmp_path) -> None:
    """Audit, back up, trim, verify - in that order, because reversing it
    destroys the evidence the trim needed justifying with. That first step is
    the one an operator has to remember; here it happens on the tick that first
    sees the depth."""
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"}, id="5-0")
    findings, _ = await collect_broker_findings(
        fake_redis, previous_state={}, evidence_dir=tmp_path
    )

    captured = sorted((tmp_path / "content.fetch.dlq").iterdir())
    assert [p.name for p in captured] == ["5-0.json"]
    # An operator-facing line; "1 entries" reads as a bug in the probe.
    assert "1 entry captured" in _dlq_finding(findings, "content.fetch.dlq").message
    assert json.loads(captured[0].read_text()) == [{"id": "5-0", "fields": {"k": "v"}}]
    assert str(captured[0]) in _dlq_finding(findings, "content.fetch.dlq").message


async def test_dlq_evidence_is_not_recaptured_while_the_queue_is_unchanged(
    fake_redis, tmp_path
) -> None:
    """A DLQ rests non-empty for as long as triage takes. Re-dumping the same
    entries every ten minutes would bury the one dump that matters."""
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"}, id="5-0")
    for _ in range(3):
        findings, _ = await collect_broker_findings(
            fake_redis, previous_state={}, evidence_dir=tmp_path
        )

    assert [p.name for p in (tmp_path / "content.fetch.dlq").iterdir()] == ["5-0.json"]
    assert "already captured" in _dlq_finding(findings, "content.fetch.dlq").message


async def test_dlq_evidence_capture_is_incremental(fake_redis, tmp_path) -> None:
    """Growth after a capture is new evidence, and only the new entries are
    new. Capturing the whole queue again on every growth turns a queue that
    fills one entry at a time into a quadratic pile of dumps."""
    await fake_redis.xadd("content.fetch.dlq", {"n": "1"}, id="5-0")
    await collect_broker_findings(fake_redis, previous_state={}, evidence_dir=tmp_path)
    await fake_redis.xadd("content.fetch.dlq", {"n": "2"}, id="6-0")
    await collect_broker_findings(fake_redis, previous_state={}, evidence_dir=tmp_path)

    topic_dir = tmp_path / "content.fetch.dlq"
    assert sorted(p.name for p in topic_dir.iterdir()) == ["5-0.json", "6-0.json"]
    assert json.loads((topic_dir / "6-0.json").read_text()) == [{"id": "6-0", "fields": {"n": "2"}}]


async def test_dlq_evidence_high_water_compares_ids_numerically(fake_redis, tmp_path) -> None:
    """``"9-0" > "10-0"`` lexicographically while ``9 < 10``.

    Recorded in CannObserv/broker#1 against the watcher#285 rename and it
    applies here for the same reason: a string comparison would read the
    9-0 capture as ahead of the queue and silently never capture 10-0 - wrong
    in exactly the direction that loses evidence.
    """
    await fake_redis.xadd("content.fetch.dlq", {"n": "9"}, id="9-0")
    await collect_broker_findings(fake_redis, previous_state={}, evidence_dir=tmp_path)
    await fake_redis.xadd("content.fetch.dlq", {"n": "10"}, id="10-0")
    await collect_broker_findings(fake_redis, previous_state={}, evidence_dir=tmp_path)

    assert (tmp_path / "content.fetch.dlq" / "10-0.json").exists()


async def test_dlq_evidence_failure_still_reports_the_depth(fake_redis, tmp_path) -> None:
    """Capture is best-effort; the finding is not. A full disk or a bad
    StateDirectory must not swallow the one signal that says a DLQ is not at
    rest, and the operator has to be told the backup did not happen before they
    reach for XTRIM."""
    blocked = tmp_path / "blocked"
    blocked.write_text("not a directory")
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    findings, _ = await collect_broker_findings(fake_redis, previous_state={}, evidence_dir=blocked)

    message = _dlq_finding(findings, "content.fetch.dlq").message
    assert "capture FAILED" in message
    assert not any(f.check == "broker" for f in findings)


async def test_run_once_captures_evidence_beside_its_state_file(
    fake_redis, tmp_path, monkeypatch
) -> None:
    """The timer passes only --state-file, so the evidence directory is derived
    from it and lands inside systemd's StateDirectory rather than somewhere the
    unit's User= may not own."""
    monkeypatch.setattr(bus_health.logger, "warning", MagicMock())
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"}, id="5-0")

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    assert (tmp_path / bus_health.DLQ_EVIDENCE_DIRNAME / "content.fetch.dlq" / "5-0.json").exists()


# --- state file ---


def test_state_round_trip(tmp_path) -> None:
    path = tmp_path / "state.json"
    save_state(path, {"a/b": 3})
    assert load_state(path) == {"a/b": 3}


def test_state_missing_file_is_empty(tmp_path) -> None:
    assert load_state(tmp_path / "absent.json") == {}


def test_state_corrupt_file_is_empty(tmp_path) -> None:
    path = tmp_path / "state.json"
    path.write_text("not json{")
    assert load_state(path) == {}


# --- logging surface ---


def _healthy_disk(path: str) -> tuple[int, int, int]:
    total = 100 * 1024**3
    return total, total // 2, total // 2


async def test_run_once_logs_each_finding_at_warning(fake_redis, tmp_path, monkeypatch) -> None:
    """Spies the module logger rather than using caplog: configure_logging()
    replaces root.handlers, which defeats pytest's capture handler."""
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})
    warning_spy, info_spy = MagicMock(), MagicMock()
    monkeypatch.setattr(bus_health.logger, "warning", warning_spy)
    monkeypatch.setattr(bus_health.logger, "info", info_spy)

    findings = await bus_health.run_once(
        fake_redis,
        state_path=tmp_path / "state.json",
        disk_usage=_healthy_disk,
    )

    assert findings
    # One line per finding, plus the summary line which escalates to WARNING
    # while any finding exists (same persistent-visibility contract as archiver#112).
    assert warning_spy.call_count == len(findings) + 1
    info_spy.assert_not_called()


async def test_run_once_healthy_logs_info_summary(fake_redis, tmp_path, monkeypatch) -> None:
    warning_spy, info_spy = MagicMock(), MagicMock()
    monkeypatch.setattr(bus_health.logger, "warning", warning_spy)
    monkeypatch.setattr(bus_health.logger, "info", info_spy)

    findings = await bus_health.run_once(
        fake_redis,
        state_path=tmp_path / "state.json",
        disk_usage=_healthy_disk,
    )

    assert findings == []
    warning_spy.assert_not_called()
    info_spy.assert_called_once()
    assert info_spy.call_args.kwargs["extra"]["finding_count"] == 0


# --- the build id (CannObserv/broker#105, #22 D5) ---


async def test_the_summary_line_names_the_revision_it_ran(
    fake_redis, tmp_path, monkeypatch
) -> None:
    """A deploy is visible on its first tick: the line says which code wrote it."""
    monkeypatch.setattr(bus_health, "read_revision", lambda: "0123456789ab")
    info_spy = MagicMock()
    monkeypatch.setattr(bus_health.logger, "info", info_spy)

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    assert info_spy.call_args.kwargs["extra"]["revision"] == "0123456789ab"


def _knob_health_filter() -> str:
    """What `.skills/patching-hosts`' probe `health` line pipes the journal into."""
    knob = (Path(__file__).resolve().parents[1] / ".skills" / "patching-hosts").read_text()
    (line,) = [
        ln for ln in knob.splitlines() if ln.startswith("health journalctl -u broker-bus-health")
    ]
    return line.partition(" | ")[2]


@pytest.mark.parametrize(
    ("dead_letter", "disk", "passes"),
    [(False, 50, True), (True, 50, True), (True, 99, False)],
    ids=["clean", "a-resting-dead-letter", "a-dead-letter-and-a-full-disk"],
)
async def test_the_probes_own_lines_drive_the_patching_knobs_health_line(
    fake_redis, tmp_path, monkeypatch, dead_letter, disk, passes
) -> None:
    """The knob reads the rendered JSON lines (#22 B7, #220); a field added to
    one must not move `check` or the summary out of its reach."""
    gib = 1024**3
    if dead_letter:
        await fake_redis.xadd("content.media.dlq", {"k": "v"})
    monkeypatch.setattr(bus_health, "read_revision", lambda: "dev")
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(build_json_formatter())
    level = bus_health.logger.level
    bus_health.logger.addHandler(handler)
    bus_health.logger.setLevel(logging.INFO)
    try:
        findings = await bus_health.run_once(
            fake_redis,
            state_path=tmp_path / "state.json",
            disk_usage=lambda _path: (100 * gib, disk * gib, (100 - disk) * gib),
        )
    finally:
        bus_health.logger.removeHandler(handler)
        bus_health.logger.setLevel(level)

    want = {"dlq"} if dead_letter else set()
    assert {f.check for f in findings} == want | ({"disk"} if disk == 99 else set())
    ran = subprocess.run(["sh", "-c", _knob_health_filter()], input=stream.getvalue(), text=True)
    assert (ran.returncode == 0) is passes, stream.getvalue()
    (summary,) = [ln for ln in stream.getvalue().splitlines() if "Bus health summary" in ln]
    assert json.loads(summary)["revision"] == "dev"


async def test_the_checkin_carries_the_revision_in_variables_never_metadata(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """`metadata.fault` is the value co-status compares (#84): a revision there
    would open a new fault on every deploy. It rides in `variables`."""
    monkeypatch.setattr(bus_health, "read_revision", lambda: "0123456789ab")
    monkeypatch.setattr(bus_health.logger, "warning", MagicMock())
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    sent = checkin_env[0]["data"]
    assert sent["variables"]["revision"] == "0123456789ab"
    assert sent["metadata"] == {"fault": ["dlq:content.fetch.dlq"]}


# --- timer entrypoint ---


@pytest.fixture
def stub_main_deps(monkeypatch, tmp_path):
    """Neutralise everything main() touches outside the probe itself, and hand
    back the spies the entrypoint contracts are asserted on."""
    monkeypatch.setenv("BROKER_REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setattr(bus_health, "configure_logging", lambda: None)

    client = AsyncMock()
    from_url = MagicMock(return_value=client)
    monkeypatch.setattr(bus_health.Redis, "from_url", from_url)

    async def _noop_run_once(*a, **kw):
        return []

    monkeypatch.setattr(bus_health, "run_once", _noop_run_once)
    return SimpleNamespace(
        from_url=from_url,
        client=client,
        state_file=tmp_path / "state.json",
    )


def test_main_bounds_the_redis_socket(stub_main_deps) -> None:
    """A hung (not refusing) broker would otherwise block past systemd's
    TimeoutStartSec and fail the unit, instead of producing the WARN-only
    "broker unreachable" finding this module promises - the probe's contract
    breaking in exactly the degraded state it exists to observe."""
    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    kwargs = stub_main_deps.from_url.call_args.kwargs
    assert kwargs["socket_connect_timeout"] > 0
    assert kwargs["socket_timeout"] > 0


def test_main_connects_through_probe_client(stub_main_deps) -> None:
    """``main`` builds nothing of its own, so what ``probe_client`` pins is
    what the timer sends."""
    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    assert stub_main_deps.from_url.call_args.kwargs["driver_info"] is None


def test_the_probe_sends_no_client_setinfo() -> None:
    """redis-py 8's default ``driver_info`` sends ``CLIENT SETINFO`` on every
    connect, and Valkey denies it to ``brokeradmin``: two denials a tick, one
    ``ACL LOG`` entry counting them, in the log operators read as evidence
    (#85, #102). ``None`` is redis-py's documented off switch; a connection
    holding none sends neither call. A grant would be the other fix, and
    ``test_the_probe_holds_only_what_it_issues`` keeps ``brokeradmin`` off one
    nothing in ``src/broker/`` needs."""
    client = bus_health.probe_client("redis://localhost:6379/14", None)
    assert client.connection_pool.make_connection().driver_info is None


def test_main_releases_the_client_pool(stub_main_deps) -> None:
    """A pool reclaimed during loop teardown emits "Event loop is closed" noise
    into the journald stream this unit exists to keep clean. Archiver's copy
    disposed a database engine here too; this process holds no database
    credential, so there is only one pool left to release."""
    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    stub_main_deps.client.aclose.assert_awaited_once()


def test_main_authenticates_with_the_units_credential(
    stub_main_deps, monkeypatch, tmp_path
) -> None:
    """The password comes from the unit's decrypted credential, not the URL.

    CannObserv/broker#52: ``/etc/broker/.env`` is ``0640 root:exedev``, so a
    password in ``BROKER_REDIS_URL`` was plaintext any process of the account
    could read at any time. The unit's ``LoadCredentialEncrypted=`` puts it in
    ``$CREDENTIALS_DIRECTORY`` for the life of the tick instead, and the URL
    names the user alone. A trailing newline - what ``echo`` into
    ``systemd-creds encrypt`` leaves - is not part of the password.
    """
    credentials = tmp_path / "credentials"
    credentials.mkdir()
    (credentials / bus_health.BROKER_CREDENTIAL).write_text("minted-value\n")
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(credentials))
    monkeypatch.setenv("BROKER_REDIS_URL", "redis://brokeradmin@localhost:6379/0")

    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    assert stub_main_deps.from_url.call_args.args == ("redis://brokeradmin@localhost:6379/0",)
    assert stub_main_deps.from_url.call_args.kwargs["password"] == "minted-value"


def test_main_outside_the_unit_leaves_the_url_to_authenticate(stub_main_deps, monkeypatch) -> None:
    """No ``$CREDENTIALS_DIRECTORY`` - a run by hand, or a unit without the
    credential - passes no password, so a URL that carries one still works and
    one that does not fails at AUTH as the finding it is."""
    monkeypatch.delenv("CREDENTIALS_DIRECTORY", raising=False)

    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    assert stub_main_deps.from_url.call_args.kwargs.get("password") is None


def test_an_empty_credential_passes_no_password(stub_main_deps, monkeypatch, tmp_path) -> None:
    """An empty credential file is no credential. Passed on, it would send
    ``AUTH brokeradmin ""`` every tick - a denial in ``ACL LOG`` naming the probe
    every ten minutes, in the log operators read as evidence."""
    (tmp_path / bus_health.BROKER_CREDENTIAL).write_text("\n")
    monkeypatch.setenv("CREDENTIALS_DIRECTORY", str(tmp_path))

    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    assert stub_main_deps.from_url.call_args.kwargs.get("password") is None


def test_main_without_a_broker_url_reports_and_exits_clean(stub_main_deps, monkeypatch) -> None:
    """The one contract that inverts on the move. In archiver an unset URL meant
    *dormancy* - a legitimate, INFO-level configuration. Here the unit exists
    only to watch a broker and runs on a host that is one, so an unset URL is a
    misconfiguration and is logged at ERROR. Still exit 0: a WARN-only unit that
    starts failing on a config mistake trains an operator to ignore it."""
    monkeypatch.delenv("BROKER_REDIS_URL")
    error_spy = MagicMock()
    monkeypatch.setattr(bus_health.logger, "error", error_spy)

    assert bus_health.main(["--state-file", str(stub_main_deps.state_file)]) == 0

    stub_main_deps.from_url.assert_not_called()
    error_spy.assert_called_once()


async def test_run_once_persists_state(fake_redis, tmp_path) -> None:
    state_path = tmp_path / "state.json"
    await bus_health.run_once(
        fake_redis,
        state_path=state_path,
        disk_usage=_healthy_disk,
    )
    assert json.loads(state_path.read_text()) == {}


# --- stream-kind invariants (cannobserv#384, co-core >=0.13.1) --------------
#
# The group was a hand-kept field whose correctness rested on the
# author knowing the three-kind taxonomy. ``stream_kind`` makes that taxonomy
# machine-readable, so the rule "a config/state stream never carries a group"
# stops being a comment and becomes a constructor guard.


def test_stream_check_rejects_a_pending_group_on_a_config_state_stream() -> None:
    """A config/state stream must never carry a consumer group.

    A group there accumulates a PEL nothing drains: every worker needs every
    message, so nobody acks on behalf of the others. co-core states the rule;
    this makes STREAM_CHECKS unable to express a violation of it.
    """
    with pytest.raises(ValueError, match="config_state"):
        StreamCheck(INFO_REGISTRY, warn_length=10, groups=(GroupCheck("archiver.registry"),))


def test_stream_check_allows_a_pending_group_on_a_fact_stream() -> None:
    """The guard must not overreach: fact streams are exactly where groups live.

    The group name is deliberately *not* a conventional one. The guard keys on
    the topic's kind and must have no opinion about the group's spelling -
    asserting with ``archiver.revisions`` would leave both behaviours
    consistent with a pass.
    """
    check = StreamCheck(CONTENT_REVISIONS, warn_length=10, groups=(GroupCheck("not-a-convention"),))
    assert _only_group(check).name == "not-a-convention"


def test_stream_check_allows_a_pending_group_on_a_command_stream() -> None:
    """``command`` is the third kind, and it takes exactly one group.

    Non-conventional name for the same reason as the fact-stream case above: a
    guard keyed on the group's *spelling* rather than the stream's *kind* would
    pass an ``archiver.``- or ``replicator.``-prefixed name either way.
    """
    check = StreamCheck(
        CONTENT_REPLICATE, warn_length=10, groups=(GroupCheck("also-not-a-convention"),)
    )
    assert _only_group(check).name == "also-not-a-convention"


@pytest.mark.parametrize("topic", [c.topic for c in STREAM_CHECKS])
def test_every_probed_topic_is_classifiable(topic: str) -> None:
    """``StreamCheck``'s guard fails *open* on a ``ValueError`` from ``stream_kind``.

    That swallow is unavoidable - co-core publishes no public set of canonical
    topics to test membership against (``_STREAM_KINDS`` is private) - so its
    safety rests on ``ValueError`` meaning "not canonical" and nothing else. If
    a future co-core stopped classifying a topic archiver probes, the guard
    would quietly stop guarding that stream and no other test would notice.
    This is the tripwire.

    The domain is ``STREAM_CHECKS`` rather than a hand-listed set of co-core
    constants, because that is exactly where the guard runs. A hand list cannot
    notice a stream being added, and would assert about ``content.blobs``,
    which this probe is forbidden to touch at all.

    The kinds come from ``get_args(StreamKind)`` rather than a copied tuple, so
    co-core legitimately adding a fourth kind does not fail this test for the
    wrong reason.
    """
    assert stream_kind(topic) in get_args(StreamKind)


@pytest.mark.parametrize("topic", sorted(CANONICAL_STREAMS))
def test_every_canonical_stream_constant_is_classifiable(topic: str) -> None:
    """The tripwire ``StreamCheck.__post_init__``'s docstring has named since the
    bootstrap, and which did not exist until CannObserv/broker#64: over every
    stream co-core publishes, not only the probed ones, so the guard's
    fail-open ``ValueError`` swallow cannot hide a canonical topic co-core
    stopped classifying."""
    assert stream_kind(topic) in get_args(StreamKind)


def test_every_canonical_stream_has_a_probe_row() -> None:
    """A stream co-core adds is watched from the pin bump that brings it in, or
    the bump is red.

    ``CANONICAL_STREAMS`` is read off co-core's module constants
    (tests/canonical.py), so this is not the hand list the test above was
    written to avoid - it moves with the pin. Before it, co-core v0.19.6 added
    ``content.persist`` and every test here stayed green (CannObserv/broker#64).
    Rows for non-canonical topics are allowed; a canonical topic with no row is
    not. The floor below keeps the subset check from passing vacuously: a
    co-core that moved its constants would empty the derived set, and an empty
    set is a subset of anything.
    """
    assert CONTENT_REVISIONS in CANONICAL_STREAMS, "tests/canonical.py derived no streams"
    probed = {c.topic for c in STREAM_CHECKS}
    missing = sorted(CANONICAL_STREAMS - probed)
    assert not missing, f"co-core publishes {missing} and the probe has no row for them"


@pytest.mark.parametrize(
    "check",
    [c for c in STREAM_CHECKS if stream_kind(c.topic) == "config_state"],
    ids=lambda c: c.topic,
)
def test_every_config_state_check_probes_last_entry_age(check: StreamCheck) -> None:
    """A groupless stream's only liveness signal is the age of its last entry.

    Replaces an earlier assertion that no config/state check carries a
    ``pending_group``. That became **unfalsifiable** once ``__post_init__``
    started raising on exactly that: ``STREAM_CHECKS`` is built at import, so a
    violation makes the module fail to import and this file fail at
    *collection* - the test could never go red, only vanish.

    This is the invariant the constructor does *not* enforce, and it is the one
    with teeth (CannObserv/archiver#128). A config/state stream has no consumer group, so
    it is invisible to every pending-based check; without an age threshold
    a producer that stopped publishing would look identical to one that is
    merely quiet. Adding a config/state stream to the inventory without
    ``warn_last_entry_age_seconds`` therefore buys a probe that cannot detect
    the failure it exists for.

    Parametrising over ``STREAM_CHECKS`` cannot by itself catch a config/state
    stream dropped from the inventory entirely - that case has no entry to
    iterate. ``test_every_canonical_stream_has_a_probe_row`` catches it, over a
    set derived from co-core rather than listed (CannObserv/broker#64).
    """
    assert check.warn_last_entry_age_seconds is not None, (
        f"{check.topic} is groupless, so last-entry age is its only liveness probe"
    )


# ---------------------------------------------------------------------------
# The probe's own connection bounds
# ---------------------------------------------------------------------------


class _StopProbe(Exception):
    """Sentinel: stop ``main`` once the client kwargs have been captured."""


def test_probe_client_is_built_with_the_documented_bounds(monkeypatch) -> None:
    """``main`` must apply both timeouts - the WARN-only contract depends on it.

    Without them a *hung* broker (as opposed to a refusing one) blocks until
    systemd's ``TimeoutStartSec`` kills the unit, converting the "broker
    unreachable" finding this probe exists to report into a failed unit that
    reports nothing.

    Replaces the module's ``Redis`` name rather than setting ``from_url`` on the
    class: patching an attribute of the shared ``redis`` class mutates it for
    every importer.
    """
    captured: dict[str, object] = {}

    class _FakeRedis:
        @staticmethod
        def from_url(url, **kwargs):
            captured.update(kwargs)
            raise _StopProbe

    monkeypatch.setenv("BROKER_REDIS_URL", "redis://localhost:6379/0")
    monkeypatch.setattr(bus_health, "Redis", _FakeRedis)
    monkeypatch.setattr(bus_health, "configure_logging", lambda: None)

    with pytest.raises(_StopProbe):
        bus_health.main(["--state-file", "/dev/null"])

    assert captured["socket_connect_timeout"] == bus_health.SOCKET_CONNECT_TIMEOUT_SECONDS
    assert captured["socket_timeout"] == bus_health.SOCKET_TIMEOUT_SECONDS


def test_probe_takes_no_retry_so_its_stated_per_call_bound_is_the_real_one() -> None:
    """A retry policy here would silently double every bound in the unit file.

    Measured on redis-py 7.4.1 against a black-holed address:
    ``socket_connect_timeout`` bounds a single *attempt*, not the call, so the
    wait is ``(retries + 1) x socket_connect_timeout`` - 5.01 s at retries=0,
    10.03 s at retries=1. redis-py's default is 0 retries (its stock ``Retry``
    object is configured for zero, which reads as a policy and behaves as none),
    and ``deploy/broker-bus-health.service`` reasons explicitly from "5s connect
    / 10s read" per call when sizing ``TimeoutStartSec=60`` against ~25 calls
    per tick.

    So the probe *relies* on that default. Adding a retry - a reasonable-looking
    change now that every participant reaches this node across a tailnet - would
    halve the effective headroom without touching either number the unit cites.
    """
    client = bus_health.probe_client("redis://localhost:6379/14", None)
    assert client.connection_pool.make_connection().retry._retries == 0


def test_unit_backstop_exceeds_a_single_call_worst_case() -> None:
    """Pin the unit's ``TimeoutStartSec`` against the module's own bounds.

    The unit's comment does this arithmetic in prose across a file boundary no
    test spanned. It is a weak assertion on purpose - the exact call count per
    tick is not worth pinning - but it catches the case that would actually bite:
    someone raising a timeout in this module past the backstop in that unit, so
    every tick against a slow broker is killed before it reports.
    """
    unit = (
        Path(__file__).resolve().parents[1] / "deploy" / "broker-bus-health.service"
    ).read_text()
    match = re.search(r"^TimeoutStartSec=(\d+)$", unit, re.MULTILINE)
    assert match, "the unit lost its TimeoutStartSec backstop"
    backstop = int(match.group(1))
    worst_call = bus_health.SOCKET_CONNECT_TIMEOUT_SECONDS + bus_health.SOCKET_TIMEOUT_SECONDS
    assert worst_call < backstop, (
        f"a single Redis call can take {worst_call}s against a backstop of {backstop}s; "
        "the unit would be killed before the probe could report anything"
    )


# --- the co-status check-in (CannObserv/broker#3, #66) ---
#
# The probe's findings were an audience of zero: a WARN line in journald on a
# node nobody is logged into. The check-in is what gives them a reader - and,
# more importantly, what makes SILENCE detectable, since a dead probe, a stopped
# timer or a dead node all produce zero findings and zero traffic.


@pytest.fixture
def checkin_env(monkeypatch):
    """Both variables set, plus a spy standing in for the HTTP call."""
    monkeypatch.setenv("STATUS_MONITOR_ID", "01JMONITOR")
    monkeypatch.setenv("STATUS_API_KEY", "k3y")
    calls = []

    def _spy(url, data, headers, timeout):
        calls.append({"url": url, "data": json.loads(data), "headers": headers})
        return 200

    monkeypatch.setattr(bus_health, "_http_post", _spy)
    return calls


async def test_checkin_is_inert_when_unconfigured(fake_redis, tmp_path, monkeypatch) -> None:
    """Unset is the default and must cost nothing. The probe predates the
    check-in and has to keep working without it - a node that has not been wired
    to co-status is not misconfigured."""
    monkeypatch.delenv("STATUS_MONITOR_ID", raising=False)
    monkeypatch.delenv("STATUS_API_KEY", raising=False)
    monkeypatch.setattr(
        bus_health, "_http_post", MagicMock(side_effect=AssertionError("must not post"))
    )
    monkeypatch.setattr(bus_health.logger, "info", MagicMock())

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )


async def test_checkin_posts_every_tick_even_with_no_findings(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """The arrival IS the signal. A findings-only push would be silent in every
    case where the probe itself is the thing that died."""
    monkeypatch.setattr(bus_health.logger, "info", MagicMock())

    findings = await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    assert findings == []
    assert len(checkin_env) == 1
    assert checkin_env[0]["data"]["status"] == "ok"
    assert checkin_env[0]["headers"]["X-API-Key"] == "k3y"


async def test_checkin_reports_alert_and_carries_the_findings(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """`status` is the probe's own judgement - co-status does not learn this
    repo's taxonomy - and the findings ride in `variables` for the monitor's
    template to render."""
    monkeypatch.setattr(bus_health.logger, "warning", MagicMock())
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    sent = checkin_env[0]["data"]
    assert sent["status"] == "alert"
    assert sent["variables"]["finding_count"] == 1
    assert sent["variables"]["source"]
    finding = sent["variables"]["findings"][0]
    assert {"check", "subject", "message"} <= finding.keys()


# --- the fault key (CannObserv/broker#84, CannObserv/status#28) ---
#
# co-status reports a run of `alert` check-ins once, and `co-broker` has no
# `renotify_seconds`, so without a key a finding that arrives while another is
# open says nothing until everything clears. `metadata.fault` is the one value
# co-status compares: a different one opens a new fault and reports at once.
# The same one must stay the same, or every tick opens a "new fault" and pages.


async def test_the_fault_key_holds_while_only_the_message_changes(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """A DLQ's depth is in its message and changes as it fills. The fault does
    not, and a key that moved with it would report every tick - worse than no
    key at all. A second queue IS a new finding, and has to move it."""
    monkeypatch.setattr(bus_health.logger, "warning", MagicMock())
    state_path = tmp_path / "state.json"

    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})
    await bus_health.run_once(fake_redis, state_path=state_path, disk_usage=_healthy_disk)
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})
    await bus_health.run_once(fake_redis, state_path=state_path, disk_usage=_healthy_disk)
    await fake_redis.xadd("content.revisions.dlq", {"k": "v"})
    await bus_health.run_once(fake_redis, state_path=state_path, disk_usage=_healthy_disk)

    first, second, third = (call["data"] for call in checkin_env)
    assert first["variables"]["findings"] != second["variables"]["findings"]
    assert first["metadata"]["fault"] == second["metadata"]["fault"] == ["dlq:content.fetch.dlq"]
    assert third["metadata"]["fault"] == ["dlq:content.fetch.dlq", "dlq:content.revisions.dlq"]


async def test_the_fault_key_is_sorted_and_duplicate_free(checkin_env) -> None:
    """A set, sorted: the collectors' order is not the fault's identity, and two
    findings on one check and subject are one entry. No collector emits such a
    pair today; the key must not depend on that. The message is never in it."""
    await bus_health.post_checkin(
        [
            bus_health.Finding(check="backup", subject="rdb", message="failed"),
            bus_health.Finding(check="dlq", subject="content.fetch.dlq", message="depth 1"),
            bus_health.Finding(check="backup", subject="rdb", message="stale"),
        ],
        revision="dev",
    )

    assert checkin_env[0]["data"]["metadata"]["fault"] == [
        "backup:rdb",
        "dlq:content.fetch.dlq",
    ]


async def test_an_ok_checkin_carries_an_empty_fault_key(checkin_env) -> None:
    """co-status ends the fault on `ok` and reads no key from it; empty says
    the same thing on the wire, and keeps the payload one shape."""
    await bus_health.post_checkin([], revision="dev")

    sent = checkin_env[0]["data"]
    assert sent["status"] == "ok"
    assert sent["metadata"] == {"fault": []}


# Every expression a `Finding`'s subject may be built from: a fixed resource or
# INFO field, a configured topic, or a group name derived through co-core. Each
# names a thing, never a reading of it.
_STABLE_SUBJECTS = {
    "'redis'",
    "'rdb'",
    "'rdb_changes_since_last_save'",
    "DISK_PATH",
    "check.topic",
    "f'{check.topic}/{group.name}'",
}
# A bare name is only as stable as what binds it in the function that builds the
# Finding: a `*.dlq` key the scan found or the state file named, a group's
# topic/name, an INFO field from a fixed tuple.
_STABLE_BINDINGS = {
    "subject": {"= f'{check.topic}/{group.name}'"},
    "topic": {
        "= _decode(key)",
        "= state_key.removeprefix(prefix)",
        # Only as good as its callers' bindings, which the test checks in turn.
        "param of _evaluate_dlq_continuity",
    },
    "field": {"in _PERSISTENCE_STATUS_FIELDS"},
}


def _bindings(function: ast.AST, name: str) -> set[str]:
    found = set()
    for node in ast.walk(function):
        if isinstance(node, ast.Assign | ast.AnnAssign | ast.NamedExpr):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id == name for t in targets):
                found.add(f"= {ast.unparse(node.value)}" if node.value else "= <unbound>")
        elif isinstance(node, ast.For | ast.AsyncFor | ast.comprehension):
            if any(isinstance(t, ast.Name) and t.id == name for t in ast.walk(node.target)):
                found.add(f"in {ast.unparse(node.iter)}")
        elif isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            arguments = node.args
            every = arguments.posonlyargs + arguments.args + arguments.kwonlyargs
            if any(a.arg == name for a in every):
                found.add(f"param of {getattr(node, 'name', '<lambda>')}")
    return found


def test_every_finding_subject_is_an_identity_not_a_reading() -> None:
    """The fault key is `check:subject`, so a subject that carried an id, an
    age or a count would make every tick a new fault and page (#84).
    Structural, over every `Finding(...)` in the module, keyword or positional:
    a new site has to build its subject from one of these, or say here why it
    is stable."""
    source = Path(bus_health.__file__).read_text()
    tree = ast.parse(source)
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}

    def enclosing(node: ast.AST) -> ast.AST:
        while not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Module):
            node = parents[node]
        return node

    def calls_to(name: str) -> list[ast.Call]:
        return [
            node
            for node in ast.walk(tree)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Name)
            and node.func.id == name
        ]

    sites = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        callee = node.func
        named = callee.id if isinstance(callee, ast.Name) else getattr(callee, "attr", None)
        if named != "Finding":
            continue
        candidates = [k.value for k in node.keywords if k.arg == "subject"] or node.args[1:2]
        assert len(candidates) == 1, f"line {node.lineno}: no subject the guard can read"
        sites.append((node.lineno, candidates[0], enclosing(node)))

    # Every textual call is one the walk understood, so none escapes by its form.
    assert len(sites) == len(re.findall(r"\bFinding\(", source))
    for lineno, subject, function in sites:
        spelled = ast.unparse(subject)
        if spelled in _STABLE_SUBJECTS:
            continue
        if isinstance(subject, ast.Name):
            bindings = _bindings(function, subject.id)
            assert bindings, f"line {lineno}: {spelled} is bound outside its function"
            assert bindings <= _STABLE_BINDINGS.get(subject.id, set()), (lineno, bindings)
            # A parameter passes the question to every caller: each must hand
            # over the same name, bound there to something stable itself.
            for binding in bindings:
                if not binding.startswith("param of "):
                    continue
                callee = binding.removeprefix("param of ")
                (definition,) = [
                    n
                    for n in ast.walk(tree)
                    if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and n.name == callee
                ]
                position = [a.arg for a in definition.args.args].index(subject.id)
                callers = calls_to(callee)
                assert callers, f"{callee} has no caller to check"
                for call in callers:
                    passed = [k.value for k in call.keywords if k.arg == subject.id] or call.args[
                        position : position + 1
                    ]
                    assert len(passed) == 1 and isinstance(passed[0], ast.Name), call.lineno
                    upstream = _bindings(enclosing(call), passed[0].id)
                    allowed = _STABLE_BINDINGS.get(passed[0].id, set())
                    assert upstream and upstream <= allowed - {binding}, (call.lineno, upstream)
        else:
            raise AssertionError(f"line {lineno}: subject {spelled}")


def test_the_checkin_url_cannot_be_pointed_at_the_dev_endpoint() -> None:
    """Structural, and it is the reason the base URL is a constant rather than
    configuration.

    `status:9001` is `status_dev`, against its own database. This monitor alarms
    on the ABSENCE of check-ins, so a wrong destination would not degrade it, it
    would invert it: the production monitor goes silent and reports the broker
    dead while the broker is fine. That holds whichever service is on the other
    end, which is why the constant outlived the move off notifier (#66).

    The operator therefore supplies a monitor id, never a host or a port. Same
    move as `databases 1` against the db15 vector - make the wrong destination
    unnameable rather than merely discouraged.
    """
    url = bus_health._checkin_url("01JMONITOR")
    assert url == "http://status:9000/api/v1/monitors/01JMONITOR/checkin"


def test_the_checkin_url_is_not_notifiers() -> None:
    """Notifier's monitors are retired by CannObserv/notifier#83. A check-in that
    still reached `notifier:9000` would feed a copy that is disabled at handover
    and deleted after it, while co-status's copy - the one that alarms - hears
    nothing. The same inversion as the dev port, one host over."""
    assert "notifier" not in bus_health._checkin_url("01JMONITOR")


async def test_the_retired_notifier_names_are_not_read(fake_redis, tmp_path, monkeypatch) -> None:
    """`/etc/broker/notifier.env` outlived the switch - the handover disabled
    notifier's copy with its key (#66) - and was shredded as
    `notifier.env.pre-status-66` once notifier deleted the `co-broker` tenant
    (#70). An operator shell that sourced it must not be mistaken for a wired
    node. Only the `STATUS_*` pair counts."""
    monkeypatch.setenv("NOTIFIER_MONITOR_ID", "01JMONITOR")
    monkeypatch.setenv("NOTIFIER_API_KEY", "k3y")
    monkeypatch.setattr(
        bus_health, "_http_post", MagicMock(side_effect=AssertionError("must not post"))
    )
    error_spy = MagicMock()
    monkeypatch.setattr(bus_health.logger, "error", error_spy)
    monkeypatch.setattr(bus_health.logger, "info", MagicMock())

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    error_spy.assert_not_called()


async def test_a_failed_checkin_is_a_warning_and_never_a_failed_unit(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """WARN-only is the probe's contract and the check-in does not get to break
    it. A monitoring unit that starts failing on its own transport trains an
    operator to ignore it - which is the failure this whole issue exists to
    prevent, arriving through the fix."""
    monkeypatch.setattr(bus_health, "_http_post", MagicMock(return_value=503))
    warning_spy = MagicMock()
    monkeypatch.setattr(bus_health.logger, "warning", warning_spy)
    monkeypatch.setattr(bus_health.logger, "info", MagicMock())

    findings = await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    assert findings == []  # the tick itself was clean
    assert any("check-in" in str(c).lower() for c in warning_spy.call_args_list)


async def test_a_checkin_that_raises_does_not_take_the_tick_with_it(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """A DNS failure, a DERP outage or a co-status restart must not lose the
    findings the tick already collected - they are still going to journald,
    which is the floor this repo never gives up."""
    monkeypatch.setattr(bus_health, "_http_post", MagicMock(side_effect=OSError("no route")))
    monkeypatch.setattr(bus_health.logger, "warning", MagicMock())
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    findings = await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    assert [f.check for f in findings] == ["dlq"]


async def test_a_checkin_answered_with_something_not_http_does_not_take_the_tick(
    fake_redis, tmp_path, monkeypatch, checkin_env
) -> None:
    """#110 CR 9: ``BadStatusLine`` and ``IncompleteRead`` are ``HTTPException``s,
    not ``OSError``s. Uncaught, one garbled answer from co-status would end the
    tick in a traceback: the never-fails contract broken by its own transport."""
    monkeypatch.setattr(
        bus_health, "_http_post", MagicMock(side_effect=http.client.BadStatusLine("NOT HTTP"))
    )
    warning_spy = MagicMock()
    monkeypatch.setattr(bus_health.logger, "warning", warning_spy)
    await fake_redis.xadd("content.fetch.dlq", {"k": "v"})

    findings = await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    assert [f.check for f in findings] == ["dlq"]
    assert any("check-in failed" in str(c) for c in warning_spy.call_args_list)


async def test_half_configured_is_reported_not_ignored(fake_redis, tmp_path, monkeypatch) -> None:
    """One variable without the other is a config mistake, and the failure it
    would otherwise produce is silence - the same shape as the flag-plus-URL
    startup guards the participants carry."""
    monkeypatch.setenv("STATUS_MONITOR_ID", "01JMONITOR")
    monkeypatch.delenv("STATUS_API_KEY", raising=False)
    monkeypatch.setattr(
        bus_health, "_http_post", MagicMock(side_effect=AssertionError("must not post"))
    )
    error_spy = MagicMock()
    monkeypatch.setattr(bus_health.logger, "error", error_spy)
    monkeypatch.setattr(bus_health.logger, "info", MagicMock())

    await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )

    error_spy.assert_called_once()


# --- the broker losing data (CannObserv/broker#10) ---
#
# Every other threshold here is an UPPER bound, so a broker that has lost
# entries looks exceptionally healthy. On 2026-09-10 a `databases 1` restart
# replayed a historical FLUSHDB against db0, the broker came up holding 4% of
# its entries, and the probe ticked twice reporting finding_count 0 - correctly,
# by its own rules.


def test_a_trim_is_not_a_loss() -> None:
    """The tolerance question, and why raw length cannot be the signal.

    `info.changes` rides archiver's periodic XTRIM and the LWW streams carry a
    producer-side maxlen, so both shrink as normal operation. A length-based
    rule either misses the wipe or cries wolf on them.
    """
    findings = bus_health.evaluate_stream_continuity(
        _check_for(INFO_CHANGES),
        entries_added=120_000,
        entries_added_prev=119_000,
        length=100_000,
        length_prev=109_000,
    )
    assert findings == []


# --- info.registry: removed entries under its publish cap (CannObserv/broker#42) ---
#
# Nothing on the instance may XTRIM it (broker#41) and nobody holds +xdel on
# it, so its only removal is archiver's XADD MAXLEN - which leaves a stream at
# or above the cap. `entries-added - length` is every entry ever removed; it
# stood at 2,605 on 2026-10-07 from one hand-run trim on 2026-09-08
# (CannObserv/archiver#247), and the check must be quiet on that baseline.


def _registry_continuity(**kw) -> list[bus_health.Finding]:
    return bus_health.evaluate_stream_continuity(_check_for(INFO_REGISTRY), **kw)


def test_the_registry_row_carries_its_publish_cap() -> None:
    """One cap, one spelling: the ceiling's `warn_length`, the floor's default
    and the scope of `entries-removed` are all `REGISTRY_PRODUCER_MAXLEN`. The
    only row: `info.changes` is XTRIMmed by archiver, and the LWW streams are
    not barred from an XDEL by anything this repo pins."""
    check = _check_for(INFO_REGISTRY)
    assert {c.topic for c in STREAM_CHECKS if c.publish_maxlen is not None} == {INFO_REGISTRY}
    assert check.publish_maxlen == REGISTRY_PRODUCER_MAXLEN
    assert check.full_set_floor is not None
    assert check.full_set_floor.default_maxlen == check.publish_maxlen


def test_the_live_registry_gap_is_quiet() -> None:
    """The 2026-10-07 reading: 2,605 removed long ago, none since."""
    assert (
        _registry_continuity(
            entries_added=5441,
            entries_added_prev=5437,
            length=2836,
            length_prev=2832,
            max_deleted_entry_id="0-0",
        )
        == []
    )


def test_a_registry_trim_under_its_cap_is_a_finding() -> None:
    """The 2026-09-08 shape: a hand-run trim to one snapshot."""
    findings = _registry_continuity(
        entries_added=5445,
        entries_added_prev=5441,
        length=4,
        length_prev=2836,
        max_deleted_entry_id="0-0",
    )
    assert [f.check for f in findings] == ["entries-removed"]
    assert "2836 entries removed" in findings[0].message
    assert "a trim" in findings[0].message


def test_a_registry_trim_hidden_by_growth_is_a_finding() -> None:
    """Length grew, so a length rule sees nothing; the gap still rose."""
    findings = _registry_continuity(
        entries_added=5541,
        entries_added_prev=5441,
        length=836,
        length_prev=836,
        max_deleted_entry_id="0-0",
    )
    assert [f.check for f in findings] == ["entries-removed"]
    assert "100 entries removed" in findings[0].message


def test_an_xdel_is_named_as_one() -> None:
    """XTRIM leaves max-deleted-entry-id at 0-0 and XDEL moves it (Redis
    7.0.15, verified), so a non-zero id is an XDEL at some point."""
    findings = _registry_continuity(
        entries_added=5441,
        entries_added_prev=5441,
        length=835,
        length_prev=836,
        max_deleted_entry_id="1788906916516-0",
    )
    assert [f.check for f in findings] == ["entries-removed"]
    assert "XDEL" in findings[0].message


def test_the_registry_at_its_cap_is_trimmed_legitimately() -> None:
    """`MAXLEN ~ N` never leaves fewer than N entries, so a removal that leaves
    the stream at or over the cap is the cap. The ceiling (cap + 10%) cannot
    say so: it sits above the length the cap holds the stream at."""
    assert (
        _registry_continuity(
            entries_added=60_100,
            entries_added_prev=60_000,
            length=REGISTRY_PRODUCER_MAXLEN,
            length_prev=REGISTRY_PRODUCER_MAXLEN + 90,
            max_deleted_entry_id="0-0",
        )
        == []
    )


def test_a_publish_cap_must_agree_with_its_row() -> None:
    with pytest.raises(ValueError, match="publish_maxlen"):
        StreamCheck("t", warn_length=10, publish_maxlen=100)
    with pytest.raises(ValueError, match="never trimmed"):
        StreamCheck("t", never_trimmed=True, publish_maxlen=100)
    with pytest.raises(ValueError, match="full-set floor"):
        StreamCheck(
            "t",
            warn_length=with_margin(LWW_PRODUCER_MAXLEN),
            full_set_floor=bus_health.LWW_FULL_SET_FLOOR,
            publish_maxlen=LWW_PRODUCER_MAXLEN + 1,
        )


def test_a_publish_cap_beside_a_floor_is_the_floors_default() -> None:
    """The cap in force is `max(default, 10 x set)`, never under the default,
    so a removal that leaves fewer than the default is never the cap - whatever
    the set. That is the one number `entries-removed` may be scoped by on a
    floored row; the floored cap is read high and would fire at every trim
    (CannObserv/broker#139)."""
    check = StreamCheck(
        "t",
        warn_length=with_margin(LWW_PRODUCER_MAXLEN),
        full_set_floor=bus_health.LWW_FULL_SET_FLOOR,
        publish_maxlen=LWW_PRODUCER_MAXLEN,
    )
    assert check.publish_maxlen == LWW_PRODUCER_MAXLEN


async def test_collect_reports_a_registry_trim_across_ticks(fake_redis) -> None:
    """End to end: the gap and max-deleted-entry-id come out of the one
    `XINFO STREAM` reply the collector already reads."""
    for _ in range(8):
        await fake_redis.xadd(INFO_REGISTRY, {"k": "v"})
    _, state = await collect_broker_findings(fake_redis, previous_state={})

    await fake_redis.xadd(INFO_REGISTRY, {"k": "v"})
    quiet, state = await collect_broker_findings(fake_redis, previous_state=state)
    assert not any(f.check == "entries-removed" for f in quiet)

    await fake_redis.xtrim(INFO_REGISTRY, maxlen=4)
    await fake_redis.xadd(INFO_REGISTRY, {"k": "v"})
    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    assert [f.check for f in findings if f.subject == INFO_REGISTRY] == ["entries-removed"]


# --- info.registry: the full-set floor (CannObserv/broker#139, archiver#373) ---
#
# Archiver's cap moved from a flat 50k to the LWW rule, `max(1_000, 10 x set)`,
# republished hourly. Read off the node 2026-11-10T13:51Z: XLEN 7,596,
# entries-added 10,201, first entry 2026-09-08T22:35:16Z (1,503 h retained),
# 507 entries in the last 24 h for a 21-item set.

_REGISTRY_PERIOD_MS = int(REGISTRY_REPUBLISH_PERIOD_SECONDS * 1000)


def _registry_spanning(periods: int) -> dict[str, int]:
    return {"first_entry_ms": _NOW_MS - periods * _REGISTRY_PERIOD_MS, "last_entry_ms": _NOW_MS}


def test_the_registry_floor_is_built_from_its_three_mirrors() -> None:
    """Archiver's numbers for this stream, each with its own constant there
    (`registry_snapshot.py`), so its own mirror here: the LWW floor's equal
    values are a coincidence two owners can break apart."""
    assert REGISTRY_PRODUCER_MAXLEN == 1_000
    assert REGISTRY_RETAINED_FULL_SETS == 10
    assert REGISTRY_REPUBLISH_PERIOD_SECONDS == 3600.0
    floor = _check_for(INFO_REGISTRY).full_set_floor
    assert floor is bus_health.REGISTRY_FULL_SET_FLOOR
    assert floor.default_maxlen == REGISTRY_PRODUCER_MAXLEN
    assert floor.retained_full_sets == REGISTRY_RETAINED_FULL_SETS
    assert floor.republish_period_seconds == REGISTRY_REPUBLISH_PERIOD_SECONDS
    assert floor is not bus_health.LWW_FULL_SET_FLOOR


def test_the_registry_mirrors_name_archivers_constants_and_movers() -> None:
    """A named source is not enough: name its movers (CannObserv/broker#42).
    The override survives under the floor, where it can raise the cap only."""
    module = "``src/core/changes/registry_snapshot.py``"
    expected = {
        "REGISTRY_PRODUCER_MAXLEN": (
            "``DEFAULT_REGISTRY_STREAM_MAXLEN``",
            "``ARCHIVER_REGISTRY_STREAM_MAXLEN``",
        ),
        "REGISTRY_RETAINED_FULL_SETS": ("``RETAINED_FULL_SETS``", "No mover but a commit"),
        "REGISTRY_REPUBLISH_PERIOD_SECONDS": (
            "``DEFAULT_SNAPSHOT_INTERVAL_SECONDS``",
            "``ARCHIVER_REGISTRY_SNAPSHOT_INTERVAL``",
        ),
    }
    for name, (constant, mover) in expected.items():
        docstring = " ".join(_constant_docstring(name).split())
        assert constant in docstring, name
        assert module in docstring, name
        assert mover in docstring, name
    assert "it can raise the cap, never drop it" in " ".join(
        _constant_docstring("REGISTRY_PRODUCER_MAXLEN").split()
    )


def test_the_registry_age_threshold_is_two_periods() -> None:
    """One hourly snapshot named once; 2x its silence is a producer down."""
    assert REGISTRY_WARN_LAST_ENTRY_AGE_SECONDS == 2 * REGISTRY_REPUBLISH_PERIOD_SECONDS


def test_the_registry_before_archivers_first_trim_is_a_length_finding() -> None:
    """Broker deploys first, so until Archiver's first publish under the new
    cap the 50k-era stream sits over the 1,100 ceiling. The span reads a set
    of about 5 (older, smaller sets), so the default governs: the change
    landing, reported every tick until the trim."""
    (finding,) = evaluate_stream(
        _check_for(INFO_REGISTRY), length=7_596, now_ms=_NOW_MS, **_registry_spanning(1_503)
    )
    assert finding.check == "stream-length"
    assert "exceeds 1100" in finding.message


def test_the_registry_after_archivers_one_time_trim_is_quiet() -> None:
    """`MAXLEN ~ 1000` with 100-entry nodes leaves 1,000 to about 1,100, about
    48 hourly periods at ~21 an hour. Neither the ceiling nor `entries-removed`
    speaks: the stream ends at or over the default it is scoped by."""
    check = _check_for(INFO_REGISTRY)
    assert evaluate_stream(check, length=1_050, now_ms=_NOW_MS, **_registry_spanning(48)) == []
    assert (
        _registry_continuity(
            entries_added=10_222,
            entries_added_prev=10_201,
            length=1_050,
            length_prev=7_596,
            max_deleted_entry_id="0-0",
        )
        == []
    )


def test_a_registry_set_past_100_raises_its_threshold() -> None:
    """From 100 entries a set the floor governs: a 150-item set is capped at
    1,500, and `MAXLEN ~` overshoots by under a node. A ceiling left at 1,100
    would call that broken every tick (CannObserv/broker#44)."""
    check = _check_for(INFO_REGISTRY)
    assert evaluate_stream(check, length=1_560, now_ms=_NOW_MS, **_registry_spanning(10)) == []
    (finding,) = evaluate_stream(check, length=41 * 150, now_ms=_NOW_MS, **_registry_spanning(40))
    assert "full-set floor" in finding.message


def test_a_registry_trim_at_its_floored_cap_is_not_entries_removed() -> None:
    """Scoped by the default, not the floored cap: the set read off this
    stream counts deltas and per-deploy sets, so it reads high, and a scope
    raised by it would put every hourly trim under it."""
    assert (
        _registry_continuity(
            entries_added=90_150,
            entries_added_prev=90_000,
            length=1_500,
            length_prev=1_590,
            max_deleted_entry_id="0-0",
        )
        == []
    )


def test_entries_added_going_backwards_is_a_reset() -> None:
    """The signal that actually separates the two.

    `entries-added` is monotonic for the life of a stream object: a trim removes
    entries while it keeps climbing. It can only fall if the stream was
    destroyed and recreated - which is what a FLUSHDB, a FLUSHALL, a restore
    from a stale snapshot, or a DEL followed by a fresh XADD all look like from
    here.
    """
    findings = bus_health.evaluate_stream_continuity(
        _check_for(CONTENT_FETCH),
        entries_added=30,
        entries_added_prev=948,
        length=30,
        length_prev=948,
    )
    assert [f.check for f in findings] == ["stream-reset"]
    assert "948" in findings[0].message and "30" in findings[0].message


def test_a_never_trimmed_stream_must_never_shrink() -> None:
    """The cheap floor, for the streams where any decrease is a fault by
    definition. `content.replicate` is carved out of every trim path, so nothing
    legitimate can shorten it - and it is the least tolerant stream on the bus."""
    findings = bus_health.evaluate_stream_continuity(
        _check_for(CONTENT_REPLICATE),
        entries_added=40,
        entries_added_prev=40,
        length=12,
        length_prev=40,
    )
    assert [f.check for f in findings] == ["stream-shrank"]


def test_continuity_needs_a_previous_tick() -> None:
    """First tick after a deploy, a state-file loss, or a new stream. Nothing to
    compare against is not a finding - the two-tick pending rule takes the same
    position for the same reason."""
    assert (
        bus_health.evaluate_stream_continuity(
            _check_for(CONTENT_FETCH),
            entries_added=30,
            entries_added_prev=None,
            length=30,
            length_prev=None,
        )
        == []
    )


async def test_collect_detects_a_wiped_stream_across_ticks(fake_redis, tmp_path) -> None:
    """End to end against a real stream object, because the whole check rests on
    what `XINFO STREAM` reports for `entries-added` after a recreate."""
    for _ in range(5):
        await fake_redis.xadd(CONTENT_FETCH, {"k": "v"})
    _, state = await collect_broker_findings(fake_redis, previous_state={})

    await fake_redis.delete(CONTENT_FETCH)  # the wipe
    await fake_redis.xadd(CONTENT_FETCH, {"k": "v"})

    findings, _ = await collect_broker_findings(fake_redis, previous_state=state)
    assert any(f.check == "stream-reset" and f.subject == CONTENT_FETCH for f in findings)


async def test_continuity_state_survives_a_broker_outage(fake_redis, tmp_path) -> None:
    """An unreachable broker must not reset the baseline, or the tick after an
    outage compares against nothing and a wipe during the outage goes unseen.
    Same contract the pending counters already have."""

    class DownRedis:
        def __getattr__(self, _name):
            async def _raise(*a, **kw):
                raise OSError("down")

            return _raise

    for _ in range(5):
        await fake_redis.xadd(CONTENT_FETCH, {"k": "v"})
    _, state = await collect_broker_findings(fake_redis, previous_state={})
    assert any(k.startswith("@") for k in state)

    _, after_outage = await collect_broker_findings(DownRedis(), previous_state=state)
    assert after_outage == state


# --- the backup, and the persistence that feeds it (CannObserv/broker#4) ---
#
# src/broker/backup.py writes a state file; the probe reads it and turns
# silence into a finding, the same way the co-status check-in turned the probe's
# own silence into one. Three states matter: no success on record, a success
# too old, and a failure newer than the last success. A fourth is the
# snapshot's own age - the job can succeed hourly while shipping the same file.

_T0 = datetime(2026, 9, 10, 16, 0, tzinfo=UTC)


def _backup_state(**overrides) -> dict:
    state = {
        "last_success_at": "2026-09-10T15:00:03Z",
        "snapshot_at": "2026-09-10T14:55:11Z",
        "object": "gs://b/co-broker/20260910T145511Z.rdb.gz",
        "outcome": "uploaded",
    }
    state.update(overrides)
    return state


def test_backup_fresh_is_healthy() -> None:
    assert evaluate_backup(_backup_state(), now=_T0) == []


def test_backup_never_run_on_an_installed_unit_is_a_finding() -> None:
    """The state directory exists (systemd made it on first start) but no state
    was ever written: the unit is installed and has never completed a run."""
    (finding,) = evaluate_backup(None, now=_T0, installed=True)
    assert finding.check == "backup"
    assert "never" in finding.message


def test_backup_absent_where_the_unit_is_not_installed_is_not_a_finding() -> None:
    """Dev clones, CI, and a node whose backup is not wired yet. No state
    directory means no unit; that is a deploy checklist item, not a probe
    finding every ten minutes."""
    assert evaluate_backup(None, now=_T0, installed=False) == []


def test_backup_stale_success_is_a_finding() -> None:
    late = _T0 + timedelta(seconds=BACKUP_WARN_MAX_AGE_SECONDS + 1)
    (finding,) = evaluate_backup(_backup_state(), now=late)
    assert finding.check == "backup"
    assert "last successful backup" in finding.message


def test_backup_failure_newer_than_success_is_a_finding() -> None:
    state = _backup_state(last_failure_at="2026-09-10T15:30:00Z", last_error="NotFound: bucket")
    (finding,) = evaluate_backup(state, now=_T0)
    assert finding.check == "backup"
    assert "NotFound: bucket" in finding.message


def test_backup_old_failure_before_a_newer_success_is_not_a_finding() -> None:
    state = _backup_state(last_failure_at="2026-09-10T14:30:00Z", last_error="transient")
    assert evaluate_backup(state, now=_T0) == []


def test_backup_corrupt_state_reads_as_never_run() -> None:
    (finding,) = evaluate_backup({"last_success_at": "not a time"}, now=_T0)
    assert finding.check == "backup"


def test_persistence_healthy() -> None:
    info = {
        "rdb_last_bgsave_status": "ok",
        "aof_last_write_status": "ok",
        "aof_last_bgrewrite_status": "ok",
    }
    assert evaluate_persistence(info, now=_T0) == []


@pytest.mark.parametrize(
    "field", ["rdb_last_bgsave_status", "aof_last_write_status", "aof_last_bgrewrite_status"]
)
def test_persistence_error_is_a_finding(field: str) -> None:
    """A failed BGSAVE is the backup's blind spot seen from the other side: the
    file the job ships stops changing. A failed AOF write is worse. Both are one
    INFO section the probe already pays for."""
    info = {
        "rdb_last_bgsave_status": "ok",
        "aof_last_write_status": "ok",
        "aof_last_bgrewrite_status": "ok",
        field: "err",
    }
    (finding,) = evaluate_persistence(info, now=_T0)
    assert finding.check == "persistence"
    assert field in finding.message


def test_persistence_missing_fields_are_not_findings() -> None:
    """fakeredis and a server without the section: a probe limitation, not a fault."""
    assert evaluate_persistence({}, now=_T0) == []


_OK = {
    "rdb_last_bgsave_status": "ok",
    "aof_last_write_status": "ok",
    "aof_last_bgrewrite_status": "ok",
}


def test_persistence_overdue_save_is_a_finding() -> None:
    """The backup's blind spot, seen from the server: changes have been waiting
    longer than any `save` rule should allow, so dump.rdb - and therefore every
    hourly backup - is the same stale file. Read from INFO rather than from the
    backup's state file, because only the server can tell "nothing to save"
    from "not saving"."""
    info = {
        **_OK,
        "rdb_changes_since_last_save": 5,
        "rdb_last_save_time": int((_T0 - timedelta(hours=4)).timestamp()),
    }
    (finding,) = evaluate_persistence(info, now=_T0)
    assert finding.check == "persistence"
    assert "5 changes" in finding.message
    assert "backup" in finding.message


def test_persistence_idle_server_is_not_overdue() -> None:
    """No changes means no save is due, however old the last one is. The
    state-side rule this replaced would have called an idle broker broken."""
    info = {
        **_OK,
        "rdb_changes_since_last_save": 0,
        "rdb_last_save_time": int((_T0 - timedelta(hours=10)).timestamp()),
    }
    assert evaluate_persistence(info, now=_T0) == []


def test_persistence_recent_save_with_pending_changes_is_not_overdue() -> None:
    info = {
        **_OK,
        "rdb_changes_since_last_save": 500,
        "rdb_last_save_time": int((_T0 - timedelta(minutes=10)).timestamp()),
    }
    assert evaluate_persistence(info, now=_T0) == []


def test_each_persistence_condition_is_its_own_fault() -> None:
    """The fault key is `check:subject` (#84). On one shared `redis` subject, an
    AOF write going `err` - a broker about to refuse writes - while an overdue
    save was already open would not move the key, and would report nothing.
    Each condition names the INFO field it fired on."""
    info = {
        "rdb_last_bgsave_status": "err",
        "aof_last_write_status": "err",
        "aof_last_bgrewrite_status": "err",
        "rdb_changes_since_last_save": 5,
        "rdb_last_save_time": int((_T0 - timedelta(hours=4)).timestamp()),
    }
    assert [f.subject for f in evaluate_persistence(info, now=_T0)] == [
        "rdb_last_bgsave_status",
        "aof_last_write_status",
        "aof_last_bgrewrite_status",
        "rdb_changes_since_last_save",
    ]


async def test_run_once_reports_the_backup_when_told_where_its_state_is(
    fake_redis, tmp_path
) -> None:
    state_path = tmp_path / "backup" / "state.json"
    state_path.parent.mkdir()
    state_path.write_text(json.dumps(_backup_state(last_success_at="2026-01-01T00:00:00Z")))
    findings = await bus_health.run_once(
        fake_redis,
        state_path=tmp_path / "state.json",
        disk_usage=_healthy_disk,
        backup_state_path=state_path,
    )
    assert any(f.check == "backup" for f in findings)


async def test_run_once_treats_a_missing_state_directory_as_not_installed(
    fake_redis, tmp_path
) -> None:
    findings = await bus_health.run_once(
        fake_redis,
        state_path=tmp_path / "state.json",
        disk_usage=_healthy_disk,
        backup_state_path=tmp_path / "absent" / "state.json",
    )
    assert not any(f.check == "backup" for f in findings)


async def test_run_once_skips_the_backup_check_when_not_told(fake_redis, tmp_path) -> None:
    """Dev and CI run the probe with no backup unit beside it; only the deployed
    unit passes the path."""
    findings = await bus_health.run_once(
        fake_redis, state_path=tmp_path / "state.json", disk_usage=_healthy_disk
    )
    assert not any(f.check == "backup" for f in findings)


def test_main_passes_the_backup_state_path_through(stub_main_deps, monkeypatch) -> None:
    seen: dict = {}

    async def _spy_run_once(client, **kwargs):
        seen.update(kwargs)
        return []

    monkeypatch.setattr(bus_health, "run_once", _spy_run_once)
    argv = ["--state-file", str(stub_main_deps.state_file), "--backup-state-file", "/x/state.json"]
    assert bus_health.main(argv) == 0
    assert seen["backup_state_path"] == Path("/x/state.json")


# --- the doc pointer a finding hands its reader ---

_DOC_POINTER = re.compile(r'docs/(?P<doc>[A-Z][A-Z-]*\.md), "(?P<title>[^"]+)"')
_DOCS = Path(__file__).resolve().parent.parent / "docs"


def _section_body(doc: Path, title: str) -> str:
    """The first prose under the heading starting ``title``, blank lines skipped."""
    lines = doc.read_text().splitlines()
    start = next(
        i
        for i, line in enumerate(lines)
        if line.startswith("#") and line.lstrip("#").strip().replace("`", "").startswith(title)
    )
    return next((line for line in lines[start + 1 :] if line.strip()), "")


def _headings(doc: Path) -> list[str]:
    """Markdown headings, backticks dropped, skipping fenced code - whose `#`
    lines are shell comments, and one could otherwise stand in for a heading."""
    headings, fenced = [], False
    for line in doc.read_text().splitlines():
        if line.startswith("```"):
            fenced = not fenced
        elif not fenced and line.startswith("#"):
            headings.append(line.lstrip("#").strip().replace("`", ""))
    return headings


async def _finding_with_a_doc_pointer(fake_redis, check: str) -> bus_health.Finding:
    if check == "eviction-policy":
        (finding,) = evaluate_memory(used_memory=100, maxmemory=1000, policy="volatile-lru")
        return finding
    previous_state: dict[str, int] = {}
    if check == "group-undelivered":
        # a group at 0-0 on a stream holding one entry older than the threshold:
        # behind by position, delivered nothing, so pending stays at the healthy 0
        stale = int(time.time() * 1000) - int(
            (bus_health.GROUP_WARN_UNDELIVERED_AGE_SECONDS + 60) * 1000
        )
        await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"}, id=f"{stale}-0")
        await fake_redis.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")
    elif check == "dlq":
        await fake_redis.xadd("content.revisions.dlq", {"k": "v"})
    elif check == "dlq-unobserved":
        dlq = "content.fetch.dlq"
        for _ in range(3):
            await fake_redis.xdel(dlq, await fake_redis.xadd(dlq, {"k": "v"}))
        previous_state[CONTINUITY_ENTRIES_KEY.format(topic=dlq)] = 1
    elif check == "group-missing":
        await fake_redis.xadd(CONTENT_REVISIONS, {"k": "v"})
    elif check == "pending-age":
        (finding,) = bus_health.evaluate_pending_age(
            _REVISIONS,
            _PROVISIONER,
            oldest=bus_health.OldestPending("1000-0", "c", 2),
            pending=1,
            now_ms=int(time.time() * 1000),
        )
        return finding
    findings, _ = await collect_broker_findings(fake_redis, previous_state=previous_state)
    return next(f for f in findings if f.check == check)


@pytest.mark.parametrize(
    "check",
    [
        "eviction-policy",
        "dlq",
        "dlq-unobserved",
        "group-missing",
        "group-undelivered",
        "pending-age",
    ],
)
async def test_the_doc_section_a_finding_points_at_exists(fake_redis, check) -> None:
    """A finding that says ``see docs/X.md, "Title"`` is the operator's first
    step, and the only one this repo writes for them at the moment it matters.

    These pointers are prose inside f-strings, so nothing else checks them: the
    2026-09-11 split of STREAMS.md moved the section the eviction-policy finding
    names, and its message was retargeted by hand. The next split will not
    necessarily be done by someone who greps for it.

    Every check that carries one is listed, which is the property that matters:
    the 2026-09-22 split of BUS-HEALTH.md moved the section `group-undelivered`
    names, and `group-undelivered` was the one check missing from this list.
    """
    finding = await _finding_with_a_doc_pointer(fake_redis, check)
    pointers = _DOC_POINTER.findall(finding.message)
    assert pointers, f"{check} carries no docs pointer: {finding.message}"
    for doc, title in pointers:
        path = _DOCS / doc
        assert path.is_file(), f"{check} points at docs/{doc}, which does not exist"
        assert any(h.startswith(title) for h in _headings(path)), (
            f"{check} points at docs/{doc}, {title!r} - no heading there starts that way"
        )
        # A split leaves a stub heading behind so inbound links resolve, which
        # satisfied the check above while the operator landed on a redirect:
        # the 2026-09-29 split of STREAMS.md did exactly that to the DLQ findings.
        assert not _section_body(path, title).startswith("Moved to"), (
            f"{check} points at docs/{doc}, {title!r}, which is a moved-section stub - "
            "point it at where the section went"
        )
