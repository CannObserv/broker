"""The per-service ACL users must parse, and must say what CannObserv/broker#2 decided.

The file is `deploy/redis-acl.conf`, installed as `/etc/valkey/users.acl`. These
tests exist because every mistake this file can make is quiet:

- **A syntax error is a cutover-window discovery.** `aclfile` is an immutable
  config, so enabling it costs a restart of an instance three services depend on
  - the worst possible place to learn that a line does not parse. The load test
  below turns that into a test failure on a throwaway server.
- **A typo in a key pattern denies silently.** `~content.revision` grants nothing
  and looks right. Every pattern is therefore checked against co-core's stream
  constants rather than read.
- **A missing command grant degrades quietly.** `+info` and `+ping` were both
  absent from the draft, and both fail in ways that read as something else - a
  warn-only version check going blind, and idle-connection health checks failing.

The one mistake these cannot catch is a grant that is too *wide*, which is why
the archiver/`content.blobs` assertion is written as an explicit denial rather
than as a property of the pattern list.
"""

import contextlib
import fnmatch
import re
import subprocess
import time
from pathlib import Path

import pytest
import redis as redis_pkg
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
    dlq_name,
    group_name,
    stream_kind,
)

from src.broker import backup
from src.broker.bus_health import (
    CHANGES_PRODUCER_MAXLEN,
    DLQ_DRAINERS,
    LWW_PRODUCER_MAXLEN,
    REGISTRY_PRODUCER_MAXLEN,
    STREAM_CHECKS,
    probe_client,
)
from tests.canonical import CANONICAL_STREAMS
from tests.deploy.conftest import ACL_FILE, PASSWORD, SERVICE_USERS, parse_users, split_rules

# Patterns that are legitimately not a canonical stream or its DLQ.
# `*.dlq` is the backstop's disposal pattern: it names every dead-letter queue,
# including the ones nobody declared, which is the whole point of a backstop.
NON_STREAM_PATTERNS = frozenset({"*", "*.dlq", "replicator:cmd:*", "probe.*", "replicator.itest.*"})

# The command streams, derived from co-core's taxonomy over a stream set that is
# itself derived (tests/canonical.py - until CannObserv/broker#64 a hand list,
# which let content.persist in past this comment with every test green), so
# one added upstream fails ``test_a_command_stream_has_one_probed_group_and_its_
# consumer_holds_the_group_commands`` here rather than wedging a loop on the node.
COMMAND_STREAMS = tuple(s for s in sorted(CANONICAL_STREAMS) if stream_kind(s) == "command")


def probed_consumers(topic: str) -> frozenset[str]:
    """The services whose groups the probe watches on ``topic`` - one per
    consuming service, so several on a broadcast stream (CannObserv/broker#78).

    Read off ``STREAM_CHECKS`` - each group is derived there through co-core's
    ``group_name``, so its first segment is the service - rather than off the
    inventory's consumer cell, which is prose.
    """
    check = next((c for c in STREAM_CHECKS if c.topic == topic), None)
    if check is None:
        return frozenset()
    return frozenset(g.name.partition(".")[0] for g in check.groups)


# The command streams replicator is the worker pool for, which is what makes
# its dedupe keyspace plural. Until CannObserv/broker#62 this was every command
# stream, because replicator consumed every one; `content.process` is the
# third and processor's (observo's until CannObserv/broker#75), so the set is
# now derived from who the probe says consumes each rather than from the kind
# alone - a fourth command stream still cannot arrive without a grant or a red
# test, whoever consumes it.
REPLICATOR_COMMAND_STREAMS = tuple(
    topic for topic in COMMAND_STREAMS if probed_consumers(topic) == {"replicator"}
)

# What co-core-aio's group consumer issues on the stream it consumes: the
# blocking read, the ack, the reclaim and the create-with-MKSTREAM
# (`AsyncBusConsumer`). The dead-letter write is a selector, not a root grant.
GROUP_CONSUMER_COMMANDS = ("+xreadgroup", "+xack", "+xautoclaim", "+xgroup|create")

#: The cluster stream inventory, whose producer column says who may publish what.
STREAMS_MD = Path(__file__).resolve().parents[2] / "docs" / "STREAMS.md"

#: The units this repo ships. What `brokeradmin` is USED for by a process is in
#: here; its other two callers - an operator at a `redis-cli`, and the deploy
#: tests in this directory - are ones no source tree can show.
BROKER_SOURCE = Path(__file__).resolve().parents[2] / "src" / "broker"

# A stand-in for the ULID replicator puts in the last segment. Any value works -
# what is under test is the namespace before it.
SAMPLE_COMMAND_ID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"


def dedupe_key(topic: str, command_id: str) -> str:
    """Replicator's de-duplication key for a command on ``topic``.

    ``replicator:cmd:<stream suffix>:<command_id>`` - and the suffix is the same
    one co-core's ``group_name`` puts after the service, so ``content.fetch``
    gives both ``replicator.fetch`` and ``replicator:cmd:fetch:<id>``. Derived
    through that helper rather than spelled, for the reason cannobserv#384
    exists - though note what that does and does not buy here: the grant is now
    the whole ``replicator:cmd:*`` namespace, so no change to the suffix
    derivation can make the pattern tests below go red. What they still catch is
    the grant being re-narrowed to one segment, which is the regression
    broker#9 was.

    The keys themselves are Replicator's, documented in its
    ``docs/CONVENTIONS.md``; the inventory row is in ../docs/STREAMS.md.
    """
    _service, _, suffix = group_name(topic, "replicator").partition(".")
    return f"replicator:cmd:{suffix}:{command_id}"


def admits(patterns: set[str], key: str) -> bool:
    """Whether any granted ``~pattern`` admits ``key``.

    ``fnmatch`` rather than Redis's own matcher, which is only reachable from a
    running server - so the live test below is what proves this approximation
    honest. Both patterns in play here use ``*`` and nothing else.
    """
    return any(fnmatch.fnmatchcase(key, pattern) for pattern in patterns)


@pytest.fixture(scope="module")
def users() -> dict[str, list[str]]:
    return parse_users(ACL_FILE.read_text())


# Redis spells a key grant four ways, and only one of them starts with `~`:
# `allkeys` is `~*` by another name, and `%R~`, `%W~` and `%RW~` are read-only,
# write-only and read-write selectors over the same glob. Any of them would be
# invisible to a `startswith("~")` filter - which would make every assertion in
# this file that reads "user X cannot name pattern P" pass while X names it, and
# would hide a typo'd `%R~content.revision` from
# `test_every_key_pattern_names_a_real_stream`.
_KEY_RULE = re.compile(r"^(?:%(?:R|W|RW)?)?~(?P<pattern>.+)$")


def key_patterns(rules: list[str]) -> set[str]:
    patterns = {"*"} if "allkeys" in rules else set()
    root, selectors = split_rules(rules)
    # Selector patterns count. A selector is a narrower grant than a root rule -
    # it carries its own command list - but it is still a pattern this user can
    # NAME, and every assertion below that a user cannot reach a key has to mean
    # "by any route". `root_key_patterns` is for the few places the distinction
    # is the point.
    for rule in [*root, *(r for selector in selectors for r in selector)]:
        match = _KEY_RULE.match(rule)
        if match:
            patterns.add(match.group("pattern"))
    return patterns


def root_key_patterns(rules: list[str]) -> set[str]:
    """Only the patterns on the root permission set, ignoring selectors."""
    root, _ = split_rules(rules)
    return key_patterns(root)


def selector_patterns(rules: list[str], command: str) -> set[str]:
    """The key patterns of every selector granting ``command``.

    Empty when no selector grants it, which is the state every user but two is
    in and the state this helper must not make look like a grant.
    """
    _root, selectors = split_rules(rules)
    return {
        match.group("pattern")
        for selector in selectors
        if command in selector
        for rule in selector
        if (match := _KEY_RULE.match(rule))
    }


def reaches(rules: list[str], command: str, key: str) -> bool:
    """Whether ``command`` may be issued on ``key``, by any route.

    The root's commands on the root's patterns, or any selector granting the
    command on its own. Since CannObserv/broker#43 most of what a service reads
    is a selector, so "holds the command" and "can name the key" no longer
    combine into "can issue it there" - the two halves have to come from the
    same permission set.
    """
    root, _ = split_rules(rules)
    return (command in root and admits(root_key_patterns(rules), key)) or admits(
        selector_patterns(rules, command), key
    )


def granted_commands(rules: list[str]) -> set[str]:
    """Every `+command` a user holds, by any route.

    Selector commands count. A selector is the narrower grant - it carries its
    own key patterns - but the question this answers is what the credential can
    ISSUE, and on a `*.dlq` key it can issue both of its selector's commands.

    `allcommands` is `+@all` by another name, the way `allkeys` is `~*` above,
    and it is the form a rule widened by hand takes. Translated rather than
    skipped: a `startswith("+")` filter alone returns the empty set for the one
    rule that grants everything, which would make a caller reading "which
    commands does this user hold" pass on exactly the rule it exists to catch.
    """
    root, selectors = split_rules(rules)
    commands = {"+@all"} if "allcommands" in rules else set()
    return commands | {
        rule
        for rule in [*root, *(r for selector in selectors for r in selector)]
        if rule.startswith("+")
    }


def stanza(name: str) -> str:
    """The comment block immediately above `user <name>`.

    This file's prose about one user, which is where a grant is explained if it
    is explained anywhere. Contiguous `#` lines, so a stanza cannot run back
    past the previous user's rule and borrow its reasons.
    """
    lines = ACL_FILE.read_text().splitlines()
    (index,) = (i for i, line in enumerate(lines) if line.startswith(f"user {name} "))
    start = index
    while start and lines[start - 1].startswith("#"):
        start -= 1
    return "\n".join(lines[start:index])


def issued_in_src(command: str) -> bool:
    """Whether anything in `src/broker/` calls `command`.

    Every module, not the probe alone: `backup.py` holds no Redis credential at
    all and `restore.py` talks to files, so naming this for the probe would
    claim more than it reads. What it supports is the narrower claim the file
    makes - that nothing this repo RUNS issues the command.

    redis-py lowercases a command and replaces the container's `|` with `_`
    (`+config|get` -> `config_get`), and a container granted whole takes a
    suffix per subcommand (`+xinfo` -> `xinfo_stream`, `xinfo_groups`), so the
    match is on the prefix.

    A text search rather than a call graph, and its imprecision runs one way
    only: a command name that is also an ordinary Python method (`Path.exists`)
    reads as issued, so the worst it can do is stop asking a grant to explain
    itself. It cannot fail a grant the probe really uses.
    """
    method = command.removeprefix("+").replace("|", "_")
    call = re.compile(rf"\.{method}[a-z_]*\(")
    return any(
        call.search(line)
        for path in BROKER_SOURCE.glob("*.py")
        # `logger.info` is a log line, not the INFO command.
        for line in path.read_text().splitlines()
        if "logger." not in line
    )


# --- what the file says ---


def test_no_password_is_committed(users) -> None:
    """Every credential is a placeholder substituted at install time. A real one
    here is readable by everyone with repo access, which is a strictly larger set
    than everyone with root on the broker."""
    for name, rules in users.items():
        for rule in rules:
            if rule.startswith(">"):
                assert re.fullmatch(r"__[A-Z]+_PW__", rule[1:]), f"{name}: {rule!r}"


def test_archiver_cannot_name_content_blobs(users) -> None:
    """The single omission this whole file exists for.

    The `content.blobs` boundary was an unqualified role rule in archiver's own
    guidelines - documentation, enforceable by nobody. Omitting the pattern is
    what makes the broker refuse. Asserted as an explicit denial rather than as a
    property of the list, because the failure being guarded is somebody adding it
    back for a plausible-sounding reason.
    """
    assert CONTENT_BLOBS not in key_patterns(users["archiver"])
    assert dlq_name(CONTENT_BLOBS) not in key_patterns(users["archiver"])


def test_every_key_pattern_names_a_real_stream(users) -> None:
    """A typo denies silently: `~content.revision` grants nothing and reads
    right. Checked against co-core's constants, so a stream renamed upstream
    fails here rather than at a cutover."""
    allowed = CANONICAL_STREAMS | {dlq_name(s) for s in CANONICAL_STREAMS} | NON_STREAM_PATTERNS
    for name, rules in users.items():
        unknown = key_patterns(rules) - allowed
        assert not unknown, f"{name} names patterns that are not streams: {sorted(unknown)}"


def test_replicator_can_name_every_dedupe_namespace(users) -> None:
    """The dedupe keyspace is **per command stream**, and the draft granted one.

    CannObserv/broker#9 records what these keys are: `replicator:cmd:<stream>:
    <command_id>`, written after a handler completes and read by an `EXISTS`
    *before* the next one runs. There is one namespace per command stream, so
    then there were two - `fetch` and `replicate` - and the tracked grant named
    only `~replicator:cmd:fetch:*`.

    That was correction eleven in its key-pattern form. The command inventory
    was read off the wire, and the replicate loop had never completed a command
    (no alias table was provisioned), so its namespace was **empty rather than
    absent** and nothing could have observed the gap. Its first command would
    have been denied at the `EXISTS`, a NOPERM replicator#82 classifies
    transient, and the loop would have backed off and retried forever without
    ever running a handler: nothing lost, nothing progressing. That command came
    the same day under broker#7, after the fix, and the loop has completed them
    since 2026-09-11.

    Asserted over the streams the probe says replicator consumes rather than
    over the two names, so a command stream given to replicator cannot arrive
    without either a grant or a red test. The third command stream did arrive -
    `content.process`, CannObserv/broker#62 - and its worker pool is processor
    (CannObserv/broker#75), which keeps no dedupe keys: its writes are content-addressed and
    write-if-absent, so a redelivery is idempotent by construction and needs no
    key here (../docs/NON-STREAM-KEYS.md). Over every
    command stream this would demand a namespace nothing writes. The fourth,
    `content.persist` (CannObserv/broker#64), is replicator's again, and its
    `persist` namespace joined this assertion through the probe row with no
    edit here - the derivation doing what the hand list could not.
    """
    patterns = key_patterns(users["replicator"])
    assert REPLICATOR_COMMAND_STREAMS, "the probe watches no replicator group on a command stream"
    for topic in REPLICATOR_COMMAND_STREAMS:
        key = dedupe_key(topic, SAMPLE_COMMAND_ID)
        assert admits(patterns, key), (
            f"replicator cannot name {key!r} - the dedupe write and the EXISTS "
            f"before {topic}'s handler are both denied"
        )


def test_no_other_user_can_name_the_dedupe_keyspace(users) -> None:
    """They are Replicator's private state, and the broker's own sweep does not
    want them: `brokeradmin` holds `~*` for `INFO` and the DLQ scan, and that is
    the one exception. A second service naming this pattern would be reaching
    into another's dedupe window.

    Over every namespace replicator writes rather than the first, for the
    reason the test above is written over the probe's group rows: a grant
    reaching into one segment is exactly the shape of mistake broker#9
    corrected, and checking only ``fetch`` would miss its mirror image.
    """
    assert REPLICATOR_COMMAND_STREAMS, "the probe watches no replicator group on a command stream"
    for name, rules in users.items():
        if name in {"replicator", "brokeradmin", "acladmin", "default"}:
            continue
        for topic in REPLICATOR_COMMAND_STREAMS:
            key = dedupe_key(topic, SAMPLE_COMMAND_ID)
            assert not admits(key_patterns(rules), key), f"{name} can name {key!r}"


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_service_users_can_read_the_version_and_answer_a_health_check(users, user) -> None:
    """Both were missing from the draft, and both fail as something else.

    `check_redis_floor.sh` reads `redis_version` (an `INFO server`) at each
    service's ExecStartPre and is warn-only, so without `+info` it degrades to
    "broker unreachable?" on every start, forever - the exact silent-blinding
    that CannObserv/archiver#195 already cost this cohort once, arriving by a
    different route. And redis-py's `health_check_interval` issues `PING` on idle
    connections; `PING` is an ordinary command subject to ACL, so without it the
    mechanism that exists to notice a dead connection is the thing that dies.
    """
    assert "+info" in users[user]
    assert "+ping" in users[user]


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_dlq_writer_can_also_drain_it(users, user) -> None:
    """CannObserv/broker#1 Phase 5 moved DLQ triage from archiver to each
    stream's own consumer, and the draft predates that. Draining is *audit, back
    up, dispose* - a user that can `XADD` a DLQ but not read or dispose of it can
    create a queue it is then unable to empty.

    Disposal is `+xtrim` **or** `+xdel`. The draft said trim, and until
    CannObserv/broker#59 every writer held both; archiver's triage
    (CannObserv/archiver#238) disposes by `XDEL` of the ids an operator named and
    never trims, because an `XTRIM MINID` boundary chosen after the read also
    removes an entry that landed during it. Either command empties the queue,
    which is the property this asks for.

    Asked of the **selectors** rather than of the root rules, since broker#14
    took both commands off every root permission set: on the root they applied
    to every pattern the user holds, including the streams it only reads.

    The audit is `XLEN` and `XRANGE`, asked queue by queue since the reads
    became selectors too (CannObserv/broker#43). `XINFO STREAM` was on this
    list for the boundary of an `XTRIM MINID`, which only `acladmin`'s backstop
    drain takes; every drainer's triage reads the entries and deletes the ids
    it read (CannObserv/archiver#238, CannObserv/replicator#129).
    """
    queues = [p for p in key_patterns(users[user]) if p.endswith(".dlq")]
    if not queues:
        # provisioner keeps none by its owner's choice (CannObserv/broker#78):
        # then nothing may name it a queue's drainer either.
        owed = sorted(q for q, drainer in DLQ_DRAINERS.items() if drainer == user)
        assert not owed, f"{user} writes no DLQ and is named the drainer of {owed}"
        return
    for queue in queues:
        for command in ("+xrange", "+xlen"):
            assert reaches(users[user], command, queue), (
                f"{user} cannot drain {queue}, which it writes: missing {command} there"
            )
    disposable = selector_patterns(users[user], "+xtrim") | selector_patterns(users[user], "+xdel")
    for queue in queues:
        assert admits(disposable, queue), (
            f"{user} can neither XTRIM nor XDEL {queue}, which it writes"
        )


# --- what each service may PUBLISH (CannObserv/broker#14) ---
#
# A Redis ACL key pattern applies to every command the user holds, so until
# broker#14 a root `+xadd` beside the patterns a service needs to *read* made
# every consumer on this bus able to forge its own work. Measured against the
# real ACL then: every stream but `info.changes` had exactly one unintended
# writer, and it was always the consumer.

PRODUCER_CELL = 1
"""The ``Producer → consumer`` column of the *Streams on this broker* table."""

NEVER_XTRIMMED = "**Never XTRIMmed"
"""The phrase a row of that table carries when no identity may ``XTRIM`` it."""

NO_RETENTION_CAP = "**No retention cap"
"""The phrase a row of that table carries when nothing trims it at all."""


def inventory_rows() -> dict[str, list[str]]:
    """``stream -> its cells`` in the *Streams on this broker* table.

    The first row naming each canonical stream, so a later table that mentions
    one in its first column cannot shadow the inventory's row.
    """
    rows: dict[str, list[str]] = {}
    for line in STREAMS_MD.read_text().splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if len(cells) <= PRODUCER_CELL:
            continue
        topic = cells[0].strip("`")
        if topic in CANONICAL_STREAMS and topic not in rows:
            rows[topic] = cells
    return rows


def documented_producers() -> dict[str, frozenset[str]]:
    """``stream -> the services that produce it``, read off ../docs/STREAMS.md.

    Parsed rather than mirrored, for the reason
    ``test_every_connected_participant_is_where_the_docs_say`` parses the
    participants table: the inventory is what an operator reads, and a constant
    beside it in this repo would be a second copy with nothing comparing them.
    The producers are the left half of the ``Producer → consumer`` cell, comma
    separated, with markdown emphasis stripped - ``**Archiver** → Watcher
    *(consumer live)*`` names Archiver.

    A set since CannObserv/broker#93: `content.fetch-policy` was granted to
    Watcher and Archiver both from Archiver's dark build until Watcher's grant
    was withdrawn at the jump (CannObserv/broker#95). Every stream names one
    today; the set stays for the next handover.
    """
    found: dict[str, frozenset[str]] = {}
    for topic, cells in inventory_rows().items():
        named = cells[PRODUCER_CELL].split("→")[0]
        producers = frozenset(p.strip(" *").lower() for p in named.split(","))
        unknown = sorted(producers - set(SERVICE_USERS))
        assert not unknown, f"{topic}'s producer cell names {unknown}"
        found[topic] = producers
    return found


def documented_never_xtrimmed() -> frozenset[str]:
    """The streams whose inventory row says **Never XTRIMmed**.

    Read off ../docs/STREAMS.md for the reason the producer column is: that
    table is where an operator looks before reaching for the `XTRIM MINID`
    runbook in ../docs/DLQ-DRAINING.md, so it is the copy that has to be right. Two
    reasons put a stream here, and they are different in kind. `content.replicate`
    is a command stream, and a cap deletes commands its group has not been
    delivered. `info.registry` is capped - on every publish, by its producer -
    and any other trim can cut under the floor its consumers boot from
    (CannObserv/broker#34).
    """
    return frozenset(
        topic for topic, cells in inventory_rows().items() if NEVER_XTRIMMED in " | ".join(cells)
    )


def documented_no_retention_cap() -> frozenset[str]:
    """The streams whose inventory row says **No retention cap** - nothing
    trims them, so ``maxmemory`` is their only bound (CannObserv/broker#60)."""
    return frozenset(
        topic for topic, cells in inventory_rows().items() if NO_RETENTION_CAP in " | ".join(cells)
    )


def test_the_probe_and_the_inventory_agree_on_which_streams_have_no_cap() -> None:
    """A length threshold with no cap behind it is what CannObserv/broker#60
    removed: four `content.*` rows borrowed `info.changes`'s 100k, which trims
    nothing else, and would have reported traffic growth as a broken cap.

    Both directions. A row the inventory calls uncapped that still carries a
    threshold is that bug again. A stream the probe leaves unthresholded that
    the inventory does not call uncapped is a cap the probe has stopped
    watching with nothing saying why.
    """
    uncapped = documented_no_retention_cap()
    unthresholded = {c.topic for c in STREAM_CHECKS if c.warn_length is None}
    assert uncapped, "the inventory marks no stream uncapped - has the phrase moved?"
    assert unthresholded == uncapped, (
        f"probe without a length threshold: {sorted(unthresholded)}; inventory rows "
        f"saying {NO_RETENTION_CAP}**: {sorted(uncapped)}"
    )


def test_the_inventory_names_a_producer_for_every_stream() -> None:
    """Static, so a table this file can no longer read fails in CI rather than
    silently reducing every assertion below to a no-op."""
    assert set(documented_producers()) == set(CANONICAL_STREAMS)


KIND_CELL = 2
"""The ``Kind`` column of the *Streams on this broker* table."""


def documented_kinds() -> dict[str, str]:
    """``stream -> the kind its inventory row names``, off ../docs/STREAMS.md.

    The cell's leading word only: some carry prose after it (``fact, broadcast
    - four event types``). The doc spells co-core's ``config_state`` the way
    co-core's own prose does, ``config/state``, so the slash is the one
    spelling folded.
    """
    found: dict[str, str] = {}
    for topic, cells in inventory_rows().items():
        leading = re.match(r"[a-z_/]+", cells[KIND_CELL])
        assert leading, f"{topic}'s kind cell is {cells[KIND_CELL]!r}"
        found[topic] = leading.group().replace("/", "_")
    return found


def test_the_inventory_labels_every_stream_with_co_cores_kind() -> None:
    """CannObserv/broker#96: `info.changes`'s row said `event`, a kind co-core's
    ``StreamKind`` does not have, while ``stream_kind`` gave `fact`. Every row,
    not that one: a stream added upstream (#93 inventories two) cannot be
    written in under a kind the taxonomy lacks, or under the wrong one of its
    three, since kind is what decides group cardinality and whether a DLQ
    exists."""
    documented = documented_kinds()
    assert set(documented) == set(CANONICAL_STREAMS)
    wrong = {t: k for t, k in documented.items() if k != stream_kind(t)}
    assert not wrong, {t: f"{k}, co-core says {stream_kind(t)}" for t, k in wrong.items()}


def test_the_inventory_says_which_streams_are_never_xtrimmed() -> None:
    """The trim tests below read this set, so it has to be the right one.

    Every stream the probe declares ``never_trimmed`` is in it - the probe and
    the inventory describing one stream two ways is a drift with nothing else
    comparing them. And `info.registry` is in it, which is CannObserv/broker#34:
    its retention floor is a consumer boot contract (CannObserv/archiver#141),
    and until that change the row said nothing about retention while the same
    file printed a worked `redis-cli XTRIM` runbook further down. The inventory
    taught the gesture and never said where not to point it.
    """
    never_xtrimmed = documented_never_xtrimmed()
    never_trimmed = {c.topic for c in STREAM_CHECKS if c.never_trimmed}
    assert never_trimmed, "the probe's inventory carves out no stream - has the flag moved?"
    assert never_trimmed <= never_xtrimmed, (
        f"the probe never trims {sorted(never_trimmed - never_xtrimmed)} and the inventory "
        f"row does not say {NEVER_XTRIMMED}**"
    )
    assert INFO_REGISTRY in never_xtrimmed, (
        f"the info.registry row lost {NEVER_XTRIMMED}** - its floor is what consumers boot from"
    )


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_service_can_publish_exactly_the_streams_it_produces(users, user) -> None:
    """The selector, checked against the inventory rather than against itself.

    The sharpest case is `content.replicate`, whose row in ../docs/STREAMS.md
    read "**Never XTRIMmed by Archiver**". That carve-out lived in *archiver's*
    source (`no_trim_topics`, since replaced by the `trim_topics` allowlist in
    CannObserv/archiver#239), so the broker permitted the one thing its own
    inventory says must never happen - and both parties could do it: archiver
    could trim the stream, and so could replicator, whose PEL entries would be
    the ones orphaned.

    Written as a denial as well as a grant, because a too-wide grant is the
    mistake a pattern list cannot show you - the same reason the
    archiver/`content.blobs` assertion is written that way.
    """
    producers = documented_producers()
    publishable = selector_patterns(users[user], "+xadd")
    for topic, producer in sorted(producers.items()):
        if user in producer:
            assert admits(publishable, topic), f"{user} produces {topic} and cannot publish it"
        else:
            assert not admits(publishable, topic), (
                f"{user} can publish {topic}, which {sorted(producer)} produces - "
                f"{user} only consumes it, so this is a consumer that can forge its own work"
            )


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_service_can_publish_the_dead_letter_queues_it_writes(users, user) -> None:
    """The other half of what a service writes, from the assignment that owns it.

    ``DLQ_DRAINERS`` names the stream's own consumer, which is the same service
    whose ``dead_letter()`` copies the frame into the queue - writer and drainer
    are one role split into two words. Conditioned on holding the pattern, like
    the `+xdel` test below: replicator is the prospective drainer of
    `info.changes.dlq` and cannot name `info.changes` at all.
    """
    for dlq, drainer in sorted(DLQ_DRAINERS.items()):
        if drainer != user or dlq not in key_patterns(users[user]):
            continue
        assert admits(selector_patterns(users[user], "+xadd"), dlq), (
            f"{user} dead-letters into {dlq} and cannot write it"
        )


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_service_can_trim_only_what_it_publishes(users, user) -> None:
    """The `+xtrim` half of the column, which the test above asks only of `+xadd`.

    Until CannObserv/broker#34 every service's trim rode the selector its
    publish did, so asking the publish selector covered both. Archiver's now
    split by command, and a `+xtrim` selector of its own is the obvious next
    edit - one naming a stream the service only reads lets a consumer cap it,
    which on a command stream deletes commands its group has not been
    delivered: the hazard `content.replicate` is carved out for, on a stream
    nobody carved out. So a trim grant is held to the publish grant - narrower
    where a row says **Never XTRIMmed**, never wider.
    """
    publishable = selector_patterns(users[user], "+xadd")
    wider = sorted(
        p for p in selector_patterns(users[user], "+xtrim") if not admits(publishable, p)
    )
    assert not wider, f"{user} can trim {wider} and publishes none of it"


def test_no_user_holds_xadd_or_xtrim_on_its_root_permission_set(users) -> None:
    """Publishing and capping are selector-scoped or they are not granted.

    The rule `test_no_user_holds_xdel_on_its_root_permission_set` states for
    deletion, applied to the other two commands that write. A root grant carries
    the command onto **every** pattern the user holds, which is how a service
    that must read a stream ends up able to publish to it.
    """
    for name, rules in users.items():
        root, _ = split_rules(rules)
        if name == "default":
            # Its `+@write` reaches both on every key: the AOF replay's grant
            # (CannObserv/broker#101), and no client's while the user is `off`.
            assert root[0] == "off", "default holds +@write on its root and must stay off"
            continue
        for command in ("+xadd", "+xtrim", "+@write", "+@stream", "+@all", "allcommands"):
            assert command not in root, (
                f"{name} holds {command} on its root permissions, which applies it to every "
                f"key pattern the user has: {sorted(root_key_patterns(rules))}"
            )


def test_no_selector_can_trim_a_stream_the_inventory_never_xtrims(users) -> None:
    """The broker-side backing for archiver's trim allowlist.

    Capping a command stream deletes commands the consumer group has not
    delivered and orphans the PEL entries naming them, so ../docs/STREAMS.md
    says `content.replicate` is never trimmed, and archiver's `trim_topics`
    (CannObserv/archiver#239) leaves it out. This makes that a refusal rather
    than one participant's allowlist. `info.registry`
    joined it in CannObserv/broker#34 for a different reason: it is capped, but
    only by the `MAXLEN` riding each of its producer's publishes, because
    consumers boot by replaying it from `0-0` and a trim from anywhere else
    cannot see where the last full snapshot starts. Derived from the rows
    that say so rather than named here, so a third such stream is covered
    the day its row does.
    """
    never_xtrimmed = documented_never_xtrimmed()
    assert never_xtrimmed, f"no inventory row says {NEVER_XTRIMMED}** - has the table moved?"
    for name, rules in users.items():
        for topic in sorted(never_xtrimmed):
            assert not admits(selector_patterns(rules, "+xtrim"), topic), (
                f"{name} holds an +xtrim selector naming {topic}, which ../docs/STREAMS.md "
                "says is never XTRIMmed"
            )


# --- what each service may CONSUME (CannObserv/broker#43) ---
#
# The mirror of the publish half. Until #43 the four group commands sat on each
# root beside every stream the service named, produced ones included, so every
# grouped stream's producer could take delivery in its consumer's group and
# XACK the entry away before the consumer saw it - tested against this file on
# 2026-09-22. Each service now consumes through a selector, and its reads are
# selectors too, each naming the streams an owner's call site issues it on.

GROUP_CELL = 3
"""The ``Consumer group`` column of the *Streams on this broker* table."""


def documented_group_consumers() -> dict[str, frozenset[str]]:
    """``stream -> the service consuming it in a group``, off ../docs/STREAMS.md.

    The right half of the ``Producer → consumer`` cell, on the rows whose
    ``Consumer group`` cell does not say ``none``: a groupless reader
    (``content.fetch-policy``, ``info.registry``, ``info.watch-status``) holds
    no group command, and neither does a group that is only a target
    (``info.changes``). Parsed for the reason ``documented_producers`` is.
    """
    found: dict[str, frozenset[str]] = {}
    for topic, cells in inventory_rows().items():
        if cells[GROUP_CELL].strip(" *").lower().startswith("none"):
            continue
        named = cells[PRODUCER_CELL].split("→")[1].split("*(")[0]
        consumers = frozenset(c.strip(" *").split()[0].lower() for c in named.split(","))
        unknown = sorted(consumers - set(SERVICE_USERS))
        assert not unknown, f"{topic}'s consumer cell names {unknown}"
        found[topic] = consumers
    return found


def test_the_inventory_and_the_probe_agree_on_who_consumes_each_group() -> None:
    """The consumer column and the probe's groups name the same service per
    stream, so the test below cannot be satisfied by a table the probe
    contradicts - or, with no grouped row parsed, by nothing at all."""
    consumers = documented_group_consumers()
    probed = {c.topic: probed_consumers(c.topic) for c in STREAM_CHECKS if c.groups}
    assert consumers, "the inventory names no grouped stream - has the table moved?"
    assert consumers == probed, f"inventory {consumers}, probe {probed}"


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_group_command_reaches_exactly_the_streams_the_service_consumes(users, user) -> None:
    """broker#43's hole, closed and pinned in both directions.

    A group command reaching a stream the service does not consume is the
    swallow: `XREADGROUP` in the consumer's group marks the entry delivered to
    a consumer that will never ack it, and `XACK` removes it from the PEL, so
    nothing dead-letters and the probe reads healthy. One missing from a stream
    it does consume is a loop that backs off forever on NOPERM. Derived from
    the inventory's consumer column, like the publish test from its producer
    column, so a new grouped stream cannot arrive without a grant or a red test.
    """
    consumed = {topic for topic, cs in documented_group_consumers().items() if user in cs}
    for command in GROUP_CONSUMER_COMMANDS:
        reached = {s for s in CANONICAL_STREAMS if reaches(users[user], command, s)}
        assert reached == consumed, (
            f"{user}'s {command} reaches {sorted(reached)}; it consumes {sorted(consumed)} "
            "in a group - more is another service's group to swallow, less a stalled loop"
        )


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_no_root_names_a_stream_the_service_produces(users, user) -> None:
    """A root key pattern applies to every command on the root, so a produced
    stream on it hands the producer whatever the root holds - the group
    commands until broker#43, and any read added there later. Processor and
    the processing pair started this way (broker#62); the rest followed."""
    produced = {topic for topic, producers in documented_producers().items() if user in producers}
    named = sorted(t for t in produced if admits(root_key_patterns(users[user]), t))
    assert not named, f"{user}'s root names {named}, which it produces"


#: The five command streams replicator's consume selector names, spelled here
#: rather than read off the probe so the reads below stay a mirror.
REPLICATOR_CONSUMES = (
    CONTENT_FETCH,
    CONTENT_REPLICATE,
    CONTENT_PERSIST,
    CONTENT_CAPTURE,
    CONTENT_MEDIA,
)

#: The reads each owner named at its call sites, per command and key
#: (CannObserv/broker#43): CannObserv/archiver#321 at 9490b19,
#: CannObserv/watcher#344 at d7b4914, CannObserv/replicator#129 at 9a168e0 -
#: plus the runbook reads replicator's docs/COMMANDS.md issues under its own
#: credential on streams it consumes, which the ask did not cover. Mirrored, not
#: derived: the broker cannot read another repository's call sites. Processor's
#: line was read off its driver (CannObserv/broker#75) and keeps its root.
ANSWERED_READS: dict[str, dict[str, frozenset[str]]] = {
    "archiver": {
        "+xread": frozenset({INFO_WATCH_STATUS}),
        # The dashboard's lag read, one XPENDING per owned group: the third
        # since archiver#369, asked for on CannObserv/archiver#459 (broker#136);
        # the fourth, `archiver.derived`, answered for slice C (broker#185 (b)).
        "+xpending": frozenset(
            {CONTENT_REVISIONS, CONTENT_ARTIFACTS, INFO_WATCH_EVENTS, CONTENT_DERIVED}
        ),
        # info.watch-events.dlq's pair is the drainer's audit, derived from the
        # role (CannObserv/broker#93) rather than answered: archiver#369 had
        # no call site then, and watcher's two queues were derived the same way.
        "+xlen": frozenset(
            {dlq_name(CONTENT_REVISIONS), dlq_name(CONTENT_ARTIFACTS), dlq_name(INFO_WATCH_EVENTS)}
        ),
        "+xrange": frozenset(
            {dlq_name(CONTENT_REVISIONS), dlq_name(CONTENT_ARTIFACTS), dlq_name(INFO_WATCH_EVENTS)}
        ),
    },
    "watcher": {
        "+xread": frozenset({INFO_REGISTRY}),
        "+xinfo|stream": frozenset({INFO_WATCH_STATUS}),
        "+xrange": frozenset(
            {
                INFO_WATCH_STATUS,
                dlq_name(CONTENT_BLOBS),
                dlq_name(CONTENT_DERIVED),
                dlq_name(INFO_WATCH_CHECK),
            }
        ),
        "+xlen": frozenset(
            {
                CONTENT_FETCH,
                CONTENT_REVISIONS,
                dlq_name(CONTENT_BLOBS),
                dlq_name(CONTENT_DERIVED),
                dlq_name(INFO_WATCH_CHECK),
            }
        ),
    },
    # content.capture's reads are derived from the role (CannObserv/broker#114)
    # rather than answered: CannObserv/replicator#138 had no call site then, and
    # its loop is the same spec-driven one, so the stream takes the consume
    # selector's three reads and its queue the drainer's audit pair.
    # content.media's the same way (CannObserv/broker#185), for
    # CannObserv/replicator#362.
    "replicator": {
        "+xread": frozenset({CONTENT_FETCH_POLICY}),
        "+xpending": frozenset(REPLICATOR_CONSUMES),
        "+xinfo|stream": frozenset(REPLICATOR_CONSUMES),
        "+xlen": frozenset(
            {
                CONTENT_FETCH_POLICY,
                CONTENT_BLOBS,
                CONTENT_ARTIFACTS,
                *(dlq_name(t) for t in REPLICATOR_CONSUMES),
            }
        ),
        "+xrange": frozenset(
            {
                *REPLICATOR_CONSUMES,
                CONTENT_FETCH_POLICY,
                CONTENT_BLOBS,
                CONTENT_ARTIFACTS,
                *(dlq_name(t) for t in REPLICATOR_CONSUMES),
            }
        ),
    },
    # Read off its source at main 03e7acf (CannObserv/broker#78): `rebuild`'s
    # forward XRANGE and nothing else - the consumer reads in its group.
    "provisioner": {"+xrange": frozenset({CONTENT_REVISIONS})},
}

#: The reads a service user is asked about, and how each is sent to a live
#: server. Each is answered without a key existing - an absent stream, or a
#: group that is not there, is an ordinary error and not a NOPERM.
READ_PROBES = {
    "+xread": lambda key: ("XREAD", "COUNT", "1", "STREAMS", key, "0-0"),
    "+xlen": lambda key: ("XLEN", key),
    "+xrange": lambda key: ("XRANGE", key, "-", "+", "COUNT", "1"),
    "+xpending": lambda key: ("XPENDING", key, "nobody"),
    "+xinfo|stream": lambda key: ("XINFO", "STREAM", key),
    "+exists": lambda key: ("EXISTS", key),
}

#: Every stream and queue a read could name.
STREAMS_AND_QUEUES = frozenset(CANONICAL_STREAMS | {dlq_name(s) for s in CANONICAL_STREAMS})


@pytest.mark.parametrize("user", sorted(ANSWERED_READS))
def test_a_service_reads_exactly_what_its_owner_answered(users, user) -> None:
    """The root's reads, cut to the answers and moved into selectors.

    Exact per command, both ways: a read the owner did not name is the
    root-wide property #43 exists to close in its read-only form (archiver
    could `XREAD` its own grouped stream because `XPENDING` needed the key on
    the root), and a read it named and lost is a runbook that NOPERMs or a
    dashboard that reads "could not measure". The root keeps `+info +ping` and
    no key, so nothing it holds reaches a stream.
    """
    rules = users[user]
    root, _ = split_rules(rules)
    assert not root_key_patterns(rules), f"{user}'s root names {root_key_patterns(rules)}"
    # +client|setinfo: the connect handshake, where its owner said it sends it (#85).
    handshake = {"+client|setinfo"} if user in SETINFO_SENDERS else set()
    assert {r for r in root if r.startswith(("+", "-"))} == {"+info", "+ping", *handshake}, root
    for command in READ_PROBES:
        reached = {key for key in STREAMS_AND_QUEUES if reaches(rules, command, key)}
        expected = ANSWERED_READS[user].get(command, frozenset())
        assert reached == expected, (
            f"{user}'s {command} reaches {sorted(reached - expected)} unanswered and "
            f"misses {sorted(expected - reached)}"
        )


#: What archiver itself trims: `trim_topics`, the allowlist its outbox drain
#: loop trims and nothing else (CannObserv/archiver#239), passed as a literal in
#: archiver's `src/api/main.py`. One `XTRIM` in the process, verified at every
#: call site answering CannObserv/archiver#234 (2026-09-18). Its DLQ triage
#: (CannObserv/archiver#238) disposes by `XDEL` and never trims, so the queues
#: it drains are no longer in the `+xtrim` selector (CannObserv/broker#59).
#: Mirrored, not derived - the broker cannot read another repository's call
#: sites - so it names its source the way the retention caps in
#: `src/broker/bus_health.py` do.
ARCHIVER_TRIMS = frozenset({INFO_CHANGES})

#: The caller archiver's `+xdel` on the three queues it drains is held for: the
#: triage tooling, `TRIAGE_DLQS` in archiver's `src/core/changes/dlq_triage.py`.
#: Shipped in archiver v4.17.0, and seen issuing here: a discard on
#: `info.watch-events.dlq`, 2026-11-03T14:27:48Z (CannObserv/archiver#399).
ARCHIVER_DLQ_TRIAGE = "CannObserv/archiver#238"

#: Archiver's half of the `+xdel` pin, renamed when archiver#369 made
#: `TRIAGE_DLQS` three queues (CannObserv/broker#134). Cited by name in the
#: stanza and below, under the archiver#262 cross-citation rule.
ARCHIVER_DLQ_TRIAGE_PIN = "test_triage_dlqs_are_the_three_queues_broker_grants_xdel_on"


def test_archiver_trim_grant_is_its_trim_allowlist(users) -> None:
    """Archiver's `+xtrim` equals `trim_topics`, pattern for pattern.

    One decision held in two repositories, each pinning its own half
    (CannObserv/broker#55) and citing the other's (CannObserv/archiver#262):

    - archiver's `trim_topics` literal, pinned at the call site by
      `tests/api/test_lifespan_bus_wiring.py::test_trim_allowlist_is_info_changes_only`
      and at the default by
      `tests/core/changes/test_publisher.py::test_run_trim_allowlist_defaults_to_info_changes_only`;
    - the `+xtrim` selector in ../deploy/redis-acl.conf, pinned here.

    Neither suite runs the other's. Widening either half alone fails that
    repository's own pin, whose docstring names the half to widen with it. The
    grant narrower than the allowlist is a NOPERM archiver logs as one WARNING
    per ~20 drain iterations; wider is a trim nobody issues, on a stream the
    inventory may say is never trimmed.

    Exact over the whole selector, pattern for pattern, where
    `test_a_service_can_trim_only_what_it_publishes` only bounds it by publish
    and CannObserv/archiver#234's check here asked only the canonical streams.
    The queues archiver drains are not in it: its triage disposes by `XDEL`
    (CannObserv/broker#59), and the test below holds that grant to a caller.
    """
    trimmable = selector_patterns(users["archiver"], "+xtrim")
    assert trimmable == ARCHIVER_TRIMS, (
        f"archiver's +xtrim selector is missing {sorted(ARCHIVER_TRIMS - trimmable)} and adds "
        f"{sorted(trimmable - ARCHIVER_TRIMS)}; its trim_topics allowlist is "
        f"{sorted(ARCHIVER_TRIMS)} (CannObserv/archiver#239) - widen both or neither"
    )


def test_archiver_dead_letter_disposals_name_their_caller(users) -> None:
    """Archiver's `+xdel` on the three queues it drains, and who issues it.

    The grant stays (`test_a_dlq_writer_can_also_drain_it`,
    `test_the_drainer_can_delete_from_every_queue_it_drains_and_can_read`). What
    this adds is the rule `brokeradmin`'s stanza is already held to: a grant
    nothing here issues names its caller, or the next reader cannot tell a
    decision from an oversight. Its caller is archiver's triage, seen issuing
    it 2026-11-03T14:27:48Z (CannObserv/archiver#399).

    Archiver pins the other half: `TRIAGE_DLQS`, derived from the groups it
    consumes, is held to these three queues by
    `test_triage_dlqs_are_the_three_queues_broker_grants_xdel_on`
    (CannObserv/archiver#238, renamed by archiver#369). A queue added there
    without the grant here is a NOPERM on the discard route, which archiver
    returns as a 503. So this pin is
    exact, like `test_archiver_trim_grant_is_its_trim_allowlist`: the queues
    archiver drains (`DLQ_DRAINERS`), no fewer and no more.
    """
    rules = users["archiver"]
    prose = stanza("archiver")
    queues = {dlq for dlq, drainer in DLQ_DRAINERS.items() if drainer == "archiver"}
    assert queues, "archiver drains no queue - has the drainer assignment moved?"
    deletable = selector_patterns(rules, "+xdel")
    assert deletable == queues, (
        f"archiver's +xdel selector is missing {sorted(queues - deletable)} and adds "
        f"{sorted(deletable - queues)}; it is the queues archiver drains, which archiver's "
        "TRIAGE_DLQS is pinned to - widen both or neither"
    )
    held = sorted(deletable)
    unexplained = [queue for queue in held if queue not in prose]
    assert not unexplained and ARCHIVER_DLQ_TRIAGE in prose, (
        f"archiver holds +xdel on {held}; the stanza in {ACL_FILE.name} must name each "
        f"queue and {ARCHIVER_DLQ_TRIAGE}, the caller it is held for (missing: {unexplained})"
    )
    assert ARCHIVER_DLQ_TRIAGE_PIN in prose, f"the stanza must cite {ARCHIVER_DLQ_TRIAGE_PIN}"
    assert "_two_queues_" not in ACL_FILE.read_text(), "a citation names archiver's retired pin"


#: What each owner said, at its call sites, that it trims - nothing - and the
#: issue a trim grant would come back citing (CannObserv/broker#41).
UNTRIMMED_BY_DECISION = {
    "watcher": "CannObserv/watcher#327",
    "replicator": "CannObserv/replicator#119",
}


@pytest.mark.parametrize("user", sorted(UNTRIMMED_BY_DECISION))
def test_a_producer_that_trims_nothing_holds_no_trim(users, user) -> None:
    """broker#34's question, asked of the other two producers and answered.

    Both held `+xtrim` on every stream they publish, from the observed
    inventory, and neither issued it: watcher's retention rides
    `BusPublish.maxlen` on the two republished streams and nothing caps the
    rest (CannObserv/watcher#317, #327); replicator's docs say nothing there
    trims and its two fact streams are uncapped by decision
    (CannObserv/replicator#106, #119). So the grant came off whole rather than
    shrinking - a dead letter goes by `XDEL` (broker#59), which both still hold.

    A trim comes back as a request naming its caller, and the stanza names the
    issue that request will cite, so the next reader can tell a decision from
    an omission.
    """
    assert not selector_patterns(users[user], "+xtrim"), f"{user} holds a trim it never issues"
    assert "+xtrim" not in granted_commands(users[user])
    assert UNTRIMMED_BY_DECISION[user] in stanza(user), (
        f"{user}'s stanza does not name {UNTRIMMED_BY_DECISION[user]}, the decision behind it"
    )


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_service_publishes_through_one_selector(users, user) -> None:
    """One `+xadd` selector per service that produces, its streams and its
    queues together; none for one that produces nothing.

    The publish set was split for one reason - `+xtrim` rode some of it and
    not the rest (broker#34 on archiver, broker#62's `content.process`,
    broker#64's `content.persist.dlq`). With no `+xtrim` beside any `+xadd`
    since CannObserv/broker#41 the split carries no meaning, and a second
    selector is the place a stream gets added without being read against the
    first.
    """
    _root, selectors = split_rules(users[user])
    publishing = [selector for selector in selectors if "+xadd" in selector]
    if not any(user in producers for producers in documented_producers().values()):
        # provisioner publishes nothing on the bus (CannObserv/broker#78).
        assert not publishing, f"{user} produces nothing and holds {publishing}"
        return
    assert len(publishing) == 1, f"{user} publishes through {len(publishing)} selectors"
    assert [rule for rule in publishing[0] if rule.startswith("+")] == ["+xadd"], (
        f"{user}'s publish selector grants more than +xadd: {publishing[0]}"
    )


def test_replicator_can_set_only_its_dedupe_keys(users) -> None:
    """`+set` moves the same way, which this file's own stanza asked for.

    That stanza spent a while saying the shape was not closeable - "there is no
    ACL grammar for this command on that pattern only" - which is true of
    `%R~`/`%W~` and false of a selector. Until it moved, `+set` also landed on
    every stream pattern on replicator's line, and `SET content.fetch <string>`
    would have replaced a live stream with a string.
    """
    assert selector_patterns(users["replicator"], "+set") == {"replicator:cmd:*"}
    assert "+set" not in split_rules(users["replicator"])[0]


def test_replicator_holds_the_xpending_its_delivery_ceiling_reads(users) -> None:
    """The retry limit on a failure replicator cannot classify is an `XPENDING`.

    `_delivery_count` (CannObserv/replicator `src/worker/loop.py`) reads one
    entry's `times_delivered` with `XPENDING <topic> <group> <id> <id> 1`, and
    `_handle_unclassified` dead-letters once that reaches
    `REPLICATOR_MAX_DELIVERY_ATTEMPTS`. Refused, the read raises
    `NoPermissionError` from inside the loop's `except Exception` arm, out of
    reach of replicator#82's transient one, so it escapes before anything is
    dead-lettered and the ceiling cannot fire: a handler bug is reclaimed and
    fails the same way forever instead of dead-lettering after five attempts
    (CannObserv/broker#39).

    The dedupe namespace's shape (CannObserv/broker#9) a second time. The grant
    was built from what `MONITOR` saw, and this path runs only after a failure
    no capture had seen. In the consume selector since CannObserv/broker#43,
    with the other rare-path read replicator#129 named: `XRANGE` by id,
    re-reading a poison frame before it is dead-lettered.

    Static as well as exercised below, because CI installs no `redis-server` and
    every test on `tracked_acl_broker` skips there.
    """
    rules = users["replicator"]
    assert REPLICATOR_COMMAND_STREAMS, "the probe watches no replicator group on a command stream"
    for topic in REPLICATOR_COMMAND_STREAMS:
        for command in ("+xpending", "+xrange"):
            assert reaches(rules, command, topic), (
                f"replicator cannot {command} {topic}: XPENDING is the delivery ceiling "
                "(CannObserv/broker#39), XRANGE by id the poison frame's re-read"
            )


# --- the processing pair (CannObserv/broker#62) ---
#
# `content.process` (watcher -> processor, one worker pool) and `content.derived`
# (processor -> watcher, broadcast), the contract of cannobserv#486. The worker
# pool was observo's until CannObserv/broker#75 re-homed it on its own service,
# with the line unchanged. Neither consumer was built when the grants were
# written, so nothing on these two lines was captured under MONITOR; both have
# run since 2026-10-03. Processor's whole line is read off co-core-aio's
# group-consumer driver and the contract, and its stanza has to say so - the
# header's "observed, not guessed" is a claim about provenance, and a line read
# off source is a different provenance, not a lesser one.

#: Every key processor may name, by any route. The issue's "nothing else".
PROCESSOR_KEYS = frozenset({CONTENT_PROCESS, dlq_name(CONTENT_PROCESS), CONTENT_DERIVED})

#: What the driver never issues and the issue grants only to a probe or ops
#: tooling running as this user - which nothing does - plus what processor has no
#: use for: no config/state stream to tail (`+xread`), no dedupe keys
#: (`+exists`, `+set`), and no cap of its own on either stream (`+xtrim`).
PROCESSOR_WITHHELD = frozenset({"+xpending", "+xclaim", "+xread", "+exists", "+set", "+xtrim"})


def test_processor_can_name_the_processing_pair_and_nothing_else(users) -> None:
    """The scope's "nothing else" as an exact set, so the pattern list cannot
    grow for a plausible-sounding reason: it neither reads `content.blobs` nor
    writes `content.revisions`, the two boundaries the issue names, and it can
    name no command stream but its own."""
    patterns = key_patterns(users["processor"])
    assert patterns == PROCESSOR_KEYS, f"processor names {sorted(patterns - PROCESSOR_KEYS)} too"
    for topic in (CONTENT_BLOBS, CONTENT_REVISIONS, CONTENT_FETCH, CONTENT_REPLICATE):
        assert not admits(patterns, topic), f"processor can name {topic}"


def test_processor_holds_the_driver_inventory_and_no_more(users) -> None:
    """Root: what `AsyncBusConsumer` issues on `content.process`, plus the
    reads a DLQ drainer needs (`test_a_dlq_writer_can_also_drain_it`), plus
    `+info` and `+ping`. Selectors: the fact it publishes and the queue it
    dead-letters into, and the disposal of that queue - never `XADD` on the
    command stream it consumes, which is the forged-work shape broker#14 closed.
    """
    rules = users["processor"]
    root, _ = split_rules(rules)
    assert set(GROUP_CONSUMER_COMMANDS) <= set(root), "the driver's group commands"
    assert {"+xlen", "+xrange", "+xinfo|stream"} <= set(root), "the drainer's reads"
    assert {"+info", "+ping"} <= set(root)
    assert admits(root_key_patterns(rules), CONTENT_PROCESS)
    assert selector_patterns(rules, "+xadd") == {CONTENT_DERIVED, dlq_name(CONTENT_PROCESS)}
    assert selector_patterns(rules, "+xdel") == {dlq_name(CONTENT_PROCESS)}
    assert not admits(selector_patterns(rules, "+xadd"), CONTENT_PROCESS)
    withheld = granted_commands(rules) & PROCESSOR_WITHHELD
    assert not withheld, f"processor holds {sorted(withheld)}, which nothing of its issues"


def test_processor_stanza_names_the_source_its_inventory_was_read_off(users) -> None:
    """The header says the command lists are observed. This one was not - the
    consumer was not built then; it has run since 2026-10-02 - so the stanza
    says what stood in for a capture: the driver the list was read off, and the
    issue whose consumer was the first to exercise it. The next reader can then
    tell a grant read off source from one seen on the wire, which is the
    distinction the header exists for."""
    prose = stanza("processor")
    for needle in ("co-core-aio", "CannObserv/processor#1", "CannObserv/broker#75"):
        assert needle in prose, f"processor's stanza does not name {needle}"


# --- provisioner: content.revisions' read-only second consumer (CannObserv/broker#78) ---

#: What provisioner issues, read off its source at main 03e7acf: co-core-aio's
#: group consumer, `rebuild`'s XRANGE, redis-py's health-check PING, and the
#: `+info` broker#43's root shape carries.
PROVISIONER_COMMANDS = frozenset({*GROUP_CONSUMER_COMMANDS, "+xrange", "+info", "+ping"})

#: The issue's first ask granted `+xlen` and `+xinfo|stream` as well; nothing
#: issues either, so they were cut, which the owner confirmed 2026-10-07
#: (CannObserv/broker#78). The rest is what processor is withheld, plus every
#: write: it publishes nothing.
PROVISIONER_WITHHELD = frozenset(
    {"+xlen", "+xinfo|stream", "+xinfo", "+xpending", "+xclaim", "+xread"}
    | {"+xadd", "+xtrim", "+xdel", "+set", "+exists"}
)


def test_provisioner_can_name_content_revisions_and_nothing_else(users) -> None:
    """One stream, by every route: no dead-letter queue (its owner's choice),
    nothing it publishes, and no key on its root (broker#43's shape)."""
    rules = users["provisioner"]
    assert key_patterns(rules) == {CONTENT_REVISIONS}
    assert not root_key_patterns(rules), f"provisioner's root names {root_key_patterns(rules)}"
    assert not admits(key_patterns(rules), dlq_name(CONTENT_REVISIONS))


def test_provisioner_holds_what_it_issues_and_no_more(users) -> None:
    """Exact, both ways: the group commands in one consume selector, the
    rebuild's XRANGE in a read selector of its own, `+info +ping` on the root."""
    rules = users["provisioner"]
    assert granted_commands(rules) == PROVISIONER_COMMANDS
    assert not granted_commands(rules) & PROVISIONER_WITHHELD
    for command in GROUP_CONSUMER_COMMANDS:
        assert selector_patterns(rules, command) == {CONTENT_REVISIONS}, command
    _root, selectors = split_rules(rules)
    assert [r for s in selectors for r in s if r.startswith("+")].count("+xrange") == 1
    assert ["+xrange", f"~{CONTENT_REVISIONS}"] in [list(s) for s in selectors]


def test_provisioner_stanza_names_the_source_its_inventory_was_read_off(users) -> None:
    """Read off source before it ran here, like processor's: the stanza says
    so, names the commit, and names what was cut, as its owner confirmed."""
    prose = stanza("provisioner")
    for needle in ("co-core-aio", "CannObserv/broker#78", "03e7acf", "+xlen", "+xinfo|stream"):
        assert needle in prose, f"provisioner's stanza does not name {needle}"


def test_observo_is_deleted_rather_than_retired(users) -> None:
    """`content.process`'s worker pool moved to processor (CannObserv/broker#75),
    and `observo` went with `ACL DELUSER`, not `off`: it never connected, and
    the issuer grants Observo will ask for are a different shape - an `+xadd`
    selector on the command stream alone - so they come as a fresh mint rather
    than as a dormant user behind a credential another host still holds."""
    assert "observo" not in users, "observo is back in the tracked ACL"


def test_a_command_stream_has_one_probed_group_and_its_consumer_holds_the_group_commands(
    users,
) -> None:
    """The generalisation of "a third command stream cannot arrive without a
    grant or a red test", now that the third has a consumer other than
    replicator.

    A command stream takes exactly one group - the worker pool - and the probe
    watches it under the name co-core derives. The service running that pool
    must be able to run it: issue the driver's four group commands on the
    stream, by whichever route, and both write and empty the stream's dead-letter
    queue, since the driver quarantines an undecodable frame there and the
    consumer is the queue's drainer (`DLQ_DRAINERS`).
    """
    assert COMMAND_STREAMS, "co-core classified no stream as a command"
    for topic in COMMAND_STREAMS:
        consumers = probed_consumers(topic)
        assert len(consumers) == 1, f"{topic} is a command stream probed for {sorted(consumers)}"
        (consumer,) = consumers
        groups = [g.name for c in STREAM_CHECKS if c.topic == topic for g in c.groups]
        assert groups == [group_name(topic, consumer)], f"{topic} carries {groups}"
        rules = users[consumer]
        missing = [c for c in GROUP_CONSUMER_COMMANDS if not reaches(rules, c, topic)]
        assert not missing, f"{consumer} lacks {missing} on {topic}"
        queue = dlq_name(topic)
        assert admits(selector_patterns(rules, "+xadd"), queue), f"{consumer} cannot write {queue}"
        assert admits(selector_patterns(rules, "+xdel"), queue), f"{consumer} cannot empty {queue}"


def test_watcher_issues_content_process_and_cannot_cap_it(users) -> None:
    """Watcher's half of the pair, live since 2026-10-03
    (CannObserv/watcher#325): publish `content.process`, consume
    `content.derived` in a group, write and empty `content.derived.dlq`.

    No `+xtrim` on the command stream, by design rather than omission: a cap
    deletes commands the worker pool has not been delivered and orphans the PEL
    entries naming them, so `content.process` takes `content.replicate`'s
    **Never XTRIMmed** posture from its first day - in no `+xtrim` selector on
    the instance - and not `content.fetch`'s, whose producer keeps an unissued
    trim from the observed-inventory era - which CannObserv/broker#41 took off
    too, so watcher now holds no `+xtrim` at all.
    """
    rules = users["watcher"]
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_PROCESS)
    assert not admits(selector_patterns(rules, "+xtrim"), CONTENT_PROCESS)
    assert reaches(rules, "+xreadgroup", CONTENT_DERIVED), "watcher cannot read the facts"
    assert not admits(selector_patterns(rules, "+xadd"), CONTENT_DERIVED), "a consumer forging them"
    assert admits(selector_patterns(rules, "+xadd"), dlq_name(CONTENT_DERIVED))
    assert admits(selector_patterns(rules, "+xdel"), dlq_name(CONTENT_DERIVED))
    assert not admits(selector_patterns(rules, "+xtrim"), dlq_name(CONTENT_DERIVED))


# --- the persist command (CannObserv/broker#64) ---
#
# `content.persist` (archiver -> replicator, one worker pool), the contract of
# cannobserv#493. Replicator's line is read off its persist handler
# (CannObserv/replicator#114 step 6), not captured: the loop is off by default
# behind REPLICATOR_PERSIST_ENABLED, and had not run against this node then. It
# has been on since 2026-09-26; archiver's first command came 2026-10-01.
# The group, the ceiling's XPENDING and the dedupe namespace are asserted over
# REPLICATOR_COMMAND_STREAMS above, which the probe row puts it in.


def test_archiver_issues_content_persist_and_can_neither_read_nor_cap_it(users) -> None:
    """The issuer's grant is `+xadd` in a selector and nothing else.

    **Not on the root**, so archiver cannot `XREADGROUP` or `XACK` a persist
    away in replicator's group - the hole broker#43 records on every older
    grouped stream, left shut here the way `content.process` left it shut. **In
    no `+xtrim` selector**, so the stream is **Never XTRIMmed** from its first
    day: a cap deletes commands the worker pool has not been delivered, and on
    this stream an undelivered persist is a revision that races the temp
    tier's 7-day TTL (MUST-7).
    """
    rules = users["archiver"]
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_PERSIST)
    for command in GROUP_CONSUMER_COMMANDS:
        assert not reaches(rules, command, CONTENT_PERSIST), (
            f"archiver can {command} the commands it issues (broker#43)"
        )
    assert not admits(selector_patterns(rules, "+xtrim"), CONTENT_PERSIST)
    assert not admits(key_patterns(rules), dlq_name(CONTENT_PERSIST)), (
        "the queue is its consumer's to write and drain, not the issuer's"
    )


def test_replicator_serves_content_persist_and_cannot_cap_its_queue(users) -> None:
    """Replicator's half: the stream on the root with the group commands (the
    generic command-stream test holds that), `XADD` on its outcome stream
    (already `content.artifacts`), and the dead-letter queue written and
    emptied - by `XDEL`, never `XTRIM`.

    The queue was granted without `+xtrim`: a triage disposes of the ids an
    operator named, and a trim would erase the non-zero depth the probe reads
    as a dead letter awaiting triage (CannObserv/broker#59). The command stream
    itself is in no selector at all, so replicator can neither forge a persist
    nor cap one.
    """
    rules = users["replicator"]
    queue = dlq_name(CONTENT_PERSIST)
    assert reaches(rules, "+xreadgroup", CONTENT_PERSIST)
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_ARTIFACTS), "the outcome facts"
    assert admits(selector_patterns(rules, "+xadd"), queue)
    assert admits(selector_patterns(rules, "+xdel"), queue)
    assert not admits(selector_patterns(rules, "+xtrim"), queue)
    for command in ("+xadd", "+xtrim", "+xdel"):
        assert not admits(selector_patterns(rules, command), CONTENT_PERSIST), (
            f"replicator holds {command} on the command stream it consumes"
        )
    assert "+xclaim" not in granted_commands(rules), "the reclaim is XAUTOCLAIM"


def test_replicator_stanza_names_the_source_its_persist_grant_was_read_off() -> None:
    """Read off the handler, not the wire - the stanza says which, so the next
    reader can tell this grant from the captured ones above it."""
    prose = stanza("replicator")
    for needle in ("CannObserv/broker#64", "CannObserv/replicator#114"):
        assert needle in prose, f"replicator's stanza does not name {needle}"


# --- the capture command (CannObserv/broker#114) ---
#
# `content.capture` (archiver -> replicator, one worker pool), the contract of
# cannobserv#571, co-core 0.37.1. Read off the contract and replicator's
# spec-driven loop, not captured: neither end ran then. CannObserv/replicator#138
# has consumed since 2026-10-26, CannObserv/archiver#380 issued since 2026-11-11.
# The group, the ceiling's XPENDING and the `capture` dedupe namespace are
# asserted over REPLICATOR_COMMAND_STREAMS above, which the probe row puts it in.
# The outcomes ride content.artifacts on grants both already hold.


def test_archiver_issues_content_capture_and_can_neither_read_nor_cap_it(users) -> None:
    """`content.persist`'s issuer shape: `+xadd` in a selector and nothing
    else - no group command, so archiver cannot take delivery in
    `replicator.capture` (broker#43's hole), no trim, so the stream is Never
    XTRIMmed from its first day, and no key on the queue, which is the
    consumer's to write and drain."""
    rules = users["archiver"]
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_CAPTURE)
    assert not admits(root_key_patterns(rules), CONTENT_CAPTURE)
    for command in GROUP_CONSUMER_COMMANDS:
        assert not reaches(rules, command, CONTENT_CAPTURE), (
            f"archiver can {command} the captures it issues (broker#43)"
        )
    assert not admits(selector_patterns(rules, "+xtrim"), CONTENT_CAPTURE)
    assert not admits(key_patterns(rules), dlq_name(CONTENT_CAPTURE))


def test_replicator_serves_content_capture_and_cannot_cap_its_queue(users) -> None:
    """Replicator's half, `content.persist`'s again: the group read, the
    outcome facts on `content.artifacts` it already publishes, and the queue
    written and emptied by `XDEL`, never `XTRIM` (CannObserv/broker#59). The
    command stream is in no write selector, so replicator can neither forge a
    capture nor cap one."""
    rules = users["replicator"]
    queue = dlq_name(CONTENT_CAPTURE)
    assert reaches(rules, "+xreadgroup", CONTENT_CAPTURE)
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_ARTIFACTS), "the outcome facts"
    assert admits(selector_patterns(rules, "+xadd"), queue)
    assert admits(selector_patterns(rules, "+xdel"), queue)
    assert not admits(selector_patterns(rules, "+xtrim"), queue)
    for command in ("+xadd", "+xtrim", "+xdel"):
        assert not admits(selector_patterns(rules, command), CONTENT_CAPTURE), (
            f"replicator holds {command} on the command stream it consumes"
        )


def test_the_capture_stanzas_name_their_contract_and_requests() -> None:
    """Read off the contract, not the wire: each stanza says which, so the next
    reader can tell these grants from the captured ones."""
    for user, needles in (
        ("replicator", ("CannObserv/broker#114", "CannObserv/replicator#138")),
        ("archiver", ("CannObserv/broker#114", "CannObserv/archiver#380")),
    ):
        prose = stanza(user)
        for needle in needles:
            assert needle in prose, f"{user}'s stanza does not name {needle}"


# --- the media command (CannObserv/broker#185) ---
#
# `content.media` (archiver -> replicator, one worker pool), the contract of
# cannobserv#861, co-core 0.54.10: content.capture's posture. Read off the
# contract and replicator's spec-driven loop, not captured: neither end ran
# then. CannObserv/replicator#362 has consumed since 2026-12-19,
# CannObserv/archiver#662 issued since 2026-12-20. The group, the ceiling's
# XPENDING and the dedupe namespace are asserted over REPLICATOR_COMMAND_STREAMS
# above, which the probe row puts it in. The outcomes, `media_stored` and
# `media_failed`, ride content.artifacts on grants both already hold.


def test_archiver_issues_content_media_and_can_neither_read_nor_cap_it(users) -> None:
    """Capture's issuer shape: `+xadd` in a selector and nothing else - no
    group command, so archiver cannot take delivery in `replicator.media`
    (broker#43's hole), no trim, so the stream is Never XTRIMmed from its first
    day, and no key on the queue, which is the consumer's to write and drain."""
    rules = users["archiver"]
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_MEDIA)
    assert not admits(root_key_patterns(rules), CONTENT_MEDIA)
    for command in GROUP_CONSUMER_COMMANDS:
        assert not reaches(rules, command, CONTENT_MEDIA), (
            f"archiver can {command} the media commands it issues (broker#43)"
        )
    assert not admits(selector_patterns(rules, "+xtrim"), CONTENT_MEDIA)
    assert not admits(key_patterns(rules), dlq_name(CONTENT_MEDIA))


def test_replicator_serves_content_media_and_cannot_cap_its_queue(users) -> None:
    """Replicator's half, capture's again: the group read, the outcome facts
    on `content.artifacts` it already publishes, and the queue written and
    emptied by `XDEL`, never `XTRIM` (CannObserv/broker#59). The command
    stream is in no write selector, so replicator can neither forge a media
    command nor cap one."""
    rules = users["replicator"]
    queue = dlq_name(CONTENT_MEDIA)
    assert reaches(rules, "+xreadgroup", CONTENT_MEDIA)
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_ARTIFACTS), "the outcome facts"
    assert admits(selector_patterns(rules, "+xadd"), queue)
    assert admits(selector_patterns(rules, "+xdel"), queue)
    assert not admits(selector_patterns(rules, "+xtrim"), queue)
    for command in ("+xadd", "+xtrim", "+xdel"):
        assert not admits(selector_patterns(rules, command), CONTENT_MEDIA), (
            f"replicator holds {command} on the command stream it consumes"
        )


def test_archiver_issues_content_process_and_can_neither_read_nor_cap_it(users) -> None:
    """Slice C's issuer (CannObserv/archiver#662; CannObserv/broker#185 PR B),
    the second producer beside Watcher: `+xadd` in a selector and nothing else.
    No group command, so archiver cannot take delivery in `processor.process`
    (broker#43's hole); no trim, so the stream stays Never XTRIMmed; no key on
    the queue, Processor's to write and drain."""
    rules = users["archiver"]
    assert admits(selector_patterns(rules, "+xadd"), CONTENT_PROCESS)
    assert not admits(root_key_patterns(rules), CONTENT_PROCESS)
    for command in GROUP_CONSUMER_COMMANDS:
        assert not reaches(rules, command, CONTENT_PROCESS), (
            f"archiver can {command} the processing commands it issues (broker#43)"
        )
    assert not admits(selector_patterns(rules, "+xtrim"), CONTENT_PROCESS)
    assert not admits(key_patterns(rules), dlq_name(CONTENT_PROCESS))


def test_archiver_consumes_content_derived_and_writes_no_queue(users) -> None:
    """Slice C's consumer, `archiver.derived`: the group set Archiver holds on
    `content.artifacts`, and nothing on `content.derived.dlq`. Archiver acks
    every fact and parks none (CannObserv/broker#185, Archiver's answer (a)),
    so the queue stays Watcher's alone. Nor can it publish a fact or cap the
    stream: both are Processor's."""
    rules = users["archiver"]
    for command in GROUP_CONSUMER_COMMANDS:
        assert reaches(rules, command, CONTENT_DERIVED), command
    assert not admits(key_patterns(rules), dlq_name(CONTENT_DERIVED))
    for command in ("+xadd", "+xtrim", "+xdel"):
        assert not admits(selector_patterns(rules, command), CONTENT_DERIVED), command


def test_the_media_stanzas_name_their_contract_and_requests() -> None:
    """Read off the contract, not the wire: each stanza says which, so the next
    reader can tell these grants from the captured ones."""
    for user, needles in (
        ("replicator", ("CannObserv/broker#185", "CannObserv/replicator#362")),
        ("archiver", ("CannObserv/broker#185", "CannObserv/archiver#662")),
    ):
        prose = stanza(user)
        for needle in needles:
            assert needle in prose, f"{user}'s stanza does not name {needle}"


# --- the headless-Watcher pair (CannObserv/broker#93) ---
#
# `info.watch-events` (watcher -> archiver, a fact) and `info.watch-check`
# (archiver -> watcher, a command), cannobserv#563 and #564, co-core 0.37.0.
# Read off the contract and co-core-aio's driver, not captured: neither end ran
# then. Facts have flowed since 2026-10-21 and been consumed since 2026-11-03;
# commands have been issued since 2026-11-09, to a consumer up since 2026-10-20
# (CannObserv/watcher#371). The group commands, the queues' writes and
# disposals, and the publish halves are asserted by the parametrised tests
# above from the two inventory rows; what is here is what they do not say.


def test_watcher_publishes_info_watch_events_and_cannot_cap_it(users) -> None:
    """The fact stream's producer: `+xadd` in its one publish selector, in no
    `+xtrim` selector - a trim before Archiver's group existed would have
    deleted facts the group, created at `0`, was owed, and one past its
    position still would - and no key on the queue, which is the consumer's to
    write and drain."""
    rules = users["watcher"]
    assert admits(selector_patterns(rules, "+xadd"), INFO_WATCH_EVENTS)
    assert not admits(selector_patterns(rules, "+xtrim"), INFO_WATCH_EVENTS)
    assert not admits(key_patterns(rules), dlq_name(INFO_WATCH_EVENTS)), (
        "the queue is archiver's to write and drain, not the producer's"
    )


def test_archiver_issues_info_watch_check_and_can_neither_read_nor_cap_it(users) -> None:
    """The command stream's issuer, `content.persist`'s shape: `+xadd` in a
    selector and nothing else - no group command, so archiver cannot take
    delivery in watcher's group (broker#43's hole), and no trim, so the stream
    is Never XTRIMmed from its first day."""
    rules = users["archiver"]
    assert admits(selector_patterns(rules, "+xadd"), INFO_WATCH_CHECK)
    assert not admits(root_key_patterns(rules), INFO_WATCH_CHECK)
    for command in GROUP_CONSUMER_COMMANDS:
        assert not reaches(rules, command, INFO_WATCH_CHECK), (
            f"archiver holds {command} on the command stream it issues"
        )
    assert not admits(selector_patterns(rules, "+xtrim"), INFO_WATCH_CHECK)
    assert not admits(key_patterns(rules), dlq_name(INFO_WATCH_CHECK))


def test_archivers_xpending_is_the_four_groups_its_dashboard_reads(users) -> None:
    """`+xpending` has a selector of its own (CannObserv/broker#93), so it
    follows the group commands onto `info.watch-events` only because archiver
    asked: its dashboard's lag read gained the group in archiver#369, and the
    first home load was refused (2026-11-03T14:27:34Z, CannObserv/broker#136).
    The selector stays its own, so the next consumed stream is asked again -
    and `content.derived` was, before slice C consumes it: `archiver.derived`
    joins `OWNED_GROUPS` (CannObserv/broker#185, Archiver's answer (b))."""
    rules = users["archiver"]
    for topic in (CONTENT_REVISIONS, CONTENT_ARTIFACTS, INFO_WATCH_EVENTS, CONTENT_DERIVED):
        assert reaches(rules, "+xreadgroup", topic)
        assert reaches(rules, "+xpending", topic)
    assert not reaches(rules, "+xpending", INFO_WATCH_STATUS)


def test_content_fetch_policy_has_archiver_alone_since_watchers_grant_was_withdrawn(
    users,
) -> None:
    """The second producer arrived before the first left (CannObserv/broker#93):
    Archiver's producer built dark and started at F1 with a full-set republish,
    Watcher's stopped first, and its grant was withdrawn at the jump
    (CannObserv/broker#95), once CannObserv/watcher#374 had removed the code.
    Two writers at once was the design's named failure (D8, "two fetch-policy
    producers fight LWW"), which no ACL could refuse while both held `+xadd`
    across the flip. Now one can: watcher reaches the stream by no command, so a
    regression there is a NOPERM rather than a second LWW writer. Archiver cannot
    trim it either: the cap rides each publish's MAXLEN."""
    assert documented_producers()[CONTENT_FETCH_POLICY] == {"archiver"}
    assert admits(selector_patterns(users["archiver"], "+xadd"), CONTENT_FETCH_POLICY)
    assert not admits(selector_patterns(users["archiver"], "+xtrim"), CONTENT_FETCH_POLICY)
    assert not admits(key_patterns(users["watcher"]), CONTENT_FETCH_POLICY)
    assert "CannObserv/broker#95" in stanza("watcher")


def test_the_headless_watcher_stanzas_name_their_contract_and_design() -> None:
    """Read off the contract, not the wire: each stanza says which, so the next
    reader can tell these grants from the captured ones."""
    for user, needles in (
        ("watcher", ("CannObserv/broker#93", "CannObserv/watcher#369", "CannObserv/watcher#371")),
        (
            "archiver",
            ("CannObserv/broker#93", "CannObserv/archiver#369", "CannObserv/archiver#366"),
        ),
    ):
        prose = stanza(user)
        for needle in needles:
            assert needle in prose, f"{user}'s stanza does not name {needle}"


_ACL_USER_LINE = re.compile(r"^user \S+ (?:on|off) ", re.MULTILINE)
_PLACEHOLDER = re.compile(r"^>__[A-Z]+_PW__$")


def test_the_tracked_acl_file_is_the_only_tracked_acl() -> None:
    """No other tracked file carries a `user` line (CannObserv/broker#114, CR 1).

    A rehearsal renders the file with a password per user and loads it into a
    throwaway server. #114's rehearsal wrote those rendered copies under the
    checkout, and `git add -A` committed fourteen of them to main, one deploy
    away from the release. The password was a throwaway. A real one would take
    the same path and nothing would have said so, so the tracked file is the one
    place an ACL line may live, and its every password is a placeholder.
    """
    repo = ACL_FILE.parents[1]
    tracked = subprocess.run(
        ["git", "ls-files", "-z"], cwd=repo, check=True, capture_output=True, text=True
    ).stdout.split("\0")
    carrying = []
    for path in filter(None, tracked):
        try:
            text = (repo / path).read_text()
        except (UnicodeDecodeError, IsADirectoryError, FileNotFoundError):
            continue
        if _ACL_USER_LINE.search(text):
            carrying.append(path)
    assert carrying == [str(ACL_FILE.relative_to(repo))], carrying
    for line in ACL_FILE.read_text().splitlines():
        if not _ACL_USER_LINE.match(line):
            continue
        secrets = [t for t in line.split() if t.startswith(">")]
        assert all(_PLACEHOLDER.match(t) for t in secrets), f"{line.split()[1]}: {secrets}"


def test_default_is_declared_disabled_and_still_carries_a_password(users) -> None:
    """The sharpest line in the file, and it has now been through both of its states.

    **Omitting `default` from an aclfile silently makes it `nopass`** - verified
    on a scratch instance: `requirepass` set, aclfile without a `default` line,
    and an anonymous client gets `PONG` while `CONFIG GET requirepass` still
    returns the password. The ACL subsystem takes ownership of `default` the
    moment an aclfile exists and defaults it to `nopass ~* &* +@all`. That is R2
    arriving as a side effect of turning on the mechanism meant to prevent it,
    and every check anyone would think to run still reports auth as on. So the
    line must exist.

    **It is `off` because CannObserv/broker#2 step 4 ran on 2026-09-10** - live,
    as `acladmin`, once every service and the probe were on their own
    credential. The shared password is no longer an identity anything can
    authenticate as, and the tracked file says so, so that a re-render onto a
    rebuilt node (broker#4) cannot quietly reopen it.

    **It keeps its password while disabled**, which looks redundant and is not.
    `off` is a flag; the password set is untouched by it, and the rollback is
    `ACL SETUSER default on` - which on a line carrying no password would enable
    a `nopass` user holding `+@all`. The password on a disabled user is what
    makes the rollback land somewhere safe.

    The one ordering caveat is for a NEW cluster whose services still say
    `default:` at the restart that enables `aclfile`: there this line must read
    `on` for that first load and go `off` live at the end, or the restart locks
    all three services out. That sequence is recorded in
    docs/archive/RESTART-WINDOW-HISTORY.md (the `on` load) and
    docs/ACL-CUTOVER.md step 4 (the `off`), and is history on this one.
    """
    assert "default" in users, "omitting default from an aclfile makes it nopass"
    rules = users["default"]
    assert rules[0] == "off", f"the shared password was retired on 2026-09-10; got {rules}"
    assert any(r.startswith(">") for r in rules), (
        "a disabled default must still carry a password: "
        "'ACL SETUSER default on' would otherwise roll back to nopass"
    )
    assert "nopass" not in rules


def test_default_grants_only_what_the_aof_replay_rechecks(users) -> None:
    """`default` holds writes on keys, and nothing to read, administer or subscribe.

    Until #101 it held nothing at all (CannObserv/broker#52). Until #52 it was
    the window identity, `~* &* +@all` behind a password kept in three plaintext
    copies - and `+acl` on `acladmin` already reached everything it could, so
    there were two superuser keys to one door. The window's commands moved to
    `acladmin`, and its password became the digest of a value nobody kept.

    **Why it is not empty (CannObserv/broker#101).** During AOF load `EXEC`
    re-checks every queued command against `default`'s command and key rules,
    whoever wrote it. Under `-@all` an unplanned restart silently dropped every
    `MULTI` block in the incr file - and the engine writes them itself, for a
    delivery or claim of 2+ entries and a write to a lazily expired key. Only
    write commands reach the AOF, so `+@write` on `%W~*` is complete by
    construction: a command list here would be a mirror of what the cohort
    happens to propagate today, failing the same silent way when that changes.
    `-@dangerous` keeps `FLUSHALL` and its kin off it; `resetchannels` keeps
    channels off it. `tests/deploy/test_aof_replay.py` replays it.

    It stays `off`, and an `off` user cannot authenticate - so the grant is
    reachable only by a flip to `on`, which needs `+acl` or root, either of
    which can already grant anything. It comes off when the engine skips the
    re-check (Valkey >= 8.0.11, Redis >= 8.4.4): that module's control says when.
    """
    root, selectors = split_rules(users["default"])
    assert not selectors, f"default carries a selector: {selectors}"
    assert "-@all" in root, "default must deny every command before granting writes"
    assert root[root.index("-@all") :] == ["-@all", "+@write", "-@dangerous"], (
        f"default's commands must read `-@all +@write -@dangerous`, in that order: {root}"
    )
    granted = sorted(rule for rule in root if rule.startswith(("+", "~", "%", "&")))
    assert granted == ["%W~*", "+@write"], f"default grants {granted}"
    assert "resetchannels" in root
    assert not {"allkeys", "allcommands", "allchannels"} & set(root)


def test_a_grant_can_still_be_widened_after_default_is_disabled(users) -> None:
    """The recovery story the whole cutover rests on has to survive step 4.

    A rule that is too narrow produces `NOPERM`; all three participants classify
    that transient and back off rather than losing data; an operator widens the
    grant live with one `ACL SETUSER`. That last step needs `+acl`, and once
    `default` is disabled the only user holding it is this one - without it the
    documented recovery becomes "edit the file and restart", which on this
    instance is a cohort-wide event.

    Separate from `brokeradmin` on purpose. That user holds `~*` because `INFO`
    and the DLQ sweep need it, so its narrow command list is the only boundary
    it has, and `+acl` would let it grant itself `+xadd`. The observer cannot
    change; the changer cannot read.
    """
    assert "+acl" in users["acladmin"]
    assert "+acl" not in users["brokeradmin"]
    for user in SERVICE_USERS:
        assert "+acl" not in users[user]


def test_the_nodes_diagnostics_survive_disabling_default(users) -> None:
    """`user default off` must not take `CLIENT LIST` and `ACL LOG` with it.

    Both earned their place during the cutover. `ACL LOG` found archiver's
    `config|get` denial in one command, where the alternative was reading three
    services' journals on two hosts this node deliberately cannot reach. And
    `CLIENT LIST`'s `flags=b` is the only reliable way to tell a blocked
    consumer from a client that merely ran a read once - `XINFO CONSUMERS`
    ``idle`` does not update on an empty read, and ``consumers=0`` on a stream
    that has never carried a message means nothing at all.

    They are the OPERATOR'S, which since CannObserv/broker#52 is `acladmin`
    (`+acl` carries `ACL LOG`). The probe issues neither, and no service user
    holds either: connection shape and denial history are the node's business,
    not a participant's.
    """
    assert "+client|list" in users["acladmin"]
    assert "+acl" in users["acladmin"]
    for user in (*SERVICE_USERS, "brokeradmin"):
        assert "+client|list" not in users[user]
        assert not {"+acl", "+acl|log"} & set(users[user])


def test_only_the_operator_can_read_an_acl(users) -> None:
    """`ACL GETUSER` is the mirror test's read, and it is also a credential read.

    It returns the target user's password *hash* - unsalted sha256 - for every
    user on the instance. Until CannObserv/broker#52 the probe held
    `+acl|getuser` for the mirror test, which put every digest behind the one
    credential `exedev` could read without sudo. The test now runs as
    `acladmin`, whose `+acl` reads and changes the ACL anyway, so no other user
    holds any part of it.
    """
    assert "+acl" in users["acladmin"]
    for name, rules in users.items():
        if name == "acladmin":
            continue
        held = {rule for rule in granted_commands(rules) if rule.startswith("+acl")}
        assert not held, f"{name} can read the ACL: {sorted(held)}"


def test_only_the_operator_can_read_the_config(users) -> None:
    """`+config|get` is also `CONFIG GET requirepass` (CannObserv/broker#50).

    Redis 7.0 refuses a first-arg rule on a subcommand, so the grant cannot be
    narrowed to `maxmemory`. The one service caller, archiver's floor check,
    reads the cap from `INFO memory` since CannObserv/archiver#257 - served by
    `+info`, which every service holds. The probe reads the cap there too, and
    lost the grant in CannObserv/broker#52: the config mirror test runs as
    `acladmin` now, and `requirepass` belongs to no user, so what the read
    returns authenticates nobody - the operator's stanza has to say so.
    """
    for name, rules in users.items():
        if name == "acladmin":
            continue
        held = granted_commands(rules) & {"+config", "+config|get", "+@all"}
        assert not held, f"{name} can CONFIG GET requirepass: {sorted(held)}"
    assert "+config|get" in users["acladmin"]
    assert "requirepass" in stanza("acladmin"), (
        "acladmin holds +config|get, and its stanza has to say what requirepass is"
    )


def test_no_user_holds_xdel_on_its_root_permission_set(users) -> None:
    """Deletion is selector-scoped or it is not granted, for every user.

    This is the assertion the `+set` stanza in the tracked file should have been
    able to make about itself. A Redis ACL key pattern applies to **every**
    command on the root permission set, so a root `+xdel` beside
    `~content.replicate` is `XDEL` on a command stream - deleting commands the
    consumer group has not delivered and orphaning the PEL entries naming them,
    which is the exact hazard `docs/STREAMS.md` carves that stream out of the
    trim set for. A selector is the only grammar that scopes a command to a
    pattern, so the rule is: never on the root.
    """
    for name, rules in users.items():
        root, _ = split_rules(rules)
        assert "+xdel" not in root, (
            f"{name} holds +xdel on its root permissions, which applies it to every key "
            f"pattern the user has: {sorted(root_key_patterns(rules))}"
        )


def test_no_xdel_grant_can_name_a_fact_or_command_stream(users) -> None:
    """What the selectors are *for*, asserted against co-core rather than read.

    A dead-letter entry is a copy - the fact carrying the outcome went to
    `content.blobs` or `content.artifacts` and is what issuers actually read - so
    deleting one destroys no unique record. That argument collapses the moment a
    deletion grant can reach the original, and a glob is how that happens
    silently: `~content.*` would admit both `content.fetch.dlq` and
    `content.fetch`.

    Derived from the canonical stream set, so a tenth stream added upstream is
    covered without an edit here.
    """
    for name, rules in users.items():
        for pattern in sorted(selector_patterns(rules, "+xdel")):
            reachable = sorted(s for s in CANONICAL_STREAMS if admits({pattern}, s))
            assert not reachable, (
                f"{name}'s +xdel selector names {pattern!r}, which admits {reachable} - "
                "a deletion grant that can reach the stream the DLQ is a copy OF"
            )


def test_the_drainer_can_delete_from_every_queue_it_drains_and_can_read(users) -> None:
    """The grant broker#12 found missing, derived from the assignment that made it owed.

    `DLQ_DRAINERS` settled who triages each queue in broker#1 Phase 5, and the
    comment above it claimed the assignment "costs nothing under D3 - each
    service already holds `~<its own topic>.dlq` in the draft ACL". The key
    pattern was there; the deletion command was not, so for a year the named
    drainer of `content.replicate.dlq` could fill it and not empty it
    (broker#12).

    **Conditioned on being able to READ the queue, which is not a loophole but
    the honest boundary.** `DLQ_DRAINERS` names replicator as the prospective
    drainer of `info.changes.dlq`, and replicator holds no `~info.changes`
    pattern at all - it cannot consume the stream, let alone triage its queue.
    Granting deletion ahead of the group would be granting it to a service that
    cannot read what it is deleting. The day replicator gets that group, it gets
    the pattern, and this test starts demanding the grant on its own.
    """
    for dlq, drainer in sorted(DLQ_DRAINERS.items()):
        rules = users.get(drainer)
        if rules is None or dlq not in key_patterns(rules):
            continue
        assert admits(selector_patterns(rules, "+xdel"), dlq), (
            f"{drainer} is the drainer of {dlq} and can read it, but holds no +xdel "
            f"selector that names it - it can fill the queue and not empty it"
        )


def test_the_probe_cannot_write_or_delete(users) -> None:
    """`brokeradmin` is instance-wide by necessity - `INFO memory` has no key and
    the DLQ sweep is `SCAN MATCH *.dlq` so it finds queues nobody declared. Wide
    keys make a narrow command list the only remaining boundary.

    Until CannObserv/broker#52 it could also DELETE, from `*.dlq`, as the
    backstop for a queue nobody drains (`DLQ_UNASSIGNED`). The probe never
    issued that; an operator did, and the operator is `acladmin` now. So the
    probe's credential - the one most likely to leak, from a unit or a log -
    can change nothing at all."""
    rules = users["brokeradmin"]
    assert root_key_patterns(rules) == {"*"}
    _root, selectors = split_rules(rules)
    assert not selectors, f"the probe holds a selector: {selectors}"
    written = granted_commands(rules) & {"+xadd", "+xdel", "+xtrim", "+set", "+@all", "+@write"}
    assert not written, f"the probe can write: {sorted(written)}"


def test_the_probe_holds_only_what_it_issues(users) -> None:
    """broker#14's principle, with no exceptions left to explain.

    Until CannObserv/broker#52 `brokeradmin` had three callers - the probe, an
    operator at a `redis-cli`, and these deploy tests - and a grant the probe
    never issued had to NAME the other caller in its stanza (broker#32), since
    `src/broker/` cannot show either. #52 moved the operator and the tests to
    `acladmin`, so the probe is the only caller left, and the rule collapses to
    the one the header states: an identity holds what it uses. Every command on
    the line is one `src/broker/` issues, or it comes off.
    """
    unissued = sorted(
        command for command in granted_commands(users["brokeradmin"]) if not issued_in_src(command)
    )
    assert not unissued, (
        f"nothing in src/broker/ issues {', '.join(unissued)}, and brokeradmin has no caller "
        "but the probe since CannObserv/broker#52: cut the grant, or give it to acladmin"
    )


#: redis-py client methods that are not Redis commands.
_CLIENT_LIFECYCLE = frozenset({"aclose", "close"})


def probe_commands(source: str) -> set[str]:
    """The Redis commands ``bus_health.py`` issues through its ``client``.

    redis-py spells a subcommand with ``_`` (``xinfo_groups`` is
    ``XINFO GROUPS``) and an iterator with an ``_iter`` suffix
    (``scan_iter`` is ``SCAN``), so each method maps to ``container|sub``.
    """
    methods = set(re.findall(r"\bclient\.([a-z_]+)\(", source)) - _CLIENT_LIFECYCLE
    return {m.removesuffix("_iter").replace("_", "|", 1) for m in methods}


def test_everything_the_probe_issues_is_granted(users) -> None:
    """The other direction of the test above (CR 9 of broker#52).

    That one fails a grant nothing issues; this fails an issue nothing grants.
    Since #52 the line is exactly the probe's set, so a new ``client.xlen(`` in
    ``src/broker/bus_health.py`` would pass every other test here and then be
    a NOPERM on the node every tick - with the probe that reports NOPERMs being
    the one hitting it. Read off the client calls rather than off the grant, so
    it cannot agree with the line by construction.
    """
    issued = probe_commands((BROKER_SOURCE / "bus_health.py").read_text())
    assert {"info", "scan", "xrange"} <= issued, f"the call-site scan found only {issued}"
    ungranted = sorted(c for c in issued if not holds(granted_commands(users["brokeradmin"]), c))
    assert not ungranted, (
        f"src/broker/bus_health.py issues {ungranted}, which brokeradmin is not granted - "
        f"widen it live as acladmin and in {ACL_FILE.name}, with the call site named"
    )


async def test_the_probes_connection_is_denied_nothing(fresh_acl_broker) -> None:
    """On the wire, what the two tests above claim of the line: a tick's
    connect and first read log no denial as ``brokeradmin``.

    redis-py's default ``driver_info`` sends ``CLIENT SETINFO`` twice on every
    connect. Valkey 7.2 checks it against a grant ``brokeradmin`` does not hold,
    two denials a tick, one ``ACL LOG`` entry counting them (#85); 7.0 rejects
    the subcommand before the ACL sees it. So this fails on Valkey unless the
    probe connects with ``driver_info=None``, and passes on 7.0 either way
    (#102). Built by ``probe_client``, the timer's own construction, not a copy
    of its kwargs.
    """
    url = f"redis://brokeradmin@127.0.0.1:{fresh_acl_broker.port}/0"
    client = probe_client(url, PASSWORD)
    try:
        assert await client.info("server")
    finally:
        await client.aclose()
    log = fresh_acl_broker("acladmin").acl_log()
    denied = [entry for entry in log if entry["username"] == "brokeradmin"]
    assert not denied, f"the probe's connection was denied: {denied}"


def test_the_call_site_scan_maps_redis_py_methods_to_commands() -> None:
    source = "await client.xinfo_groups(t)\nasync for k in client.scan_iter(m)\nclient.ping()\n"
    assert probe_commands(source + "await client.aclose()") == {"xinfo|groups", "scan", "ping"}
    assert not holds({"+info", "+xinfo"}, "ping")
    assert holds({"+info", "+xinfo"}, "xinfo|groups")


def test_the_operator_identity_says_why_its_trim_stops_at_dead_letter_queues(users) -> None:
    """A capability withheld on purpose.

    `acladmin` is the credential an operator holds at a `redis-cli` since
    CannObserv/broker#52, it reads every key on the instance, and its `+xtrim`
    is confined to `~*.dlq`. With `default` `off` and no service selector
    naming them, that confinement is why nothing on this broker can `XTRIM` a
    stream the inventory says is never XTRIMmed (CannObserv/broker#34).
    `acladmin` could lift it with its own `+acl`, so it is a guard against the
    incident reflex, not against intent - and the moment somebody reaches for
    one is an incident, where "the operator should be able to trim anything"
    sounds like help. So the stanza has to name every stream the confinement
    protects, where whoever widens it reads it.
    """
    assert selector_patterns(users["acladmin"], "+xtrim") == {"*.dlq"}
    assert selector_patterns(users["acladmin"], "+xdel") == {"*.dlq"}
    root, _ = split_rules(users["acladmin"])
    assert not {"+xtrim", "+xdel", "+xadd"} & set(root), "acladmin writes on its root"
    prose = stanza("acladmin")
    unnamed = sorted(topic for topic in documented_never_xtrimmed() if topic not in prose)
    assert not unnamed, (
        f"acladmin's +xtrim is confined to *.dlq so that nobody can trim {unnamed}, and "
        f"its stanza in {ACL_FILE.name} does not say so"
    )


#: What a restart window issues, which was `default`'s until CannObserv/broker#52
#: (docs/RESTART-WINDOW.md): the snapshot, the AOF rewrite and its progress, the
#: live cap change, and the database-index checks `redis-cli -n` makes.
WINDOW_COMMANDS = ("+save", "+bgrewriteaof", "+info", "+config|set", "+select")

#: What the operator must never hold, `+acl` notwithstanding: the reflexes that
#: destroy data. `acladmin` can grant itself any of them, and has to say so.
OPERATOR_WITHHELD = ("+flushall", "+flushdb", "+shutdown", "+@all", "+@dangerous", "+xadd")


def test_the_operator_runs_the_window_and_holds_no_destructive_command(users) -> None:
    """The window moved to `acladmin`, by name and without `+@all` (CannObserv/broker#52).

    `+acl` already reaches everything - it can create a user with `+@all` - so
    the window's commands add no reach. They are granted by name anyway, so a
    typo at a `redis-cli` cannot `FLUSHALL`.
    """
    granted = granted_commands(users["acladmin"])
    missing = sorted(set(WINDOW_COMMANDS) - granted)
    assert not missing, f"acladmin cannot run a restart window: {missing}"
    held = sorted(set(OPERATOR_WITHHELD) & granted)
    assert not held, f"acladmin holds destructive grants: {held}"


# --- the patch run's save (broker#220) ---

#: What patching-hosts' ``recovery-point.sh`` sends as the knob's datastore user
#: before it starts the backup (``bgsave_wait``): LASTSAVE, BGSAVE, then INFO
#: persistence until the save ends. PING is the login check after a mint or a
#: rotation, the one command that proves the credential without a save.
PATCHING_COMMANDS = {"+ping", "+info", "+bgsave", "+lastsave"}


def test_the_patching_user_can_save_and_nothing_else(users) -> None:
    """An unattended run logs in as it, so it is the save alone: no key, no
    channel, no selector, and none of ``acladmin``'s ``+acl``. Not ``+save``
    either: the reboot chain sends SAVE as this user only where a stop would not
    persist the store, and ``appendonly yes`` does."""
    assert "on" in users["patching"] and "resetchannels" in users["patching"]
    root, selectors = split_rules(users["patching"])
    assert granted_commands(users["patching"]) == PATCHING_COMMANDS
    assert not root_key_patterns(users["patching"]) and not selectors


def test_the_patching_user_takes_a_save_as_the_skill_does(fresh_acl_broker) -> None:
    """On the wire, in ``bgsave_wait``'s order, and refused what it must not
    reach. ``ACL LOG`` holds the refusals alone, so the save itself adds no
    entry on the node."""
    # ``driver_info=None``: the skill's client is ``valkey-cli``, which sends no
    # CLIENT SETINFO, and redis-py's would log two denials.
    client = redis_pkg.Redis(
        host="127.0.0.1",
        port=fresh_acl_broker.port,
        username="patching",
        password=PASSWORD,
        driver_info=None,
        decode_responses=True,
    )
    admin = fresh_acl_broker("acladmin")
    assert client.ping()
    before = client.lastsave()
    # LASTSAVE counts whole seconds; the skill waits for it to move past the first.
    time.sleep(1.1)
    assert client.bgsave()
    deadline = time.time() + 10
    while time.time() < deadline:
        info = client.info("persistence")
        if not info["rdb_bgsave_in_progress"] and client.lastsave() > before:
            break
        time.sleep(0.1)
    assert info["rdb_last_bgsave_status"] == "ok" and client.lastsave() > before
    assert not admin.acl_log(), "the save was denied something"
    for refused in (
        ("SAVE",),
        ("BGREWRITEAOF",),
        ("CONFIG", "GET", "requirepass"),
        ("ACL", "LOG"),
        ("SCAN", "0"),
        ("XLEN", "content.fetch"),
        ("SHUTDOWN", "NOSAVE"),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            client.execute_command(*refused)
    client.close()


# --- ACL LOG's other half: denials that are not faults (broker#48) ---

NOT_A_FAULT_TITLE = "# DENIALS THAT ARE NOT FAULTS"

#: Every runbook and deploy doc that reads `ACL LOG` for the operator.
RUNBOOKS = sorted(
    [
        *(Path(__file__).resolve().parents[2] / "docs").glob("*.md"),
        *(ACL_FILE.parent).glob("*.md"),
    ]
)

# `#   <user> <reason> <object> <command> <utc> <who>: <why>`, one row per line.
# Indented further than prose (`# `), which is how a malformed row is told from a
# sentence: any line in the section indented like a row has to parse as one.
_NOT_A_FAULT_ROW = re.compile(
    r"^#\s{3,}(?P<user>[a-z]+)\s+(?P<reason>command|key|auth)\s+(?P<object>\S+)\s+"
    r"(?P<command>[a-z|]+|-)\s+(?P<utc>\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)\s+(?P<why>\S.*:\s\S.*)$"
)


def not_a_fault_rows() -> list[dict[str, str]]:
    """The rows under the title, up to the first line that is not a comment."""
    lines = ACL_FILE.read_text().splitlines()
    starts = [i for i, line in enumerate(lines) if line.startswith(NOT_A_FAULT_TITLE)]
    assert len(starts) == 1, f"{ACL_FILE.name} needs exactly one '{NOT_A_FAULT_TITLE}' section"
    rows = []
    for line in lines[starts[0] + 1 :]:
        if not line.startswith("#"):
            break
        if line.startswith("#   "):
            match = _NOT_A_FAULT_ROW.match(line)
            assert match, f"not a well-formed not-a-fault row: {line!r}"
            rows.append(match.groupdict())
    return rows


def holds(granted: set[str], command: str) -> bool:
    """Whether a `+command` set grants ``command`` (`container|sub` or whole)."""
    categories = {rule for rule in granted if rule.startswith("+@")} - {"+@all"}
    assert not categories, f"category grants {categories} need resolving before this can answer"
    container = command.partition("|")[0]
    return bool(granted & {"+@all", f"+{command}", f"+{container}"})


def test_the_not_a_fault_list_has_rows_and_names_real_users(users) -> None:
    """An operator reading `ACL LOG` needs both halves of the explanation.

    Grants read off a denial are named in each user's stanza; a denial that
    produced no grant and never will - a peer's verification probe, an agent's
    ad-hoc read, a runbook run against a stale credential - is named here
    (broker#48). A row for a user that does not exist explains nothing.
    """
    rows = not_a_fault_rows()
    assert rows, f"{NOT_A_FAULT_TITLE} has no rows"
    strangers = sorted({row["user"] for row in rows} - set(users))
    assert not strangers, f"not-a-fault rows name users with no ACL: {strangers}"


def test_a_not_a_fault_row_is_still_a_denial(users) -> None:
    """The row goes stale the moment a grant would explain the same entry.

    A command row names a command the user still cannot issue by any route. A
    key row names the command that was refused on the key: the user holds that
    command - otherwise Redis logs `reason command`, not `key` - and no route
    that grants it admits the key. Once either stops being true the entry has
    moved to the other half - the file's grant provenance, in its header or the
    user's stanza - and the row has to follow it rather than explain a denial
    that can no longer occur.

    A `-` rule (`default`'s `-@all`) is refused rather than guessed at: `holds`
    reads `+` rules only, so it would call an excluded command held and fail the
    row for the wrong reason. An `auth` row reads no grant, so `default`'s
    failed AUTHs - a tool authenticating with `requirepass`, nobody's since
    broker#52 - are judged like any other user's (broker#67).
    """
    stale = []
    for row in not_a_fault_rows():
        rules = users[row["user"]]
        subtractions = [rule for rule in rules if rule.startswith("-")]
        assert row["reason"] == "auth" or not subtractions, (
            f"{row['user']} carries {subtractions}; teach this test to resolve them "
            "before a not-a-fault row for that user can be judged"
        )
        root, _ = split_rules(rules)
        if row["reason"] == "command":
            if row["command"] != row["object"] or holds(granted_commands(rules), row["object"]):
                stale.append(row)
        elif row["reason"] == "key":
            command = row["command"]
            on_root = holds(granted_commands(root), command)
            reaches = (on_root and admits(root_key_patterns(rules), row["object"])) or admits(
                selector_patterns(rules, f"+{command}"), row["object"]
            )
            if not holds(granted_commands(rules), command) or reaches:
                stale.append(row)
        # redis-py authenticates through `HELLO <proto> AUTH <user> <pw>`, so its
        # failures log `HELLO` where redis-cli's log `AUTH`.
        elif row["object"] not in {"AUTH", "HELLO"} or row["command"] != "-":
            stale.append(row)
    assert not stale, f"these not-a-fault rows no longer describe a denial: {stale}"


def test_every_acl_log_read_in_a_runbook_names_both_explanations() -> None:
    """A runbook that reads `ACL LOG` must say what counts as explained.

    "Quiet: nothing newer than the last fix" treated every benign entry as the
    thing to chase, so each conscientious check raised the noise floor of the
    next one (broker#48). The check is now: an entry is explained if a stanza's
    grant provenance or the not-a-fault list names it, and anything in neither
    is the fault.
    """
    # A command line ends at `ACL LOG [count]`, then a comment or nothing -
    # whichever client runs it. Prose names the log mid-sentence, in backticks.
    reads = [
        (f"{path.name}:{number}", line)
        for path in RUNBOOKS
        for number, line in enumerate(path.read_text().splitlines(), 1)
        if re.search(r"\bACL LOG\b(\s+\d+)?\s*(#|$)", line)
    ]
    assert reads, "no runbook reads ACL LOG; this test would pass by matching nothing"
    unnamed = [
        where for where, line in reads if not {"provenance", "not-a-fault"} <= set(line.split())
    ]
    assert not unnamed, f"these ACL LOG reads do not name both explanations: {unnamed}"


# --- does it actually parse? ---


def test_anonymous_access_is_refused_at_first_load(tracked_acl_broker) -> None:
    """Startup alone proves the file parsed - redis aborts on an ACL error and
    refuses the whole file rather than one line. This adds the assertion that
    matters more: **the restart that enables `aclfile` must not open the broker.**

    An aclfile that omits `default` makes it `nopass`, so an anonymous client is
    served while `CONFIG GET requirepass` still reports a password. This test is
    what stands between that and a tailnet-bound broker with no door on it.

    The refusal arrives as an `AuthenticationError` on the handshake rather than
    a `NOAUTH` reply, because redis-py sends `HELLO` on connect. Pinned in that
    shape because it is what a service reports at the cutover if its credential
    is wrong.
    """
    with pytest.raises(redis_pkg.exceptions.AuthenticationError):
        tracked_acl_broker().ping()


@contextlib.contextmanager
def _enabled(tracked_acl_broker, user: str):
    """``user``, switched ``on`` by `acladmin` for the block and ``off`` after.

    For the identity the tracked file ships ``off`` - `default`, whose rules
    are still worth exercising. Issued WITHOUT re-supplying a password: that is
    the assertion that ``off`` leaves the password set intact, which is what
    makes carrying one on a disabled user worth its apparent redundancy.
    """
    admin = tracked_acl_broker("acladmin")
    admin.execute_command("ACL", "SETUSER", user, "on")
    try:
        yield tracked_acl_broker(user)
    finally:
        admin.execute_command("ACL", "SETUSER", user, "off")


def test_enabling_default_admits_no_read_command_and_no_operator(tracked_acl_broker) -> None:
    """The tombstone, exercised (CannObserv/broker#52, #101).

    The tracked file ships `default off`, so on this throwaway server the shared
    identity is refused from the first load - the state the production broker
    has been in since 2026-09-10. Until #52 the undo was the window's opening
    move: one `ACL SETUSER default on` as `acladmin`, and `default` held
    `+@all`. Since #101 the same flip admits a user who can write keys and do
    nothing else: no read, no `PING`, no `INFO`, no `CONFIG`, no `ACL`, no
    `FLUSHALL` - and the production password is the digest of a value nobody
    kept, so the flip is neither a window nor a way in.

    What it can do is pinned rather than discovered: `XADD`, as one instance of
    `+@write`, on a key nothing else on this module-shared server reads.
    `XCLAIM`/`XAUTOCLAIM` return the entries they move, `%W` or not.
    """
    with pytest.raises(redis_pkg.exceptions.AuthenticationError):
        tracked_acl_broker("default").ping()
    # The per-service users are untouched by it - that is the whole point.
    assert tracked_acl_broker("archiver").ping()

    with _enabled(tracked_acl_broker, "default") as default:
        for refused in (
            default.ping,
            lambda: default.info("server"),
            lambda: default.xrange(CONTENT_FETCH),
            lambda: default.xreadgroup("g", "c", {CONTENT_FETCH: "0"}),
            lambda: default.get(CONTENT_FETCH),
            lambda: default.config_set("maxmemory", "0"),
            lambda: default.execute_command("ACL", "SETUSER", "default", "+@all"),
            default.flushall,
        ):
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                refused()
        assert default.xadd("flip.residue", {"k": "v"})
    with pytest.raises(redis_pkg.exceptions.AuthenticationError):
        tracked_acl_broker("default").ping()


def test_the_operator_can_run_a_window_and_not_flush(tracked_acl_broker) -> None:
    """docs/RESTART-WINDOW.md's commands, as the user that now issues them."""
    admin = tracked_acl_broker("acladmin")
    assert admin.save()
    assert admin.bgrewriteaof()
    assert "aof_rewrite_in_progress" in admin.info("persistence")
    maxmemory = admin.config_get("maxmemory")["maxmemory"]
    assert admin.config_set("maxmemory", maxmemory)
    assert admin.execute_command("SELECT", "0")
    for refused in (admin.flushall, admin.flushdb, lambda: admin.xadd(CONTENT_FETCH, {"k": "v"})):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_archiver_is_refused_content_blobs_but_served_its_own_streams(tracked_acl_broker) -> None:
    """The enforcement this whole file exists for, exercised rather than read.

    `content.blobs` was an unqualified role rule in archiver's guidelines -
    documentation nobody could enforce. Here the broker refuses it. A key-pattern
    denial is also the quieter of the two ACL mistakes, so it is the one worth an
    end-to-end assertion.

    The stream it *is* served is `info.changes`, which it produces. This test
    used `content.revisions` until broker#14 and passed - archiver consumes that
    stream and could publish to it, which is the whole shape broker#14 closed:
    the denial half of this test was real, and the grant half was the bug next
    to it.
    """
    client = tracked_acl_broker("archiver")
    assert client.xadd(INFO_CHANGES, {"k": "v"})
    with pytest.raises(redis_pkg.exceptions.NoPermissionError):
        client.xadd(CONTENT_BLOBS, {"k": "v"})
    with pytest.raises(redis_pkg.exceptions.NoPermissionError):
        client.xadd(CONTENT_REVISIONS, {"k": "v"})


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_a_service_is_served_the_streams_it_produces_and_refused_the_rest(
    tracked_acl_broker, user
) -> None:
    """broker#14 with redis's own matcher instead of ``fnmatch``.

    Both halves on every canonical stream, because the two mistakes fail
    differently: a selector that is too narrow produces `NOPERM`, which all
    three participants classify transient, so a publisher backs off and an
    operator widens the grant live with one `ACL SETUSER` - loud and
    recoverable. A selector that is too wide is silent forever, and is the
    condition that existed here until this test did.

    `XTRIM` is refused wherever `XADD` is: a consumer that cannot publish to a
    stream must not be able to cap it either, and since broker#34 the two can
    sit in different selectors.
    """
    client = tracked_acl_broker(user)
    producers = documented_producers()
    for topic, producer in sorted(producers.items()):
        if user in producer:
            assert client.xadd(topic, {"k": "v"}), f"{user} produces {topic} and was refused"
        else:
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                client.xadd(topic, {"k": "v"})
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                client.xtrim(topic, maxlen=0)


def test_nobody_can_xtrim_a_stream_the_inventory_never_xtrims(tracked_acl_broker, users) -> None:
    """The broker-side backing for archiver's trim allowlist, against a live server.

    `content.replicate` is a command stream: an `XTRIM` there deletes commands
    the consumer group has not been delivered and orphans the PEL entries naming
    them. ../docs/STREAMS.md says it is never trimmed, and archiver's drain loop
    leaves it out of `trim_topics` (CannObserv/archiver#239) - one participant's
    allowlist, in a repo the broker does not see, for a stream two participants
    could both cap.

    Over every stream the inventory says is never XTRIMmed, which since
    CannObserv/broker#34 includes `info.registry` - capped by its producer on
    every publish, and by nobody else, because its consumers boot from `0-0`.

    Over every enabled user rather than the two that touch the stream, because
    the interesting failure is a grant arriving on a user nobody was thinking
    about. `default` is excluded by being `off`: it is declared `+@all` and
    cannot authenticate, and the day it is re-enabled for a window is a day the
    runbook already treats as break-glass.
    """
    never_xtrimmed = sorted(documented_never_xtrimmed())
    assert never_xtrimmed, f"no inventory row says {NEVER_XTRIMMED}** - has the table moved?"
    with _seeder(tracked_acl_broker) as seeder:
        for topic in never_xtrimmed:
            seeder.xadd(topic, {"k": "v"})
    for name, rules in sorted(users.items()):
        if "off" in rules:
            continue
        client = tracked_acl_broker(name)
        for topic in never_xtrimmed:
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                client.xtrim(topic, maxlen=0)


def test_archiver_caps_the_registry_by_publishing_and_info_changes_by_trimming(
    tracked_acl_broker,
) -> None:
    """The two retention paths archiver runs, under the grant broker#34 left it.

    Narrowing `+xtrim` off `info.registry` is safe only because the registry's
    cap never needed it: `BusPublish.maxlen` puts `MAXLEN` on the `XADD`, and an
    ACL is checked against the command, not its arguments. That was inferred
    from one live publish in CannObserv/archiver#234; here it is asserted, with
    the same approximate trim archiver sends and at the cap the probe mirrors.
    And `info.changes` keeps the `XTRIM` its drain loop issues every twentieth
    iteration - the only trim archiver runs, and the one CannObserv/archiver#239
    found can silently stop, which the bus-health probe's length check detects
    from outside archiver.
    """
    client = tracked_acl_broker("archiver")
    assert client.xadd(INFO_REGISTRY, {"k": "v"}, maxlen=REGISTRY_PRODUCER_MAXLEN, approximate=True)
    assert client.xadd(INFO_CHANGES, {"k": "v"})
    assert client.xtrim(INFO_CHANGES, maxlen=CHANGES_PRODUCER_MAXLEN, approximate=True) == 0


def test_watcher_caps_its_republished_stream_by_publishing(tracked_acl_broker) -> None:
    """The capped stream watcher publishes, under the grant broker#41 left it.

    `info.watch-status` is capped by `BusPublish.maxlen`: the `MAXLEN` rides the
    `XADD`, which an ACL checks as `XADD`. So the cap survives a watcher holding
    no `+xtrim` at all - the shape
    `test_archiver_caps_the_registry_by_publishing_and_info_changes_by_trimming`
    proved for the registry - and a separate trim is refused. `content.fetch-policy`
    was the other until the jump: its `XADD` is refused since CannObserv/broker#95,
    so a regressed producer there is a NOPERM, not a second LWW writer.
    """
    client = tracked_acl_broker("watcher")
    assert client.xadd(INFO_WATCH_STATUS, {"k": "v"}, maxlen=LWW_PRODUCER_MAXLEN, approximate=True)
    for refused in (
        lambda: client.xtrim(INFO_WATCH_STATUS, maxlen=LWW_PRODUCER_MAXLEN, approximate=True),
        lambda: client.xadd(
            CONTENT_FETCH_POLICY, {"k": "v"}, maxlen=LWW_PRODUCER_MAXLEN, approximate=True
        ),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_replicator_cannot_replace_a_stream_with_a_string(tracked_acl_broker) -> None:
    """What `+set` cost while it sat on the root permission set.

    A key pattern applies to every command the user holds, so `+set` landed on
    every stream pattern on replicator's line too - and `SET content.fetch
    <string>` replaces a live stream, its groups and their PELs with a string.
    Nothing in replicator issues `SET` against a topic; the selector is what
    makes that a property of the broker rather than of the client's source.
    """
    client = tracked_acl_broker("replicator")
    # A command id of its own: the server is module-scoped and replicator holds
    # no `+del`, so a key written here would still be there when the dedupe test
    # below asks its own `SET .. NX` to return True.
    key = dedupe_key(CONTENT_FETCH, "01ARZ3NDEKTSV4RRFFQ69G5NOT")
    assert client.set(key, "x", nx=True, ex=60) is True
    for topic in sorted(CANONICAL_STREAMS):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            client.set(topic, "clobbered")


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_each_service_can_read_the_version_and_be_health_checked(tracked_acl_broker, user) -> None:
    """+info and +ping, exercised. Both were absent from the draft and both fail
    as something other than a permissions problem: a warn-only floor check going
    permanently blind, and idle-connection health checks failing."""
    client = tracked_acl_broker(user)
    assert client.info("server")["redis_version"]
    assert client.ping()


@pytest.mark.parametrize("user", SERVICE_USERS)
def test_each_service_reads_the_cap_without_reading_the_config(tracked_acl_broker, user) -> None:
    """`INFO memory` is the floor check's cap read, and `CONFIG GET` is refused.

    The first half is what makes revoking `+config|get` free: a service that
    loses it still sees `maxmemory` (CannObserv/broker#50).
    """
    client = tracked_acl_broker(user)
    assert client.info("memory")["maxmemory"] is not None
    with pytest.raises(redis_pkg.exceptions.NoPermissionError):
        client.config_get("requirepass")


_TRACKED = parse_users(ACL_FILE.read_text())


@pytest.mark.parametrize("user", sorted(set(_TRACKED) - {"acladmin"}))
def test_only_the_operator_can_read_requirepass(tracked_acl_broker, user) -> None:
    """Every declared user but `acladmin` is refused `CONFIG GET requirepass`.

    The claim the acladmin stanza makes, over every user the file declares -
    the probe included since CannObserv/broker#52. Asked of redis rather than of
    the rules, because a refusal can rest on a subtraction (`default`'s `-@all`)
    the parsing helpers here do not model.
    A user shipped `off` is switched on for the question, since the question is
    about its rules.
    """
    if "off" in _TRACKED[user]:
        with (
            _enabled(tracked_acl_broker, user) as client,
            pytest.raises(redis_pkg.exceptions.NoPermissionError),
        ):
            client.config_get("requirepass")
        return
    with pytest.raises(redis_pkg.exceptions.NoPermissionError):
        tracked_acl_broker(user).config_get("requirepass")


def test_the_probe_can_sweep_but_cannot_change_anything(tracked_acl_broker) -> None:
    """`brokeradmin` holds `~*` because `INFO memory` has no key and the DLQ
    sweep must find queues nobody declared. Wide keys make the command list the
    only remaining boundary, so the assertion is on what it cannot do - which
    since CannObserv/broker#52 includes every read that was the operator's."""
    client = tracked_acl_broker("brokeradmin")
    assert client.info("memory")["maxmemory"] is not None
    assert list(client.scan_iter(match="*.dlq")) == []
    with _seeder(tracked_acl_broker) as seeder:
        parked = seeder.xadd("nobody.claims.this.dlq", {"k": "v"})
        for refused in (
            lambda: client.xadd(CONTENT_REVISIONS, {"k": "v"}),
            lambda: client.xdel("nobody.claims.this.dlq", parked),
            lambda: client.xtrim("nobody.claims.this.dlq", maxlen=0),
            lambda: client.config_get("maxmemory"),
            lambda: client.acl_getuser("acladmin"),
            lambda: client.execute_command("ACL", "LOG"),
            client.client_list,
            client.ping,
        ):
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                refused()
        tracked_acl_broker("acladmin").xdel("nobody.claims.this.dlq", parked)


@pytest.mark.parametrize("topic", REPLICATOR_COMMAND_STREAMS)
def test_replicator_can_dedupe_a_command_on_every_command_stream(tracked_acl_broker, topic) -> None:
    """The pure test above matches globs with ``fnmatch``; this one uses Redis's
    own matcher, on both of the commands these keys ever see.

    ``SET .. NX EX`` is the write after a completed handler and ``EXISTS`` is the
    read before the next one. Nothing else touches them - no ``GET``, no
    ``DEL``, no ``TTL`` (CannObserv/broker#9, and Replicator's own CI AST-scans
    ``src/`` to keep that surface closed), which is why this asserts exactly two
    and then asserts the third is refused: a grant that is too *wide* is the one
    mistake the pattern checks cannot see, so it is written as an explicit
    denial, the way the archiver/``content.blobs`` assertion is.
    """
    client = tracked_acl_broker("replicator")
    key = dedupe_key(topic, SAMPLE_COMMAND_ID)

    assert client.set(key, "some-message-id", nx=True, ex=86400) is True
    assert client.exists(key) == 1
    # The window is not extended by a redelivery: the second SET is a no-op.
    assert client.set(key, "another-message-id", nx=True, ex=86400) is None
    # And the surface stops there - the value is never read back, only its
    # existence, so the grant must not stretch to GET, DEL or TTL.
    for refused in (lambda: client.get(key), lambda: client.delete(key), lambda: client.ttl(key)):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


@pytest.mark.parametrize("topic", REPLICATOR_COMMAND_STREAMS)
def test_replicator_can_count_a_commands_deliveries_on_every_command_stream(
    tracked_acl_broker, topic
) -> None:
    """The delivery ceiling's read, in the form `_delivery_count` sends it.

    One entry, delivered to replicator's own group and then reclaimed the way
    `claim_stale` reclaims it: `times_delivered` must read 1 and then 2. In
    replicator a reclaim is the only thing that advances it, because
    co-core-aio's consumer reads `>` and nothing else; a history read
    (`XREADGROUP ... 0`) would advance it too, measured on 7.0.15. A refused
    `XPENDING` here is a ceiling that cannot fire (CannObserv/broker#39).

    The group is created at `$` by replicator itself - it holds
    `+xgroup|create` - so entries earlier tests left on the stream are never
    delivered to it, and the read names exactly the one entry seeded here.
    """
    client = tracked_acl_broker("replicator")
    group = group_name(topic, "replicator")
    client.xgroup_create(topic, group, id="$", mkstream=True)
    with _seeder(tracked_acl_broker) as seeder:
        entry = seeder.xadd(topic, {"k": "v"})
    ((_stream, [(delivered, _fields)]),) = client.xreadgroup(group, "worker", {topic: ">"}, count=1)
    assert delivered == entry, f"{group} was delivered {delivered}, not the entry seeded here"

    def times_delivered() -> int:
        (pending,) = client.xpending_range(topic, group, min=entry, max=entry, count=1)
        return pending["times_delivered"]

    assert times_delivered() == 1
    client.xautoclaim(topic, group, "worker", min_idle_time=0)
    assert times_delivered() == 2
    # The other rare-path read (CannObserv/replicator#129): XRANGE by id, the
    # re-read of a frame that never decoded, before it is dead-lettered.
    ((reread, _fields),) = client.xrange(topic, min=entry, max=entry)
    assert reread == entry


@contextlib.contextmanager
def _seeder(tracked_acl_broker, *extra_rules: str):
    """A throwaway publisher, because no tracked user can write everywhere.

    These tests need bait on a stream the user under test cannot publish to -
    that denial being half of what is asserted - and `acladmin` holds no
    `+xadd`. Created with the same throwaway password the fixture connects
    with, and deleted in a `finally` so the module-scoped server is left as the
    tracked file describes it.

    ``extra_rules`` for the caller that needs bait it cannot make with `XADD`
    alone - a consumer group, whose creation is a grant no tracked user holds
    on an arbitrary stream. Kept opt-in rather than folded into the default:
    every rule this user holds is a rule the assertions around it are not
    testing.
    """
    admin = tracked_acl_broker("acladmin")
    admin.execute_command(
        "ACL", "SETUSER", "seed", "on", f">{PASSWORD}", "~*", "+xadd", *extra_rules
    )
    try:
        yield tracked_acl_broker("seed")
    finally:
        admin.execute_command("ACL", "DELUSER", "seed")


@pytest.mark.parametrize("topic", sorted(CANONICAL_STREAMS))
def test_a_drainer_can_empty_its_own_queue_and_not_the_stream_it_copies(
    tracked_acl_broker, topic
) -> None:
    """The selector, enforced by redis rather than asserted against the file.

    Parametrised over every canonical stream and skipped where no drainer holds
    the grant, so the pair under test is always (the queue it may empty, the
    stream that queue copies FROM) for one topic. That pairing is the property
    which makes "a dead-letter entry is only a copy" safe to rely on: the static
    test can say the pattern does not admit the stream, and this says redis
    agrees.
    """
    dlq = dlq_name(topic)
    drainer = DLQ_DRAINERS.get(dlq)
    if drainer is None:
        pytest.skip(f"no drainer assigned for {dlq}")
    rules = parse_users(ACL_FILE.read_text()).get(drainer)
    if rules is None or not admits(selector_patterns(rules, "+xdel"), dlq):
        pytest.skip(f"{drainer} holds no +xdel selector naming {dlq}")

    client = tracked_acl_broker(drainer)
    with _seeder(tracked_acl_broker) as seeder:
        dlq_id = seeder.xadd(dlq, {"k": "v"})
        topic_id = seeder.xadd(topic, {"k": "v"})
        assert client.xdel(dlq, dlq_id) == 1, f"{drainer} cannot drain {dlq}"
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            client.xdel(topic, topic_id)


def test_the_probe_can_read_a_groups_position_without_joining_it(tracked_acl_broker) -> None:
    """CannObserv/broker#20's claim that its check costs no grant, made to redis.

    The undelivered-age check reads a group's ``last-delivered-id`` from
    ``XINFO GROUPS`` and dates the first entry after it with an exclusive
    ``XRANGE``. Both are introspection ``brokeradmin`` already holds, so the
    check shipped without touching this file - and that is worth an assertion
    rather than a sentence, because the cheapest way to make such a check work
    is to widen the probe's credential, and the second cheapest is to join the
    group.

    **Joining is the one that must stay impossible.** ``XREADGROUP`` from a
    probe silently takes delivery of another service's messages - the messages
    would be marked delivered, to a consumer that will never ack them - which is
    the rule ``tests/deploy/test_bus_health_units.py`` pins at the unit level
    and this pins at the credential level. ``XGROUP CREATE`` is refused for the
    neighbouring reason: a probe that can create a group can create it under the
    wrong name and then report it healthy.
    """
    probe = tracked_acl_broker("brokeradmin")
    with _seeder(tracked_acl_broker, "+xgroup") as seeder:
        seeder.xadd(CONTENT_REVISIONS, {"k": "v"})
        seeder.xgroup_create(CONTENT_REVISIONS, "archiver.revisions", id="0")

        (group,) = probe.xinfo_groups(CONTENT_REVISIONS)
        assert group["last-delivered-id"] == "0-0"
        assert probe.xrange(CONTENT_REVISIONS, min="(0-0", count=1), "the exclusive range is read"

        for refused in (
            lambda: probe.xreadgroup("archiver.revisions", "probe", {CONTENT_REVISIONS: ">"}),
            lambda: probe.xgroup_create(CONTENT_REVISIONS, "brokeradmin.revisions", id="0"),
        ):
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                refused()


def test_the_operator_can_dispose_of_one_dlq_entry_and_nothing_else(tracked_acl_broker) -> None:
    """The backstop half, and the precision it exists to buy.

    `DLQ_UNASSIGNED` makes the broker the drainer of a `*.dlq` key nobody
    claimed, and before broker#12 its only tool was `XTRIM MAXLEN 0` - which on a
    queue holding more than the one triaged entry takes the rest with it. So the
    assertion is not just that a delete is permitted but that **the other entry
    survives it**. `~*.dlq` is deliberately a glob: the queue this exists for is
    by definition one nobody declared. The operator does it, as `acladmin` since
    CannObserv/broker#52; the probe only reports the queue.
    """
    orphan = "nobody.claims.this.dlq"
    operator = tracked_acl_broker("acladmin")
    with _seeder(tracked_acl_broker) as seeder:
        doomed = seeder.xadd(orphan, {"k": "triaged"})
        kept = seeder.xadd(orphan, {"k": "keep"})
        stream_id = seeder.xadd(CONTENT_FETCH, {"k": "v"})
        assert operator.xdel(orphan, doomed) == 1
        assert operator.xlen(orphan) == 1, "a per-entry disposal must leave the rest"
        assert operator.xrange(orphan)[0][0] == kept
        for refused in (
            lambda: operator.xdel(CONTENT_FETCH, stream_id),
            lambda: operator.xtrim(CONTENT_FETCH, maxlen=0),
        ):
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                refused()
        operator.xdel(orphan, kept)


def test_processor_serves_the_processing_pair_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """The processor line exercised the way co-core-aio's driver exercises it
    (CannObserv/broker#62, #75), on redis's own matcher.

    The group is created at `$` by processor itself - it holds `+xgroup|create`,
    and `MKSTREAM` is what the driver's `ensure_group` sends - so only the entry
    seeded here is delivered. Then the read, the reclaim, the ack, the fact it
    publishes, and the dead-letter queue it writes and empties. Every refusal
    below is a boundary the issue names or a grant the driver has no use for.
    """
    client = tracked_acl_broker("processor")
    group = group_name(CONTENT_PROCESS, "processor")
    client.xgroup_create(CONTENT_PROCESS, group, id="$", mkstream=True)
    with _seeder(tracked_acl_broker) as seeder:
        command = seeder.xadd(CONTENT_PROCESS, {"k": "v"})
    ((_stream, [(delivered, _fields)]),) = client.xreadgroup(
        group, "worker", {CONTENT_PROCESS: ">"}, count=1
    )
    assert delivered == command, f"{group} was delivered {delivered}, not the entry seeded here"
    client.xautoclaim(CONTENT_PROCESS, group, "worker", min_idle_time=0)
    assert client.xack(CONTENT_PROCESS, group, command) == 1
    assert client.xadd(CONTENT_DERIVED, {"k": "v"}), "processor cannot publish the fact"

    queue = dlq_name(CONTENT_PROCESS)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xlen(queue) >= 1 and client.xrange(queue, min=parked, max=parked)
    assert client.xdel(queue, parked) == 1, "processor can fill its queue and not empty it"

    for refused in (
        lambda: client.xadd(CONTENT_PROCESS, {"k": "forged"}),
        lambda: client.xtrim(CONTENT_PROCESS, maxlen=0),
        lambda: client.xpending(CONTENT_PROCESS, group),
        lambda: client.xrange(CONTENT_BLOBS),
        lambda: client.xadd(CONTENT_REVISIONS, {"k": "v"}),
        lambda: client.xrange(CONTENT_DERIVED),
        lambda: client.xreadgroup("processor.derived", "worker", {CONTENT_DERIVED: ">"}),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_provisioner_reads_its_group_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """The provisioner line exercised the way its consumer does: the group at
    `$`, a blocking read, the reclaim and the ack; `rebuild`'s XRANGE; and the
    health check. Every write is refused, and so is every read the ask listed
    and the code does not issue (CannObserv/broker#78)."""
    client = tracked_acl_broker("provisioner")
    group = group_name(CONTENT_REVISIONS, "provisioner")
    assert client.ping()
    assert client.info("server")["redis_version"]
    client.xgroup_create(CONTENT_REVISIONS, group, id="$", mkstream=True)
    with _seeder(tracked_acl_broker) as seeder:
        revision = seeder.xadd(CONTENT_REVISIONS, {"k": "v"})
    ((_stream, [(delivered, _fields)]),) = client.xreadgroup(
        group, "co-provisioner", {CONTENT_REVISIONS: ">"}, count=1, block=10
    )
    assert delivered == revision
    client.xautoclaim(CONTENT_REVISIONS, group, "co-provisioner", min_idle_time=0, count=1)
    assert client.xack(CONTENT_REVISIONS, group, revision) == 1
    assert client.xrange(CONTENT_REVISIONS, min="-", max="+", count=100)

    for refused in (
        lambda: client.xadd(CONTENT_REVISIONS, {"k": "forged"}),
        lambda: client.xadd(dlq_name(CONTENT_REVISIONS), {"k": "poison"}),
        lambda: client.xtrim(CONTENT_REVISIONS, maxlen=0),
        lambda: client.xdel(CONTENT_REVISIONS, revision),
        lambda: client.xlen(CONTENT_REVISIONS),
        lambda: client.xinfo_stream(CONTENT_REVISIONS),
        lambda: client.xpending(CONTENT_REVISIONS, group),
        lambda: client.xread({CONTENT_REVISIONS: "0-0"}, count=1),
        lambda: client.xrange(CONTENT_BLOBS),
        lambda: client.xreadgroup("provisioner.blobs", "c", {CONTENT_BLOBS: ">"}),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_watcher_issues_content_process_and_consumes_content_derived(tracked_acl_broker) -> None:
    """Watcher's half of the pair on redis's own matcher
    (CannObserv/watcher#325): the command it issues, the cap it is refused, the
    fact stream it reads in a group and cannot publish to, and the queue it
    writes and empties."""
    client = tracked_acl_broker("watcher")
    assert client.xadd(CONTENT_PROCESS, {"k": "v"}), "watcher cannot issue a process command"
    with pytest.raises(redis_pkg.exceptions.NoPermissionError):
        client.xtrim(CONTENT_PROCESS, maxlen=0)

    group = group_name(CONTENT_DERIVED, "watcher")
    client.xgroup_create(CONTENT_DERIVED, group, id="$", mkstream=True)
    with _seeder(tracked_acl_broker) as seeder:
        fact = seeder.xadd(CONTENT_DERIVED, {"k": "v"})
    ((_stream, [(delivered, _fields)]),) = client.xreadgroup(
        group, "worker", {CONTENT_DERIVED: ">"}, count=1
    )
    assert delivered == fact
    assert client.xack(CONTENT_DERIVED, group, fact) == 1
    with pytest.raises(redis_pkg.exceptions.NoPermissionError):
        client.xadd(CONTENT_DERIVED, {"k": "forged"})

    queue = dlq_name(CONTENT_DERIVED)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xdel(queue, parked) == 1


def test_archiver_issues_content_persist_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """Archiver's persist grant on redis's own matcher (CannObserv/broker#64):
    it can issue a command, and cannot cap the stream, read it, or
    acknowledge a command in replicator's group."""
    client = tracked_acl_broker("archiver")
    assert client.xadd(CONTENT_PERSIST, {"k": "v"}), "archiver cannot issue a persist"
    group = group_name(CONTENT_PERSIST, "replicator")
    for refused in (
        lambda: client.xtrim(CONTENT_PERSIST, maxlen=0),
        lambda: client.xrange(CONTENT_PERSIST),
        lambda: client.xreadgroup(group, "worker", {CONTENT_PERSIST: ">"}),
        lambda: client.xack(CONTENT_PERSIST, group, "0-1"),
        lambda: client.xadd(dlq_name(CONTENT_PERSIST), {"k": "v"}),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_replicator_drains_content_persist_dlq_without_trimming_it(tracked_acl_broker) -> None:
    """The queue written and emptied per entry, never capped; the command
    stream neither forged nor capped. The group read, the ceiling's XPENDING and
    the dedupe keys are exercised by the parametrised tests above."""
    client = tracked_acl_broker("replicator")
    queue = dlq_name(CONTENT_PERSIST)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xrange(queue, min=parked, max=parked)
    assert client.xdel(queue, parked) == 1, "replicator can fill its queue and not empty it"
    for refused in (
        lambda: client.xtrim(queue, maxlen=0),
        lambda: client.xadd(CONTENT_PERSIST, {"k": "forged"}),
        lambda: client.xtrim(CONTENT_PERSIST, maxlen=0),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_archiver_issues_content_capture_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """Archiver's capture grant on redis's own matcher (CannObserv/broker#114):
    it can issue a capture, and cannot cap the stream, read it, acknowledge a
    command in replicator's group, or write replicator's queue."""
    client = tracked_acl_broker("archiver")
    assert client.xadd(CONTENT_CAPTURE, {"k": "v"}), "archiver cannot issue a capture"
    group = group_name(CONTENT_CAPTURE, "replicator")
    for refused in (
        lambda: client.xtrim(CONTENT_CAPTURE, maxlen=0),
        lambda: client.xrange(CONTENT_CAPTURE),
        lambda: client.xreadgroup(group, "worker", {CONTENT_CAPTURE: ">"}),
        lambda: client.xack(CONTENT_CAPTURE, group, "0-1"),
        lambda: client.xadd(dlq_name(CONTENT_CAPTURE), {"k": "v"}),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_replicator_drains_content_capture_dlq_without_trimming_it(tracked_acl_broker) -> None:
    """The queue written, audited and emptied per entry, never capped; the
    command stream neither forged nor capped."""
    client = tracked_acl_broker("replicator")
    queue = dlq_name(CONTENT_CAPTURE)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xlen(queue) >= 1
    assert client.xrange(queue, min=parked, max=parked)
    assert client.xdel(queue, parked) == 1, "replicator can fill its queue and not empty it"
    for refused in (
        lambda: client.xtrim(queue, maxlen=0),
        lambda: client.xadd(CONTENT_CAPTURE, {"k": "forged"}),
        lambda: client.xtrim(CONTENT_CAPTURE, maxlen=0),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_archiver_issues_content_media_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """Archiver's media grant on redis's own matcher (CannObserv/broker#185):
    it can issue a media command, and cannot cap the stream, read it,
    acknowledge a command in replicator's group, or write replicator's queue."""
    client = tracked_acl_broker("archiver")
    assert client.xadd(CONTENT_MEDIA, {"k": "v"}), "archiver cannot issue a media command"
    group = group_name(CONTENT_MEDIA, "replicator")
    for refused in (
        lambda: client.xtrim(CONTENT_MEDIA, maxlen=0),
        lambda: client.xrange(CONTENT_MEDIA),
        lambda: client.xreadgroup(group, "worker", {CONTENT_MEDIA: ">"}),
        lambda: client.xack(CONTENT_MEDIA, group, "0-1"),
        lambda: client.xadd(dlq_name(CONTENT_MEDIA), {"k": "v"}),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_archiver_issues_content_process_and_reads_content_derived(tracked_acl_broker) -> None:
    """Slice C on redis's own matcher (CannObserv/broker#185 PR B): archiver
    issues a processing command and reads its facts in `archiver.derived`,
    and cannot cap either stream, read Processor's commands, publish a fact,
    or write either queue."""
    client = tracked_acl_broker("archiver")
    assert client.xadd(CONTENT_PROCESS, {"k": "v"}), "archiver cannot issue a processing command"
    group = group_name(CONTENT_DERIVED, "archiver")
    client.xgroup_create(CONTENT_DERIVED, group, id="$", mkstream=True)
    for refused in (
        lambda: client.xtrim(CONTENT_PROCESS, maxlen=0),
        lambda: client.xrange(CONTENT_PROCESS),
        lambda: client.xreadgroup(
            group_name(CONTENT_PROCESS, "processor"), "worker", {CONTENT_PROCESS: ">"}
        ),
        lambda: client.xadd(dlq_name(CONTENT_PROCESS), {"k": "v"}),
        lambda: client.xadd(CONTENT_DERIVED, {"k": "forged"}),
        lambda: client.xtrim(CONTENT_DERIVED, maxlen=0),
        lambda: client.xadd(dlq_name(CONTENT_DERIVED), {"k": "v"}),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()
    assert client.xreadgroup(group, "archiver-1", {CONTENT_DERIVED: ">"}) == []
    assert client.xack(CONTENT_DERIVED, group, "0-1") == 0
    assert client.xpending(CONTENT_DERIVED, group)["pending"] == 0


def test_replicator_drains_content_media_dlq_without_trimming_it(tracked_acl_broker) -> None:
    """The queue written, audited and emptied per entry, never capped; the
    command stream neither forged nor capped."""
    client = tracked_acl_broker("replicator")
    queue = dlq_name(CONTENT_MEDIA)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xlen(queue) >= 1
    assert client.xrange(queue, min=parked, max=parked)
    assert client.xdel(queue, parked) == 1, "replicator can fill its queue and not empty it"
    for refused in (
        lambda: client.xtrim(queue, maxlen=0),
        lambda: client.xadd(CONTENT_MEDIA, {"k": "forged"}),
        lambda: client.xtrim(CONTENT_MEDIA, maxlen=0),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_watcher_publishes_info_watch_events_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """Watcher's half of the pair on redis's own matcher (CannObserv/broker#93):
    it publishes the facts, cannot cap them, cannot write archiver's queue, and
    drains its own command queue per entry, never by trim."""
    client = tracked_acl_broker("watcher")
    assert client.xadd(INFO_WATCH_EVENTS, {"k": "v"}), "watcher cannot publish a watch fact"
    queue = dlq_name(INFO_WATCH_CHECK)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xrange(queue, min=parked, max=parked)
    assert client.xdel(queue, parked) == 1, "watcher can fill its queue and not empty it"
    for refused in (
        lambda: client.xtrim(INFO_WATCH_EVENTS, maxlen=0),
        lambda: client.xadd(dlq_name(INFO_WATCH_EVENTS), {"k": "v"}),
        lambda: client.xadd(INFO_WATCH_CHECK, {"k": "forged"}),
        lambda: client.xtrim(INFO_WATCH_CHECK, maxlen=0),
        lambda: client.xtrim(queue, maxlen=0),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_archiver_issues_info_watch_check_and_is_refused_the_rest(tracked_acl_broker) -> None:
    """Archiver's half: it issues a check and publishes the LWW policy, cannot
    cap, read or acknowledge the command stream, and drains its own fact queue
    per entry, never by trim."""
    client = tracked_acl_broker("archiver")
    assert client.xadd(INFO_WATCH_CHECK, {"k": "v"}), "archiver cannot issue a check"
    assert client.xadd(CONTENT_FETCH_POLICY, {"k": "v"}), "archiver cannot publish fetch policy"
    queue = dlq_name(INFO_WATCH_EVENTS)
    parked = client.xadd(queue, {"k": "poison"})
    assert client.xrange(queue, min=parked, max=parked)
    assert client.xdel(queue, parked) == 1, "archiver can fill its queue and not empty it"
    group = group_name(INFO_WATCH_CHECK, "watcher")
    for refused in (
        lambda: client.xtrim(INFO_WATCH_CHECK, maxlen=0),
        lambda: client.xrange(INFO_WATCH_CHECK),
        lambda: client.xreadgroup(group, "worker", {INFO_WATCH_CHECK: ">"}),
        lambda: client.xack(INFO_WATCH_CHECK, group, "0-1"),
        lambda: client.xadd(dlq_name(INFO_WATCH_CHECK), {"k": "v"}),
        lambda: client.xadd(INFO_WATCH_EVENTS, {"k": "forged"}),
        lambda: client.xtrim(INFO_WATCH_EVENTS, maxlen=0),
        lambda: client.xtrim(CONTENT_FETCH_POLICY, maxlen=0),
        lambda: client.xtrim(queue, maxlen=0),
    ):
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            refused()


def test_archiver_reads_its_watch_events_lag(fresh_acl_broker) -> None:
    """The dashboard's lag read on its third group is served: the `XPENDING`
    refused at 2026-11-03T14:27:34Z, on archiver's own group
    (CannObserv/broker#136, CannObserv/archiver#459)."""
    client = fresh_acl_broker("archiver")
    group = group_name(INFO_WATCH_EVENTS, "archiver")
    client.xgroup_create(INFO_WATCH_EVENTS, group, id="0", mkstream=True)
    assert client.xpending(INFO_WATCH_EVENTS, group)["pending"] == 0


@pytest.mark.parametrize(
    ("topic", "consumer"),
    sorted((t, c) for t, cs in documented_group_consumers().items() for c in cs),
)
def test_only_the_consumer_can_create_and_take_delivery_in_its_group(
    fresh_acl_broker, topic, consumer
) -> None:
    """The swallow broker#43 measured, refused by redis; the consumer served.

    On a server of its own, so the stream does not exist when the consumer
    creates its group: `XGROUP CREATE ... MKSTREAM` is how each driver meets
    its stream on first boot, and a key pattern admits a key that is not
    there yet. Each producer - the identity the old root let in - is
    refused first the early `XGROUP CREATE` at `$` under the consumer's own
    name, which would have skipped the backlog the consumer boots to, and then
    every group command on the live group; the consumer is delivered the entry
    the intruder could not take. Once per consuming service, so each of
    `content.revisions`' two groups is asked (CannObserv/broker#78).
    """
    # Every producer is an intruder: `content.process` has two since
    # CannObserv/broker#185 PR B, Watcher and Archiver, and each is refused.
    group = group_name(topic, consumer)
    admin = fresh_acl_broker("acladmin")
    intruders = [fresh_acl_broker(p) for p in sorted(documented_producers()[topic])]
    assert not admin.exists(topic)
    # The early create, under the consumer's own name, before its first boot.
    for intruder in intruders:
        with pytest.raises(redis_pkg.exceptions.NoPermissionError):
            intruder.xgroup_create(topic, group, id="$", mkstream=True)
    assert not admin.exists(topic), "a refused MKSTREAM still made the stream"

    owner = fresh_acl_broker(consumer)
    assert owner.xgroup_create(topic, group, id="$", mkstream=True)
    with _seeder(fresh_acl_broker) as seeder:
        entry = seeder.xadd(topic, {"k": "v"})

    for intruder in intruders:
        for refused in (
            lambda i=intruder: i.xreadgroup(group, "intruder", {topic: ">"}, count=1),
            lambda i=intruder: i.xack(topic, group, entry),
            lambda i=intruder: i.xautoclaim(topic, group, "intruder", min_idle_time=0),
        ):
            with pytest.raises(redis_pkg.exceptions.NoPermissionError):
                refused()

    ((_stream, [(delivered, _fields)]),) = owner.xreadgroup(group, "worker", {topic: ">"}, count=1)
    assert delivered == entry, f"{group} was delivered {delivered}, not the entry seeded here"
    assert owner.xack(topic, group, entry) == 1


#: The three groupless tails, each the stream's only reader on its service and
#: each one a selector built from group names would have missed
#: (CannObserv/archiver#321, CannObserv/watcher#344, CannObserv/replicator#129).
GROUPLESS_READERS = {
    INFO_WATCH_STATUS: "archiver",
    INFO_REGISTRY: "watcher",
    CONTENT_FETCH_POLICY: "replicator",
}


@pytest.mark.parametrize("topic", sorted(GROUPLESS_READERS))
def test_a_groupless_reader_replays_its_stream_from_the_start(fresh_acl_broker, topic) -> None:
    """`XREAD` from `0-0`, as replicator replays content.fetch-policy at every
    boot and watcher the registry; archiver resumes from its own cursor, which
    is the same read from a later id."""
    reader = fresh_acl_broker(GROUPLESS_READERS[topic])
    with _seeder(fresh_acl_broker) as seeder:
        entry = seeder.xadd(topic, {"k": "v"})
    ((_stream, [(read, _fields)]),) = reader.xread({topic: "0-0"}, count=1)
    assert read == entry


def _served(client, argv: tuple[str, ...]) -> bool:
    """Whether redis ran ``argv`` for ``client``: anything but a NOPERM."""
    try:
        client.execute_command(*argv)
    except redis_pkg.exceptions.NoPermissionError:
        return False
    except redis_pkg.exceptions.ResponseError:
        return True
    return True


@pytest.mark.parametrize("user", sorted(ANSWERED_READS))
def test_redis_serves_exactly_the_answered_reads(tracked_acl_broker, user) -> None:
    """`test_a_service_reads_exactly_what_its_owner_answered` on redis's own
    matcher, over every stream and queue: each answered read served, every
    other one refused."""
    client = tracked_acl_broker(user)
    for command, argv in READ_PROBES.items():
        expected = ANSWERED_READS[user].get(command, frozenset())
        wrong = sorted(
            key for key in STREAMS_AND_QUEUES if _served(client, argv(key)) != (key in expected)
        )
        assert not wrong, f"{user}'s {command} is served or refused wrongly on {wrong}"


def test_the_tracked_acl_declares_no_ci_identity(users) -> None:
    """R4 on the topic-name axis, closed by absence (CannObserv/broker#53).

    `citest` (#2) was a credential that could not NAME a production topic, for a
    suite repointed here. Nothing ever authenticated as it, and it bounded the
    keys a test could name, not the memory under `noeviction`, the event loop or
    the `ACL LOG` it shared with production. So no test credential exists here:
    every user is a participant (`SERVICE_USERS`, each with a row in
    docs/NETWORK-PATHS.md) or one a node rebuild mints. Tests run against a throwaway
    `redis-server` of their own - `tests/deploy/` here, each sibling's suite
    there. The database-index axis is `databases 1`
    (`test_tracked_config_closes_the_database_index_axis`)."""
    assert set(users) == {*SERVICE_USERS, *backup.NODE_USERS}


#: The users whose client sends ``CLIENT SETINFO`` on connect - redis-py's
#: default ``driver_info`` - by their owners' answers to #85's pre-window ask
#: (archiver#462, watcher#418, replicator#178, processor's 2026-10-16 answer),
#: plus ``acladmin``, whose client is the deploy tests' redis-py.
SETINFO_SENDERS = ("acladmin", "archiver", "processor", "replicator", "watcher")
#: Built with ``driver_info=None``: ``probe_client`` (#102) and provisioner's
#: client, read off its source. A grant either would never use.
#: ``patching``'s is ``valkey-cli`` alone, which sends none.
SETINFO_SILENT = ("brokeradmin", "patching", "provisioner")


def test_every_client_that_sends_client_setinfo_is_granted_it(users) -> None:
    """Valkey 7.2 checks ``CLIENT SETINFO`` against the ACL; 7.0 rejected the
    subcommand before the ACL saw it, and refused this grant outright, so it
    could only arrive with the engine (CannObserv/broker#85). Missing, redis-py
    swallows the error and each connect logs two denials; ``replicator`` is
    denied ``CLIENT LIST`` and reads its own ``lib-name`` nowhere else."""
    node_users = {user for user in backup.NODE_USERS if user != "default"}
    assert set(SETINFO_SENDERS) | set(SETINFO_SILENT) == {*SERVICE_USERS, *node_users}
    for user in SETINFO_SENDERS:
        root, _ = split_rules(users[user])
        assert "+client|setinfo" in root, f"{user} sends CLIENT SETINFO and is not granted it"
    for user in SETINFO_SILENT:
        assert not holds(granted_commands(users[user]), "client|setinfo"), (
            f"{user} sends no CLIENT SETINFO: the grant is unused"
        )


def test_a_setinfo_senders_connection_is_denied_nothing(fresh_acl_broker) -> None:
    """On the wire, with redis-py's defaults: each sender's connect leaves no
    ``ACL LOG`` entry, and registers its library. A 7.0 server never gets this
    far - it refuses the whole file over the grant (``test_redis_loads_the_file``)."""
    clients = [fresh_acl_broker(user) for user in SETINFO_SENDERS]
    try:
        for client in clients:
            assert client.info("server")
        admin = fresh_acl_broker("acladmin")
        denied = [(e["username"], e["object"]) for e in admin.acl_log()]
        assert not denied, f"denied on connect: {denied}"
        libs = {c.get("user"): c.get("lib-name") for c in admin.client_list()}
        assert all(libs.get(user) == "redis-py" for user in SETINFO_SENDERS), libs
    finally:
        for client in clients:
            client.close()
