"""The *running* broker must match the tracked config, not just the files.

The gap this closes was named as unfixable in the test it sits beside: file
parity cannot see a broker whose running config was changed by ``CONFIG SET``,
which is precisely how the cap is meant to be applied without a restart
(``docs/MEMORY-PROTECTION.md``, "Changing the cap"). ``CONFIG SET`` is not
persisted, so it can drift the running broker from the tracked file in either
direction and no comparison of files can tell.

Reading the values back through ``CONFIG GET`` catches both directions at once.
It runs as ``acladmin``, the one user holding ``+config|get`` since
CannObserv/broker#52 - the probe held it for this test until then, and with it
``CONFIG GET requirepass`` (broker#50).

One assertion here is about the live *keyspace* rather than the live config
(``test_the_dedupe_keys_are_the_only_volatile_keys_on_the_instance``): it sits
in this module because it needs the same credential and the same "the files
cannot see this" argument, and because what it pins is the premise of
``maxmemory-policy`` being worth pinning at all - see
``docs/MEMORY-PROTECTION.md``, "``noeviction`` is load-bearing beyond refusing
writes".

Skips off the node - without ``BROKER_REDIS_URL``, passwordless sudo, or the
operator's credential - so CI and dev clones pass. On the broker node, source
the env first - and as ``set -a; . /etc/broker/.env; set +a``, never
``export $(cat ... | xargs)``, which silently corrupts values.
"""

import re
import time
from pathlib import Path

import pytest

from tests.deploy.conftest import SERVICE_USERS
from tests.deploy.test_installed_redis_config_matches_repo import (
    REPO_REDIS_CONF,
    REQUIREPASS_PLACEHOLDER,
    parse_directives,
    parse_size,
)

# Compared as bytes rather than as spelling: redis reports `512mb` as
# 536870912, and a test that demanded the literal would fail on a config that is
# correct.
SIZE_VALUED = {"maxmemory"}

# The value, which the tracked copy templates on purpose. Asserting the live
# broker HAS one is worth doing; asserting WHICH one belongs nowhere a test
# failure could print it. Since CannObserv/broker#52 it is nobody's password -
# ``test_requirepass_is_nobodys_password`` in
# ``test_live_acl_matches_tracked_acl.py`` holds it to that, by digest.
NOT_COMPARED = {"requirepass"}


@pytest.fixture(scope="module")
def live_config(live_client) -> dict[str, str]:
    return live_client.config_get("*")


def test_every_tracked_directive_is_in_force(live_config) -> None:
    """One assertion per directive would hide the rest behind the first
    failure; drift usually arrives as a set."""
    tracked = parse_directives(REPO_REDIS_CONF.read_text())
    mismatches = []
    for name, declared in tracked.items():
        if name in NOT_COMPARED:
            continue
        live = live_config.get(name)
        if name in SIZE_VALUED:
            if live is None or parse_size(live) != parse_size(declared):
                mismatches.append((name, declared, live))
        elif live != declared:
            mismatches.append((name, declared, live))
    assert not mismatches, f"running broker differs from {REPO_REDIS_CONF.name}: {mismatches}"


def test_the_live_broker_requires_a_password(live_config) -> None:
    """D3's floor, asserted without naming the value. An empty ``requirepass``
    on a tailnet-bound broker is R2: reachable by every node the ACL admits,
    including user-owned ones.

    **This directive is not what authenticates today, and the guarantee is
    narrower than it reads** (CannObserv/broker#46). Once an aclfile declares
    ``default``, that line wins: verified on a scratch 7.0.15, a server started
    with ``requirepass fromredisconf`` and an aclfile saying
    ``user default on >fromaclfile`` answers ``PONG`` to the aclfile's value and
    ``WRONGPASS`` to the config file's - while ``CONFIG GET requirepass`` still
    reports ``fromredisconf``. It reports a value that does not authenticate,
    and since CannObserv/broker#52 a value that is nobody's password at all.
    After the value in redis.conf changes it reports the old one until the next
    restart, because that change writes the file and never ``CONFIG SET``
    (which replaces ``default``'s password instead of the directive).

    So what this pins is the **last-resort recovery path** - restart with the
    ``aclfile`` line commented out, where ``requirepass`` does govern - and
    there an empty value is ``nopass`` by another door. That is worth pinning
    and is all this pins; it says nothing about who can authenticate now.
    ``docs/ACL-CUTOVER.md``, *What ``CONFIG GET requirepass`` does not tell you*.
    """
    assert live_config.get("requirepass", "") not in ("", REQUIREPASS_PLACEHOLDER)


def test_the_cap_is_live_and_nonzero(live_config) -> None:
    """The one that would matter on its own. ``noeviction`` with ``maxmemory 0``
    is inert, and the way it gets there is a ``CONFIG SET maxmemory 0`` that no
    file records."""
    assert live_config["maxmemory-policy"] == "noeviction"
    assert parse_size(live_config["maxmemory"]) > 0


def _volatile_versus_dedupe(client) -> tuple[int, int] | None:
    """``(volatile keys, distinct dedupe keys)`` on the connection's own database,
    or ``None`` when that database is empty.

    The database index is read off the connection rather than spelled ``db0``:
    ``INFO keyspace`` reports every database and ``SCAN`` only reaches the one
    ``BROKER_REDIS_URL`` selected, so a hard-coded name would silently compare
    two different keyspaces if that URL ever carried another suffix.

    Distinct, because ``SCAN`` guarantees at-least-once and may return the same
    key twice when the hash table rehashes mid-iteration - which would overcount
    the dedupe side and fail the equality below for no reason.
    """
    db = client.get_connection_kwargs().get("db", 0)
    keyspace = client.info("keyspace").get(f"db{db}")
    if not keyspace:
        return None
    return keyspace["expires"], len(set(client.scan_iter(match="replicator:cmd:*", count=1000)))


def test_the_dedupe_keys_are_the_only_volatile_keys_on_the_instance(live_client) -> None:
    """The claim that makes ``noeviction`` load-bearing, asserted rather than
    assumed (CannObserv/broker#9).

    A ``volatile-*`` policy is only catastrophic here *because* the eviction
    candidate set is exactly one tenant's namespace. That is a property of the
    live keyspace, not of any file, and it stops being true the moment another
    service writes a key with a TTL - at which point the hazard changes shape
    and the sentence in ``docs/MEMORY-PROTECTION.md`` becomes false. This is what
    goes red.

    Counted rather than checked per key, because no operator-side user holds
    ``+ttl`` or ``+type`` and none should: ``INFO keyspace``'s ``expires`` is
    the number of volatile keys, and ``SCAN MATCH`` gives the number of dedupe
    keys, both from what ``acladmin`` - this suite's credential since
    CannObserv/broker#52 - already grants. The
    equality can in principle be reached by two offsetting changes; a second
    tenant's volatile key arriving on its own is the case worth catching, and
    it fails this.

    **Read twice, because the two sources disagree transiently.** ``expires``
    still counts a key whose TTL has passed until the expire cycle reclaims it,
    where ``SCAN`` already filters that key out - so a dedupe key expiring
    between the two reads presents as a non-dedupe volatile key that does not
    exist, with a failure message naming the wrong cause. The condition this
    guards is persistent, so it has to survive a second reading.

    An empty dedupe namespace is legitimate - the TTL is 24h and a quiet day
    expires them all - so zero on both sides passes.
    """
    reading = _volatile_versus_dedupe(live_client)
    if reading is None:
        pytest.skip("the database is empty - nothing to say about which keys are volatile")
    if reading[0] != reading[1]:
        # The two sources skew transiently and always in the same direction:
        # INFO's ``expires`` still counts a key whose TTL has passed until the
        # expire cycle reclaims it, while SCAN already filters that key out.
        # Measured at 2000 vs 0 inside the ~100ms reclaim window. The condition
        # worth catching is persistent, so insist on it twice rather than ship a
        # red build that names the wrong cause.
        time.sleep(0.5)
        reading = _volatile_versus_dedupe(live_client) or reading

    expires, dedupe = reading
    assert expires == dedupe, (
        f"{expires} volatile keys but {dedupe} dedupe keys - "
        "another tenant now writes a key with a TTL, so replicator's namespace "
        "is no longer the whole eviction candidate set; see docs/NON-STREAM-KEYS.md"
    )


# --- where the participants are --------------------------------------------

PARTICIPANTS_MD = Path(__file__).resolve().parents[2] / "docs" / "NETWORK-PATHS.md"
PARTICIPANTS_HEADING = "## Participants, hosts and paths"
_TAILNET_ADDR = re.compile(r"`(100\.\d{1,3}\.\d{1,3}\.\d{1,3})`")


def documented_addresses() -> dict[str, str]:
    """``service -> tailnet address``, read off the participants table.

    One row per service, its first cell the backticked service name and exactly
    one ``100.x.y.z`` address in backticks somewhere in the row. Parsed rather
    than mirrored in a constant, because the table is what an operator reads
    and a constant beside it would be a second copy to go stale.
    """
    text = PARTICIPANTS_MD.read_text()
    assert PARTICIPANTS_HEADING in text, f"{PARTICIPANTS_MD.name} has no {PARTICIPANTS_HEADING!r}"
    section = text.split(PARTICIPANTS_HEADING, 1)[1].split("\n## ", 1)[0]
    found: dict[str, str] = {}
    for line in section.splitlines():
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        name = cells[0].strip("`") if cells else ""
        if name in SERVICE_USERS and name not in found:
            addresses = _TAILNET_ADDR.findall(line)
            assert len(addresses) == 1, f"{name}'s row needs exactly one tailnet address: {line}"
            found[name] = addresses[0]
    return found


def test_the_participant_table_places_every_service() -> None:
    """Static, so a malformed table fails CI rather than only the node."""
    assert set(documented_addresses()) == set(SERVICE_USERS)


def test_every_connected_participant_is_where_the_docs_say(live_client) -> None:
    """The topology table must describe the cluster that is actually connected.

    A host table in this repo has gone stale silently before, and in the doc
    whose job is to be repeated: ``docs/ACL-CUTOVER.md`` still placed watcher in
    ``lax`` and replicator on watcher's VM days after both had moved to their
    own ``pdx`` VMs (CannObserv/broker#8). Nothing noticed, because nothing
    compared it with anything.

    ``CLIENT LIST`` reports each connection's peer address and ``user=``, and
    ``acladmin`` holds ``+client|list`` (``brokeradmin`` did until
    CannObserv/broker#52). So a participant that moves
    reconnects from a new address and this goes red until the table follows.
    It asserts only on participants that ARE connected: a service restarting
    during a run is not a topology fact.
    """
    documented = documented_addresses()
    wrong = set()
    for client in live_client.client_list():
        user = client.get("user")
        if user not in documented:
            continue
        peer = client.get("addr", "").rsplit(":", 1)[0]
        if peer != documented[user]:
            wrong.add(f"{user} connects from {peer}, documented at {documented[user]}")
    assert not wrong, (
        f"{PARTICIPANTS_MD.name}, {PARTICIPANTS_HEADING[3:]!r}, no longer describes the cluster: "
        + "; ".join(sorted(wrong))
    )
