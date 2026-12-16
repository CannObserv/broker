"""The node's Redis configuration must be what this repo says it is.

Carried over from CannObserv/archiver (archiver#128) under archiver#193 D6 and
**reconciled with the node** by broker#1 Phase 5. The reconciliation is the
point: what arrived here was a drop-in overriding ``ExecStart``, because in
archiver a drop-in was the only mechanism tuning the broker. On this node it was
never the mechanism - Phase 2 appended the tuning to ``/etc/redis/redis.conf``
and gave the drop-in slot to tailnet ordering - so the repo tracked a file
nothing installed and this test pointed at a path nothing wrote. That is exactly
the drift a parity test exists to catch, and it was catching it about itself.

So the repo now tracks the three artifacts the node actually deploys:

===========================================  ===================================
``deploy/redis.conf.broker``                  appended to ``/etc/valkey/valkey.conf``
``deploy/valkey-server.service.d/broker.conf``  the drop-in of the same name
``deploy/wait-for-tailnet-addr.sh``          ``/usr/local/sbin/``
===========================================  ===================================

The drift being guarded is sharper than a stale flag. ``maxmemory-policy
noeviction`` without an explicit ``maxmemory`` is *inert*: with the default
``maxmemory 0`` there is no ceiling to refuse writes at, so the bounded "error
and let the producer retry" degradation the config documents never engages, and
an untrimmed stream grows until the kernel OOM-kills ``redis-server``. A config
that says ``noeviction`` while the broker runs uncapped reads as protection and
provides none.

Assertions, deliberately split by what they can run against:

- **Pure, always in CI** - the tracked config declares a non-zero cap, carries
  no secret, and agrees with the drop-in about this node's tailnet address, as
  does every doc and knob line that names it (#193).
- **Installed parity, skips off the node** - the two files under
  ``/etc/systemd/system`` and ``/usr/local/sbin`` match their tracked copies, so
  CI and dev clones pass and only a host actually running the broker is
  asserted on. "Off the node" is ``on_broker_node``, never the file's own
  absence: on the node a missing copy fails (CannObserv/broker#81).

**Scope limit, and where it is covered.** All of this compares *files*. It
cannot see a broker whose running config was changed by ``CONFIG SET``, which is
how the cap is applied without a restart.
``test_live_broker_matches_tracked_config.py`` closes that from the other side
by reading the live values back; each participant's ``check_redis_floor.sh``
reads ``maxmemory`` at its own service start, warn-only; and the bus-health
probe reports ``maxmemory 0`` as a finding every tick.

``/etc/redis/redis.conf`` itself is deliberately **not** compared here: it is
``0640 redis:redis`` and holds ``requirepass``, which the install mints and
which is nobody's password since CannObserv/broker#52 - but a value a test
reads is a value a failure can print. The live-config test asserts the same
content through ``CONFIG GET`` instead, which catches more.
"""

import re
import sys
from pathlib import Path

import pytest

from tests.deploy.conftest import DEPLOY, outcome_of, pretend_node, read_installed

REPO_REDIS_CONF = DEPLOY / "redis.conf.broker"
REPO_DROPIN = DEPLOY / "valkey-server.service.d" / "broker.conf"
REPO_WAIT_SCRIPT = DEPLOY / "wait-for-tailnet-addr.sh"

REPO_ROOT = DEPLOY.parent
KNOB = REPO_ROOT / ".skills" / "patching-hosts"
NETWORK_PATHS = REPO_ROOT / "docs" / "NETWORK-PATHS.md"
RESTART_WINDOW = REPO_ROOT / "docs" / "RESTART-WINDOW.md"
RECOVERY = REPO_ROOT / "docs" / "RECOVERY.md"
REBUILD_HEADING = "## The address on a rebuild"
_WAIT_ARG = re.compile(r"^ExecStartPre=\+\S*wait-for-tailnet-addr\.sh\s+(\S+)", re.MULTILINE)
# A tailnet address, plain or regex-escaped as the knob spells it.
_ANY_TAILNET = re.compile(r"100(?:\\?\.\d{1,3}){3}")

INSTALLED_DROPIN = Path("/etc/systemd/system/valkey-server.service.d/broker.conf")
INSTALLED_WAIT_SCRIPT = Path("/usr/local/sbin/wait-for-tailnet-addr.sh")

# The placeholder the install substitutes with a value minted on the spot and
# kept nowhere else (CannObserv/broker#52; deploy/README.md).
REQUIREPASS_PLACEHOLDER = "__REQUIREPASS__"

_SIZE_UNITS = {
    "k": 1000,
    "kb": 1024,
    "m": 1000**2,
    "mb": 1024**2,
    "g": 1000**3,
    "gb": 1024**3,
}


def parse_directives(text: str) -> dict[str, str]:
    """The redis.conf subset this repo writes: ``<name> <value>``, one per line,
    ``#`` comments and blanks ignored.

    Judges the *value*, never its spelling, which is why the cap assertion below
    cannot be satisfied by a config that merely contains the word ``maxmemory``.
    """
    directives: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, _, value = line.partition(" ")
        directives[name.strip()] = value.strip()
    return directives


def parse_size(value: str) -> int:
    """Redis's own memory-value grammar: ``1k`` is 1000 and ``1kb`` is 1024."""
    match = re.fullmatch(r"(\d+)\s*([a-zA-Z]*)", value.strip())
    assert match, f"not a redis size value: {value!r}"
    amount, unit = int(match.group(1)), match.group(2).lower()
    return amount * _SIZE_UNITS.get(unit, 1)


# --- pure: runs in CI and in a dev clone ---


def test_tracked_config_sets_an_explicit_nonzero_maxmemory() -> None:
    """noeviction WITHOUT a cap is inert (CannObserv/archiver#128). This is the
    invariant that survives any future decision about *where* the tuning lives.

    **And the policy is load-bearing beyond refusing writes** (broker#9).
    Replicator's ``replicator:cmd:*`` de-duplication keys are the only volatile
    keys on db0 - every other tenant writes streams, which never carry a TTL -
    so under any ``volatile-*`` policy that namespace is the *only* eviction
    candidate on the instance. Memory pressure would evict precisely it and
    nothing else, leaving every stream, group and PEL intact and every issuer
    none the wiser. The two failure modes are not comparable: evicting those
    keys is silent, and the first symptom is a window of duplicate fetches at
    live origins; refusing the write is loud, bounded, and every producer
    retries through it (broker#1 R5). So the change that looks safest under
    memory pressure - evict something rather than refuse writes - picks the
    silent failure, and picks the one namespace nobody would choose. The
    keyspace half of that claim is asserted live by
    ``test_live_broker_matches_tracked_config.py``.
    """
    directives = parse_directives(REPO_REDIS_CONF.read_text())
    assert directives.get("maxmemory-policy") == "noeviction"
    assert parse_size(directives["maxmemory"]) > 0


def test_tracked_config_closes_the_database_index_axis() -> None:
    """R4, the axis an ACL cannot reach: Redis ACLs do not partition by database
    index, so a test URL repointed at ``/15`` on this broker is refused here or
    nowhere (CannObserv/broker#5). The other axis is that no test credential
    exists on the instance (``test_the_tracked_acl_declares_no_ci_identity``,
    CannObserv/broker#53). Live, ``test_every_tracked_directive_is_in_force``
    reads the same value back; this is the half CI runs."""
    assert parse_directives(REPO_REDIS_CONF.read_text()).get("databases") == "1"


def test_tracked_config_loads_valkeys_own_aclfile() -> None:
    """Valkey's packaged unit writes only under ``/etc/valkey`` (its
    ``ReadWriteDirectories=``), so ``ACL SAVE`` has nowhere else to go, and the
    7.0 file under ``/etc/redis`` stays as a rollback left it: it must never
    carry ``+client|setinfo``, which 7.0 refuses whole (CannObserv/broker#85)."""
    assert parse_directives(REPO_REDIS_CONF.read_text()).get("aclfile") == "/etc/valkey/users.acl"


def test_tracked_config_carries_no_secret() -> None:
    """The tracked copy is templated; the value is minted at install time. It is
    nobody's password since CannObserv/broker#52, but it is still what governs
    the last-resort restart with ``aclfile`` commented out - so a value
    committed here would be that path's password for everyone with repo access,
    a strictly larger set than everyone with root on the broker."""
    assert parse_directives(REPO_REDIS_CONF.read_text())["requirepass"] == REQUIREPASS_PLACEHOLDER


def test_the_tailnet_address_agrees_across_the_two_tracked_files() -> None:
    """This node's tailnet address is stated twice - once in the ``bind`` list
    and once as the argument to the boot-race wait - and the two disagreeing is
    silent in the worst way. A ``bind`` naming an address the wait does not
    check re-opens observo#473 (redis races tailscaled and crash-loops); a wait
    checking an address redis does not bind blocks the boot for nothing.

    Non-ephemeral tags plus ``tailscaled.state`` keep the address on a running
    node, so this defends against a hand-edit of one file and not the other.
    A rebuild has no ``tailscaled.state``: NETWORK-PATHS.md, *The address on
    a rebuild* (#193).
    """
    bind = parse_directives(REPO_REDIS_CONF.read_text())["bind"].split()
    tailnet = [addr for addr in bind if addr != "127.0.0.1"]
    assert len(tailnet) == 1, f"expected exactly one non-loopback bind, got {tailnet}"

    exec_start_pre = _WAIT_ARG.search(REPO_DROPIN.read_text())
    assert exec_start_pre, "the drop-in must wait for the tailnet address before redis binds it"
    assert exec_start_pre.group(1) == tailnet[0]


def tailnet_address() -> str:
    """The address, read off the drop-in's wait: never spelled in a test."""
    match = _WAIT_ARG.search(REPO_DROPIN.read_text())
    assert match, "the drop-in must wait for the tailnet address before redis binds it"
    return match.group(1)


def _one_line(path: Path, marker: str) -> str:
    lines = [line for line in path.read_text().splitlines() if marker in line]
    assert len(lines) == 1, f"{path.name}: one line holding {marker!r}, got {len(lines)}"
    return lines[0]


@pytest.mark.parametrize(
    ("path", "marker"),
    [
        (KNOB, "health ss "),
        (NETWORK_PATHS, "| broker | `broker` |"),
        (RESTART_WINDOW, "# -> 127.0.0.1:6379 AND"),
    ],
    ids=["knob-health", "network-paths-row", "restart-window-output"],
)
def test_every_other_place_names_the_drop_ins_address(path: Path, marker: str) -> None:
    """Beyond the two configs above, the address is named three more times (#193):
    the knob's health line after every patching step, NETWORK-PATHS.md's broker
    row, and RESTART-WINDOW.md's expected ``ss`` output. Each is a check an
    operator or the skill compares against, so one left behind reads as a fault
    on a healthy node. The knob spells it as a regex, ``100\\.97\\...``."""
    found = [a.replace("\\", "") for a in _ANY_TAILNET.findall(_one_line(path, marker))]
    assert found == [tailnet_address()], f"{path.name}: {found}"


def _github_anchor(heading: str) -> str:
    text = heading.lstrip("#").strip().lower()
    return re.sub(r"[^a-z0-9 -]", "", text).replace(" ", "-")


def test_network_paths_says_how_a_rebuild_keeps_the_address() -> None:
    """A rebuilt node on a new address never starts ``valkey-server``: the wait
    exits 1 after 90 s (#193). The operator kept the address (2026-12-16), so
    the section says how, how to confirm it on the node before RECOVERY.md's
    step 3, and which three configs would otherwise have to follow."""
    text = NETWORK_PATHS.read_text()
    assert REBUILD_HEADING in text, f"{NETWORK_PATHS.name} has no {REBUILD_HEADING!r}"
    section = text.split(REBUILD_HEADING, 1)[1].split("\n## ", 1)[0]
    needles = (
        f"`{tailnet_address()}`",
        "deploy/valkey-server.service.d/broker.conf",
        "deploy/redis.conf.broker",
        ".skills/patching-hosts",
        "tailscale ip -4",
        "/proc/net/fib_trie",
        "https://tailscale.com/kb/1304/ip-pool",
    )
    missing = [n for n in needles if n not in section]
    assert not missing, f"{REBUILD_HEADING!r} does not name {missing}"
    assert set(_ANY_TAILNET.findall(section)) == {tailnet_address()}, "every command names it"


def test_recovery_step_0_points_at_it() -> None:
    """Step 0 is where the tailnet is prepared, before step 3's first start
    reaches the wait. A pointer, not the procedure: RECOVERY.md runs at its
    per-doc budget."""
    text = RECOVERY.read_text()
    step_0 = text[text.index("### 0. ") : text.index("### 1. ")]
    link = f"(NETWORK-PATHS.md#{_github_anchor(REBUILD_HEADING)})"
    assert link in step_0, f"{RECOVERY.name} step 0 does not link {link}"


def test_the_dropin_does_not_override_execstart() -> None:
    """The drop-in slot is for unit ordering only (Phase 5).

    An ``ExecStart=`` here would restate tuning that redis.conf already owns,
    giving the same setting two homes and no adjudication between them - and the
    cap in particular must stay in one place, since it is half of a decision
    made in two repositories (archiver#193 R5).
    """
    assert "ExecStart=/" not in REPO_DROPIN.read_text()


# --- installed parity: skips off the broker node, fails on it when absent ---


def _assert_installed_matches(installed: Path, repo_copy: Path) -> None:
    assert read_installed(installed) == repo_copy.read_text(), (
        f"{installed} has drifted from {repo_copy.name}"
    )


def test_installed_dropin_matches_repo() -> None:
    _assert_installed_matches(INSTALLED_DROPIN, REPO_DROPIN)


def test_installed_wait_script_matches_repo() -> None:
    """The wait script is R1's insurance and the least visible of the three: it
    lives outside both /etc and the repo's usual reach, and nothing else would
    notice it being edited in place."""
    _assert_installed_matches(INSTALLED_WAIT_SCRIPT, REPO_WAIT_SCRIPT)


def test_installed_wait_script_is_executable() -> None:
    """A non-executable ExecStartPre fails 203/EXEC, which is the same symptom
    Ubuntu's NoExecPaths=/ sandbox produces and would send the next person
    reading this down the wrong path (broker#1 Phase 2 F3)."""
    read_installed(INSTALLED_WAIT_SCRIPT)
    assert INSTALLED_WAIT_SCRIPT.stat().st_mode & 0o111


# --- the node signal the installed checks above skip on (broker#81) ---


@pytest.mark.parametrize("present", [True, False], ids=["on-node", "off-node"])
@pytest.mark.parametrize(
    ("constant", "test"),
    [
        ("INSTALLED_DROPIN", test_installed_dropin_matches_repo),
        ("INSTALLED_WAIT_SCRIPT", test_installed_wait_script_matches_repo),
        ("INSTALLED_WAIT_SCRIPT", test_installed_wait_script_is_executable),
    ],
    ids=["dropin", "wait-script", "wait-script-executable"],
)
def test_an_absent_file_fails_on_the_node_and_skips_off_it(
    monkeypatch, tmp_path, constant: str, test, present: bool
) -> None:
    """The drop-in is itself one of ``NODE_MARKERS``, so its absence alone does
    not make a host "not the node": another marker keeps the check running."""
    monkeypatch.setattr(sys.modules[__name__], constant, tmp_path / "absent")
    pretend_node(monkeypatch, tmp_path, present=present)
    expected = pytest.fail.Exception if present else pytest.skip.Exception
    assert isinstance(outcome_of(test), expected)
