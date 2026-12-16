"""A rebuild reinstalls the host check-ins its deploy does not (#189).

``docs/RECOVERY.md``'s step 6 deploy brings back the probe and the drift check.
The disk GC with its headroom sensor (#127) and the patch-due check (#187) come
from the vendored skills, by hand, and their monitors read *missing* until
they are back. So:

- **The rebuild names both, after the deploy, by pointer.** ``HOST-DISK.md``
  for the GC; for patch-due, ``install-due.sh`` with the host and the knob from
  ``~/broker``'s top directory (``ExecStart=`` names the caller's checkout, so
  never a worktree, #187), then ``patch-due.sh --print``, then the timer. Both
  scripts are in the submodule, so ``doctor.sh`` comes first.
- **``disk-gc.conf`` can be rewritten from tracked text.** No script writes it,
  and its ``monitor_id`` was in no tracked file. ``HOST-DISK.md`` carries its
  non-secret lines, which parse as the GC's two sections and hold no key.
- **On the node, those lines are the installed file's.** A conf edit is a host
  change; this makes it a doc change too. Absent, it skips: step 6's test run
  comes before step 7 writes it.
"""

from __future__ import annotations

import configparser
import re
from pathlib import Path

import pytest

from tests.deploy.conftest import on_broker_node

REPO_ROOT = Path(__file__).resolve().parents[2]
RECOVERY = REPO_ROOT / "docs" / "RECOVERY.md"
HOST_DISK = REPO_ROOT / "docs" / "HOST-DISK.md"
LIVE_CONF = Path("/etc/cannobserv/disk-gc/disk-gc.conf")
ULID = re.compile(r"[0-7][0-9A-HJKMNP-TV-Z]{25}")

STEP_6_DEPLOY = "readlink /srv/broker/live || ~/broker/scripts/deploy.sh"
INSTALL_DUE = "install-due.sh --host co-broker --config /home/exedev/broker/.skills/patching-hosts"
FIRST_READING = "patch-due.sh --host co-broker --print"
DUE_TIMER = "patching-hosts-due.timer"


def _rebuild() -> str:
    text = RECOVERY.read_text()
    start = text.index("## Rebuilding the node")
    return text[start : text.index("\n## ", start + 1)]


def _sections(parser: configparser.ConfigParser) -> dict[str, dict[str, str]]:
    return {name: dict(parser[name]) for name in parser.sections()}


def _recorded() -> dict[str, dict[str, str]]:
    found = re.findall(r"```ini\n(.*?)```", HOST_DISK.read_text(), re.S)
    blocks = [b for b in found if "[gc]" in b]
    assert len(blocks) == 1, f"{HOST_DISK.name}: one ```ini block holding [gc], got {len(blocks)}"
    parser = configparser.ConfigParser(interpolation=None)
    parser.read_string(blocks[0])
    return _sections(parser)


def test_the_rebuild_reinstalls_both_after_the_deploy() -> None:
    rebuild = _rebuild()
    deploy = rebuild.index(STEP_6_DEPLOY)
    after = rebuild[deploy:]
    for name in ("HOST-DISK.md", ".skills/doctor.sh", INSTALL_DUE, FIRST_READING, DUE_TIMER):
        assert name in after, f"{RECOVERY.name}: {name!r} after step 6's deploy"
    order = [after.index(n) for n in (".skills/doctor.sh", INSTALL_DUE, FIRST_READING)]
    order.append(after.index(DUE_TIMER, order[-1]))
    assert order == sorted(order), "doctor.sh, install-due.sh, --print, then the timer"


def test_host_disk_records_the_conf() -> None:
    recorded = _recorded()
    assert list(recorded) == ["gc", "sensor"]
    assert recorded["gc"]["homes"] == "/home/exedev"
    assert ULID.fullmatch(recorded["sensor"]["monitor_id"]), recorded["sensor"]
    keys = {k for section in recorded.values() for k in section}
    assert not {k for k in keys if "key" in k}, "the key is checkin.key, never the conf"


def test_the_recorded_conf_is_the_nodes() -> None:
    if not on_broker_node():
        pytest.skip("not the broker node - no installed disk-gc.conf to compare")
    if not LIVE_CONF.exists():
        pytest.skip(f"no {LIVE_CONF} yet: RECOVERY.md step 7 writes it")
    live = configparser.ConfigParser(interpolation=None)
    live.read_string(LIVE_CONF.read_text())
    assert _sections(live) == _recorded()
