"""The patching-hosts knob reads clean, and keeps the decisions it records (#67).

``.skills/patching-hosts`` is what the vendored ``patching-hosts`` skill reads to
learn what only this repo's owner knows: the window, the backup that stands in
for a dump, who is told before a restart. **A malformed line makes the host
report-only** until it is fixed, which reads as "nothing to do" at the next
weekly run rather than as an error, so the skill's own reader is run here.

The reader ships in the submodule, which CI's checkout does not initialise: off
the node that is a skip, on it a failure (``require_broker_node``).

The rest are pure parses of the file, run everywhere:

- **No knob command escalates.** ``health`` and ``inflight`` run as the invoking
  user by design; a ``sudo`` in one would hand root to whoever commits the knob.
  Pending counts and ``ACL LOG`` need ``acladmin``, i.e. root, so they stay out.
- **The cadence is stated weekly** (#128, #133). Absent reads as ``weekly`` too,
  so the reader's ``line`` is what tells a stated cadence from a default
  (gregoryfoster/skills#529).
- **The bulk's budget is stated, 3 times its dry run** (#246). Absent reads as 3
  too, but then the bulk's size can raise it (gregoryfoster/skills#906), and the
  whole run has 3,180 s an hour between quiet ranges. The ``line`` tells them
  apart.
- **The backup covers the data store**, so the recovery point is the hourly
  snapshot already off the node rather than a second copy of ``dump.rdb``.
  The run saves first, as ``patching``, and names the object the backup says
  it uploaded (#220): the pattern is held to the line the job really logs.
- **Records go to this repo** (#220), which is public.
- **The probe's health line is fresh and clear, a resting dead letter apart**
  (#220): the queue waits on its consumer's triage whatever a patch run does,
  and it held the strict line red through a whole window on 2026-12-21.
- **The backup's minutes are one quiet line**, ``*:00-*:07``: the same 24
  ranges the 24 ``HH:00-HH:07`` lines recorded (gregoryfoster/skills#384).
- **Redis depends on tailscaled** for the tailnet address it binds. ``depends``
  stops and holds nothing, so the ``tailscale`` hold stays beside it (#91).
- **One health line resolves the public names this node needs** (#159): GCS
  and its token exchange for the backup, GitHub for drift and deploys, and the
  co-pypi index, read from where each is configured. Every other health line
  goes over loopback or the tailnet, so a tailscaled start that keeps no
  upstream leaves them green (CannObserv/provisioner#250).
- **The callers are the public participants.** Adding a participant means a
  line here; the private one is told by hand, and its name stays out of this
  public repo (gregoryfoster/skills#350).
- **The patch-due check names its monitor and nothing else** (#187). One
  global ``patch-due <ULID>`` line, so the key file and the URL are the skill's
  defaults: the key copied root to root beside the drift check's, and co-status
  at the base every check-in from this node uses, read from ``checkin.py``'s
  source rather than spelled (a wrong destination inverts a dead-man monitor).
"""

from __future__ import annotations

import ast
import json
import logging
import os
import re
import subprocess
import tomllib
from pathlib import Path
from urllib.parse import urlparse

import pytest

from src.broker import backup, bus_health
from src.broker.logging import build_json_formatter
from tests.deploy.conftest import ACL_FILE, on_broker_node, parse_users
from tests.deploy.test_live_acl_matches_tracked_acl import NODE_CREDENTIALS

REPO_ROOT = Path(__file__).resolve().parents[2]
KNOB = REPO_ROOT / ".skills" / "patching-hosts"
DRIFT = REPO_ROOT / "src" / "broker" / "drift.py"
CHECKIN = REPO_ROOT / "src" / "broker" / "checkin.py"
READ_KNOB = REPO_ROOT / "skills" / "patching-hosts" / "scripts" / "read-knob.sh"

#: The skill's default key file for the patch-due check (its knob.md).
PATCH_DUE_KEY = "/etc/patching-hosts/status-checkin.key"
#: Crockford base32, 26 characters: what co-status mints as a monitor id. The
#: first ten are its timestamp, never all zero, so a placeholder fails (CR 1).
ULID = re.compile(r"(?!0{10})[0-7][0-9A-HJKMNP-TV-Z]{25}")

PUBLIC_CALLERS = {
    "CannObserv/archiver",
    "CannObserv/watcher",
    "CannObserv/replicator",
    "CannObserv/processor",
}


def _directives() -> list[list[str]]:
    """Each directive line's words. ``#`` opens a comment at a line's start or
    after whitespace (the skill's knob.md), so a command keeps a bare ``#``."""
    lines = []
    for raw in KNOB.read_text().splitlines():
        words = []
        for word in raw.split():
            if word.startswith("#"):
                break
            words.append(word)
        if words:
            lines.append(words)
    return lines


def _named(directive: str) -> list[list[str]]:
    return [words[1:] for words in _directives() if words[0] == directive]


def _module_constant(path: Path, name: str) -> str:
    """A module-level string constant, read from its source: the suite's autouse
    fixture points ``drift.GITHUB_API`` and ``checkin.STATUS_CHECKIN_BASE`` at
    nowhere (``tests/conftest.py``)."""
    (value,) = [
        node.value.value
        for node in ast.parse(path.read_text()).body
        if isinstance(node, ast.Assign) and [getattr(t, "id", None) for t in node.targets] == [name]
    ]
    return value


def test_the_knob_reads_clean() -> None:
    if not READ_KNOB.is_file():
        if on_broker_node():
            pytest.fail(f"{READ_KNOB} missing on the node: run bash .skills/doctor.sh")
        pytest.skip("patching-hosts submodule not initialised")
    out = subprocess.run(
        ["bash", str(READ_KNOB), "--config", str(KNOB), "--host", "co-broker"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout
    knob = json.loads(out)
    assert knob["findings"] == []
    assert knob["report_only"] is False, knob["report_only_reasons"]
    assert knob["class"]["value"] == "production"
    assert knob["posture"]["value"] == "scheduled"
    assert knob["window"], "no window: apply.sh refuses every step"
    assert knob["cadence"]["value"] == "weekly"
    assert knob["cadence"]["line"] is not None, "weekly by default, not stated"
    assert knob["bulk_factor"]["value"] == 3
    assert knob["bulk_factor"]["line"] is not None, "3 by default, not stated"
    quiet = knob["quiet"]
    assert [(q["start"], q["end"]) for q in quiet] == [
        (f"{hour:02d}:00", f"{hour:02d}:07") for hour in range(24)
    ]
    assert {q["weekday"] for q in quiet} == {None}
    assert len({q["line"] for q in quiet}) == 1, "the 24 ranges are one line"
    assert [(d["datastore"], d["unit"]) for d in knob["depends"]] == [
        ("valkey-server", "tailscaled")
    ]
    due = knob["patch_due"]
    assert due is not None, "no patch-due line: the hourly check has no monitor"
    assert ULID.fullmatch(due["monitor"])
    assert due["key_file"] == PATCH_DUE_KEY
    assert due["url"] == _module_constant(CHECKIN, "STATUS_CHECKIN_BASE")


def test_no_knob_command_escalates() -> None:
    commands = [" ".join(words) for words in _named("health") + _named("inflight")]
    assert commands, "the knob declares no health line"
    for command in commands:
        for word in ("sudo", "systemd-creds", "rcli", "REDISCLI_AUTH", "runuser"):
            assert word not in command, f"{word!r} in a knob command: {command}"


def test_the_cadence_is_stated_weekly() -> None:
    assert _named("cadence") == [["weekly"]]


def test_the_bulk_factor_is_stated_as_three() -> None:
    assert _named("bulk-factor") == [["3"]]


def _logged(name: str, level: int, message: str, **extra: object) -> str:
    """One journal line as a unit here writes it, through the real formatter."""
    record = logging.LogRecord(name, level, __file__, 0, message, None, None)
    record.__dict__.update(extra)
    return build_json_formatter().format(record)


def test_the_recovery_point_saves_as_the_patching_user() -> None:
    """The user is declared, and its key file is the credential the live suite
    authenticates it from. ``systemd-creds`` names a credential by its file, and
    the skill decrypts it with no ``--name``."""
    ((engine, unit, user, key_file),) = _named("datastore")
    assert (engine, unit) == ("redis", "valkey-server")
    assert user in parse_users(ACL_FILE.read_text())
    assert Path(key_file) == NODE_CREDENTIALS[user]
    assert user in backup.NODE_USERS


def _backup_object_pattern() -> str:
    ((unit, covers, pattern),) = _named("backup")
    assert (unit, covers) == ("broker-backup.service", "valkey-server.service")
    return pattern.removeprefix("object=")


@pytest.mark.parametrize(
    ("outcome", "captured"),
    [("uploaded", "gs://a-bucket/co-broker/20261222T190000Z.rdb.gz"), ("unchanged", "")],
)
def test_the_backup_line_names_the_object_the_run_uploaded(outcome: str, captured: str) -> None:
    """Matched by bash, as the skill matches it, against the job's own message.
    ``unchanged`` names none, so the bulk refuses rather than attest a snapshot
    this run did not ship."""
    source = Path(backup.__file__).read_text()
    assert "f\"Backup {outcome}: {state['object']}\"" in source, "the job's message moved"
    line = _logged(
        "src.broker.backup",
        logging.INFO,
        f"Backup {outcome}: gs://a-bucket/co-broker/20261222T190000Z.rdb.gz",
        outcome=outcome,
        digests_outcome="uploaded",
    )
    ran = subprocess.run(
        ["bash", "-c", '[[ $1 =~ $2 ]]; printf %s "${BASH_REMATCH[1]:-}"']
        + ["bash", line, _backup_object_pattern()],
        capture_output=True,
        text=True,
        check=True,
    )
    assert ran.stdout == captured


def test_the_run_records_go_to_this_repo() -> None:
    assert _named("records") == [["CannObserv/broker"]]


def _tick(*checks: str) -> list[str]:
    """One probe tick's lines, as ``bus_health.main`` logs them."""
    name = "src.broker.bus_health"
    level = logging.WARNING if checks else logging.INFO
    return [
        *(_logged(name, logging.WARNING, f"Bus health: {c}", check=c, subject="s") for c in checks),
        _logged(name, level, "Bus health summary", finding_count=len(checks), revision="r"),
    ]


#: The check-in's own failure, logged after the summary and no finding.
CHECKIN_FAILED = _logged(
    "src.broker.bus_health",
    logging.WARNING,
    "Bus health: co-status check-in failed: URLError()",
    check="checkin",
)
#: Every check a finding can carry, read off the probe.
CHECKS = sorted(set(re.findall(r'check="([a-z-]+)"', Path(bus_health.__file__).read_text())))


@pytest.mark.parametrize(
    ("lines", "passes"),
    [
        pytest.param([], False, id="no-tick"),
        pytest.param(_tick(), True, id="clean"),
        pytest.param(_tick("dlq"), True, id="a-resting-dead-letter"),
        pytest.param(_tick("dlq", "pending"), False, id="a-dead-letter-and-a-wedge"),
        pytest.param(_tick("pending") + _tick(), True, id="cleared-by-the-last-tick"),
        pytest.param(_tick() + _tick("memory"), False, id="raised-by-the-last-tick"),
        pytest.param([*_tick(), CHECKIN_FAILED, *_tick()], True, id="a-failed-check-in"),
        *(pytest.param(_tick(c), False, id=c) for c in CHECKS if c != "dlq"),
    ],
)
def test_the_probes_health_line_passes_a_resting_dead_letter_alone(
    tmp_path: Path, lines: list[str], passes: bool
) -> None:
    """The knob's own command, over a stub ``journalctl``."""
    commands = [
        raw.removeprefix("health ")
        for raw in KNOB.read_text().splitlines()
        if raw.startswith("health journalctl -u broker-bus-health.service ")
    ]
    assert len(commands) == 1 and "--since -12min" in commands[0]
    (tmp_path / "journal").write_text("".join(f"{line}\n" for line in lines))
    stub = tmp_path / "journalctl"
    stub.write_text(f"#!/bin/sh\ncat {tmp_path / 'journal'}\n")
    stub.chmod(0o755)
    env = os.environ | {"PATH": f"{tmp_path}:{os.environ['PATH']}"}
    assert (subprocess.run(["sh", "-c", commands[0]], env=env).returncode == 0) is passes


def test_the_backup_minutes_are_one_quiet_line() -> None:
    assert _named("quiet") == [["*:00-*:07"]]


def test_redis_depends_on_tailscaled_which_stays_held() -> None:
    assert _named("depends") == [["valkey-server", "tailscaled"]]
    assert ["tailscale", "tailscale"] in _named("hold")


def _public_names() -> set[str]:
    """Each public name a job on this node resolves. GCS and its token endpoint
    are google-cloud-storage's and google-auth's defaults (the backup, and
    ``scripts/co_pypi_token.py``'s exchange), so they are spelled here. Drift's
    base is read from its source (``_module_constant``)."""
    github_api = _module_constant(DRIFT, "GITHUB_API")
    indexes = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text())["tool"]["uv"]["index"]
    (co_pypi,) = [urlparse(i["url"]).hostname for i in indexes if i["name"] == "co-pypi"]
    return {
        "storage.googleapis.com",
        "oauth2.googleapis.com",
        urlparse(github_api).hostname,
        "github.com",
        co_pypi,
    }


def test_one_health_line_resolves_the_public_names_this_node_needs() -> None:
    """``getent hosts`` exits 2 when any name fails, and makes no request, so
    the line is safe at any time (the skill's knob.md, ``health``)."""
    lines = [words[2:] for words in _named("health") if words[:2] == ["getent", "hosts"]]
    assert len(lines) == 1, f"one getent hosts health line, not {lines}"
    assert set(lines[0]) == _public_names()


def test_the_callers_are_the_public_participants() -> None:
    assert {words[0] for words in _named("caller")} == PUBLIC_CALLERS


def test_valkeys_packages_are_one_held_step() -> None:
    """The skill's default ``redis`` step holds ``redis-server redis-tools``
    alone, and ``valkey-server``'s postinst restarts the unit on upgrade, so
    without this line a Valkey update would ride the bulk lane and restart the
    bus outside a held step. A line naming a default step replaces that default.
    The 7.0 packages left it with the packages themselves, at the soak's end
    (CannObserv/broker#85, 2026-12-02): no line holds what is not installed."""
    assert ["valkey-server", "valkey-tools", "redis"] in _named("hold")
    named = {word for words in _named("hold") for word in words}
    assert not named & {"redis-server", "redis-tools"}


def test_the_patch_due_line_names_its_monitor_alone() -> None:
    """One global line holding the monitor id alone, so the key file and URL
    stay the skill's defaults (#187). An exact ``[host co-broker]`` section
    would hold one too, but this knob has no sections."""
    (line,) = _named("patch-due")
    assert len(line) == 1, f"patch-due takes the defaults here, not {line[1:]}"
    assert ULID.fullmatch(line[0])
    assert not any(words[0].startswith("[") for words in _directives())
