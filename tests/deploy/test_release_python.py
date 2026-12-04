"""No service starts python through ``live`` (#160, gregoryfoster/skills#649).

Python takes ``sys.prefix`` from the path it was exec'd by and does not resolve
the link, so a run started as ``/srv/broker/live/.venv/bin/python`` that is
still going when ``scripts/deploy.sh`` moves ``live`` imports the next
release's packages from then on. Each unit starts the release
``WorkingDirectory=`` resolved instead, through ``/bin/sh -c`` and
``pwd -P``: deploying-releases' ``oneshot.tmpl`` form, whose invariant
(``test_no_service_starts_python_through_a_target``, at ``85768b9d``) this
copies with ``ROOT=/srv/broker``. Node-independent: it reads ``deploy/``.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

_REPO = Path(__file__).resolve().parents[2]
ROOT = "/srv/broker"
SERVICES = sorted((_REPO / "deploy").glob("broker-*.service"))


def directive(path: Path, key: str) -> list[str]:
    text = path.read_text()
    return [m.group(1).strip() for m in re.finditer(rf"^{key}=(.*)$", text, flags=re.M)]


def test_there_are_services_to_check() -> None:
    """The glob found the units, so the cases below cannot pass by being none.
    A subset, not the list: a new service is held to the same cases unasked."""
    assert {
        "broker-backup.service",
        "broker-bus-health.service",
        "broker-drift.service",
    } <= {p.name for p in SERVICES}


@pytest.mark.parametrize("path", SERVICES, ids=lambda p: p.name)
def test_no_service_starts_python_through_a_target(path: Path) -> None:
    target = rf"{re.escape(ROOT)}/(live|dev)"
    through = re.compile(rf"{target}/\.venv/bin/python[\d.]*(?![\w-])")
    for line in directive(path, "ExecStart"):
        assert not through.search(line), (
            f"{path.name} starts python through its target's link: {line}. Start "
            """/bin/sh -c 'exec "$$(pwd -P)/.venv/bin/$$0" "$$@"' python ... (#649)"""
        )


@pytest.mark.parametrize("path", SERVICES, ids=lambda p: p.name)
def test_each_service_is_tagged_with_its_own_name(path: Path) -> None:
    """Started through ``sh``, a unit's lines are tagged ``sh`` without it
    (the template's comment), and ``journalctl -t`` no longer tells the three
    apart."""
    assert directive(path, "SyslogIdentifier") == ["%N"]
