"""The operator messages outside the probe that name a doc section
(CannObserv/broker#226). The probe's findings are held the same way by
``tests/test_bus_health.py::test_the_doc_section_a_finding_points_at_exists``.
"""

from collections.abc import Callable
from pathlib import Path

import pytest

from src.broker import checkin, restore
from tests.doc_pointers import REPO_ROOT, assert_section_holds_text, is_stub, pointers

_DEPLOY_SH = REPO_ROOT / "scripts" / "deploy.sh"
_DEPLOY_README = REPO_ROOT / "deploy" / "README.md"


def _a_bad_key() -> str:
    with pytest.raises(checkin.CheckinFailed) as caught:
        checkin.post_checkin("monitor", "", "ok", {})
    return str(caught.value)


def _restored_digests() -> str:
    return restore._digests_next_steps(Path("/x"), "gs://b/o.digests", "archiver")


def _deploy_line(marker: str) -> Callable[[], str]:
    """The one line of deploy.sh carrying ``marker``. ``tests/deploy/test_deploy.py``
    runs each of the three and reads the same text off stderr."""

    def read() -> str:
        (line,) = [ln for ln in _DEPLOY_SH.read_text().splitlines() if marker in ln]
        return line

    return read


@pytest.mark.parametrize(
    ("message", "doc", "title"),
    [
        pytest.param(_a_bad_key, "NODE-UNITS.md", "The key", id="checkin-bad-key"),
        pytest.param(
            _restored_digests, "ACL-GRANTS.md", "Installing the ACL users", id="restore-digests"
        ),
        pytest.param(
            _deploy_line("Roll back to a kept release"),
            "CI.md",
            "The co-pypi index",
            id="deploy-wheelhouse-lock",
        ),
        pytest.param(
            _deploy_line("enable it by hand"),
            "NODE-UNITS.md",
            "The drift check",
            id="deploy-failed-enable",
        ),
        pytest.param(
            _deploy_line("redis-acl.conf) how="),
            "ACL-GRANTS.md",
            "Changing a grant",
            id="deploy-changed-acl",
        ),
        pytest.param(
            _deploy_line("redis.conf.broker) how="),
            "RESTART-WINDOW.md",
            "Step 1b",
            id="deploy-changed-tuning",
        ),
    ],
)
def test_the_doc_section_a_message_points_at_holds_the_text(
    message: Callable[[], str], doc: str, title: str
) -> None:
    text = message()
    assert (doc, title) in pointers(text), f"no pointer at docs/{doc}, {title!r}: {text}"
    assert_section_holds_text(doc, title, "the message")


@pytest.mark.parametrize(
    ("title", "stub"),
    [
        # What #230's split left: three open with a link, *Environment* ends its
        # first item with one.
        ("Installing the ACL users", True),
        ("Memory protection", True),
        ("Environment", True),
        ("The drift check", True),
        ("DLQ evidence", True),
        ("Install", False),
        ("Deploying", False),
        ("Why the tuning is in redis.conf", False),
    ],
)
def test_the_stub_rule_tells_the_readmes_pointers_from_its_text(title: str, stub: bool) -> None:
    assert is_stub(_DEPLOY_README, title) is stub
