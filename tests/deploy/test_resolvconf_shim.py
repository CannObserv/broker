"""No ``resolvconf`` shim for tailscaled to mistake for openresolv (#159).

With MagicDNS in direct mode (``CorpDNS`` true here), a tailscaled start that
finds its own ``/etc/resolv.conf`` still in place, and a ``resolvconf`` on its
``PATH`` that is ``systemd-resolved``'s ``resolvconf -> resolvectl`` shim, takes
the shim for openresolv and keeps no upstream: every public name SERVFAILs,
tailnet names keep resolving (CannObserv/power-map#944,
CannObserv/provisioner#250). The shim ships with the package even while the
service is masked, as it is on ``co-broker``.

The mitigation is a local diversion with ``--rename``: the shim moves to
``/usr/sbin/resolvconf.disabled-by-cannobserv``, and a package upgrade installs
it there, not back on ``PATH``. So the node is clear when:

- the package is absent and nothing named ``resolvconf`` on ``PATH`` is a link to
  ``resolvectl``; or
- the package is installed, its shim is diverted, and nothing on ``PATH`` is that
  link either.

**Never key on ``dpkg -S``**: after the diversion it still prints
``systemd-resolved: /usr/sbin/resolvconf``, below the two ``local diversion``
lines (measured on a scratch copy of the dpkg db, #159). ``dpkg-divert
--truename`` is what moves.

The verdict is a pure function, pinned here on every host; the node's own read
skips elsewhere. Triage, apply and revert: ``docs/NETWORK-PATHS.md``, *Public
DNS through tailscaled*.
"""

from __future__ import annotations

import os
import shutil
import subprocess

from tests.deploy.conftest import require_broker_node

SHIM = "/usr/sbin/resolvconf"
PACKAGE = "systemd-resolved"
DIVERTED_TO = "/usr/sbin/resolvconf.disabled-by-cannobserv"
#: systemd's manager PATH, which tailscaled inherits: its unit sets none.
DEFAULT_PATH = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin"


def exposure(*, installed: bool, truename: str, found: str | None) -> str | None:
    """Why tailscaled could take a shim for openresolv, or None.

    *installed*: whether ``systemd-resolved`` is installed. *truename*:
    ``dpkg-divert --truename`` of the shim's path. *found*: the resolved target
    of the ``resolvconf`` tailscaled's ``PATH`` finds, or None.
    """
    if found is not None and os.path.basename(found) == "resolvectl":
        return f"resolvconf on PATH is {found}: tailscaled reads it as openresolv"
    if installed and truename == SHIM:
        return f"{PACKAGE} is installed and {SHIM} is not diverted: an upgrade lays the shim"
    return None


def test_a_bare_shim_is_exposed() -> None:
    assert exposure(installed=True, truename=SHIM, found="/usr/bin/resolvectl")


def test_a_diverted_shim_is_clear() -> None:
    assert exposure(installed=True, truename=DIVERTED_TO, found=None) is None


def test_an_undiverted_package_is_exposed_even_with_the_link_gone() -> None:
    assert exposure(installed=True, truename=SHIM, found=None)


def test_a_diversion_that_left_a_link_on_path_is_exposed() -> None:
    assert exposure(installed=True, truename=DIVERTED_TO, found="/usr/bin/resolvectl")


def test_an_absent_package_is_clear() -> None:
    assert exposure(installed=False, truename=SHIM, found=None) is None


def test_a_real_resolvconf_is_clear() -> None:
    assert exposure(installed=False, truename=SHIM, found="/usr/sbin/resolvconf") is None


def _manager_path() -> str:
    out = subprocess.run(
        ["systemctl", "show-environment"], capture_output=True, text=True, check=False
    ).stdout
    for line in out.splitlines():
        if line.startswith("PATH="):
            return line.removeprefix("PATH=")
    return DEFAULT_PATH


def test_the_node_has_no_resolvconf_shim_on_tailscaleds_path() -> None:
    require_broker_node()
    status = subprocess.run(
        ["dpkg-query", "-W", "-f=${db:Status-Status}", PACKAGE],
        capture_output=True,
        text=True,
        check=False,
    ).stdout
    truename = subprocess.run(
        ["dpkg-divert", "--truename", SHIM], capture_output=True, text=True, check=True
    ).stdout.strip()
    which = shutil.which("resolvconf", path=_manager_path())
    found = os.path.realpath(which) if which else None
    reason = exposure(installed=status == "installed", truename=truename, found=found)
    assert reason is None, f"{reason} (#159, CannObserv/provisioner#250)"
