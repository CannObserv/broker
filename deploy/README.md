# deploy/

Everything the broker node runs, tracked. Four of these are the engine's (Valkey since #85), two are
the health probe's, two are the backup's, two are the drift check's, and five
protect the node's memory.

| File | Installs as | Purpose |
|---|---|---|
| `redis.conf.broker` | appended to `/etc/valkey/valkey.conf` | The tuning: bind, `requirepass`, AOF `everysec`, `maxmemory-policy noeviction`, explicit `maxmemory`. `__REQUIREPASS__` is substituted at install time with a value minted there and kept nowhere - nobody's password since broker#52 |
| `valkey-server.service.d/broker.conf` | `/etc/systemd/system/valkey-server.service.d/broker.conf` | Unit **ordering only**: `After=tailscaled.service`, widened restart limits, and the `ExecStartPre=+` wait |
| `wait-for-tailnet-addr.sh` | `/usr/local/sbin/` | R1's boot-race insurance. Probes `/proc/net/fib_trie`, never `ip addr` |
| `broker-bus-health.service` | `/etc/systemd/system/` | One WARN-only health tick: memory and eviction policy, per-stream length, last-entry age, per-group pending count and undelivered age, DLQ depth + evidence capture + `entries-added` continuity, disk, persistence status, backup freshness. Never blocks anything. Runs `/srv/broker/live`, a release; a deploy installs a changed copy (#107) |
| `broker-bus-health.timer` | `/etc/systemd/system/` | Runs the probe every 10 min |
| `redis-acl.conf` + `render-acl.sh` | `/etc/valkey/users.acl` | Per-service ACL users (D3, broker#2). Live since broker#5's window on 2026-09-10; the shared `default` password was retired the same day, and `default` made a tombstone on 2026-09-29 (broker#52). Changes are made live with `ACL SETUSER` + `ACL SAVE` as `acladmin`, then mirrored here - `aclfile` is immutable, so the file itself is only re-read at a restart |
| `broker-backup.service` | `/etc/systemd/system/` | Ships `dump.rdb` to `gs://co-gcs-broker-backup`, verified and create-only, holding **no Redis credential** (broker#4). Ships the service users' ACL digests beside each snapshot, refusing any plaintext line (broker#72). Runs `/srv/broker/live`, a release, with `/home` hidden; a deploy installs a changed copy (#108). Runs as `broker-backup`, a static user with no capability: root only copies `dump.rdb` in, and the key and passwords file arrive as credentials (#109). See [`../docs/RECOVERY.md`](../docs/RECOVERY.md) |
| `broker-backup.timer` | `/etc/systemd/system/` | Hourly, `Persistent=true` |
| `broker-drift.service` | `/etc/systemd/system/` | Does live lag `origin/main` in code that runs? Asks GitHub, checks in to co-status's `co-broker-drift` once a run (#110). `DynamicUser=`, the co-status key as a `LoadCredential=`, **no Redis credential** and no `.env`. Runs `/srv/broker/live`; see [`../docs/NODE-UNITS.md`](../docs/NODE-UNITS.md), *The drift check* |
| `broker-drift.timer` | `/etc/systemd/system/` | Hourly, 5 min after boot. Enabled by the deploy that first installs it, once it verifies |
| `sysctl.d/60-broker-memory.conf` | `/etc/sysctl.d/` | `vm.min_free_kbytes` 64 MiB: the reserve atomic allocations draw on (broker#21) |
| `system.slice.d/broker-memory.conf` | `/etc/systemd/system/system.slice.d/` | `MemoryLow=` for the slice - without it the two below protect nothing, because this node has no `memory_recursiveprot` |
| `valkey-server.service.d/memory.conf` | `/etc/systemd/system/valkey-server.service.d/` | `MemoryLow=1G`, twice `maxmemory`: protection from reclaim, not a limit. `OOMScoreAdjust=-900`: out of earlyoom's reach, and the kernel's last resort after dev tooling and the small daemons. `broker.conf` beside it stays ordering-only |
| `tailscaled.service.d/memory.conf` | `/etc/systemd/system/tailscaled.service.d/` | `MemoryLow=128M` and `OOMScoreAdjust=-900` for the network path |
| `earlyoom.default` | `/etc/default/earlyoom` | A per-process OOM killer weighted against the bus and the way in (`--avoid`, -300). **Installed and disabled**: broker#58 disabled it when dev tooling sat at exe.dev's -1000, out of its reach, and it stays disabled now that broker#71 put sessions at 0, where the kernel takes them before the bus (operator's decision, 2026-10-06). Configured, so turning it on is one command |
| `needrestart.conf.d/broker.conf` | `/etc/needrestart/conf.d/` | `$nrconf{restart} = 'l'`: needrestart **lists** restarts after an apt run, never performs them. Stock Ubuntu mode restarts automatically, so a `libc6` security update would restart `valkey-server` outside a window (broker#65) |
| `apt/preferences.d/tailscale.pref` | `/etc/apt/preferences.d/` | Scopes `pkgs.tailscale.com`, which patching-hosts' maintenance lane follows: `Package: *` at 100, below Ubuntu's 500, and `tailscale` + `tailscale-archive-keyring` at 600. Unpinned, the site ties Ubuntu and could replace an Ubuntu package (broker#67) |

`tests/deploy/` asserts all of it: the installed copies match these files, and
`test_live_broker_matches_tracked_config.py` reads the running config back
through `CONFIG GET` so a `CONFIG SET` that no file records still gets caught.
Off the node they skip, so CI and dev clones pass. "Off the node" is
`on_broker_node()` in `tests/deploy/conftest.py`, never the absence of the file
under test: on the node a missing copy **fails**, so deleting a drop-in cannot
quiet its own guard (broker#79).

The `broker-*` units above reach the node through `../scripts/deploy.sh`, which
installs a changed copy from the release it switches to: *Deploying*, below.

## Install

```bash
# The engine: Ubuntu's own Valkey (#85). Never valkey-redis-compat - it removes
# the 7.0 server and moves its data dir. The unit is valkey-server.service,
# User=valkey, config /etc/valkey/valkey.conf, data /var/lib/valkey.
sudo apt-get install -y valkey-server

# The tuning (first install only; the block is delimited in valkey.conf)
# `requirepass` is minted here and kept nowhere else: it is nobody's password
# (broker#52; the aclfile's `default` line overrides it), and its only job is
# the last-resort restart with `aclfile` commented out. Minted inside the root
# shell, so the value is only ever a shell variable and awk's environment -
# never an argv, including sudo's.
sudo sh -c 'R=$(LC_ALL=C tr -dc "A-Za-z0-9" < /dev/urandom | head -c 40); export R
    awk "/^requirepass / { sub(/__REQUIREPASS__/, ENVIRON[\"R\"]) } 1" deploy/redis.conf.broker >> /etc/valkey/valkey.conf'
sudo grep -c '^requirepass [A-Za-z0-9]\{40\}$' /etc/valkey/valkey.conf   # -> 1

# On a rebuild, the passwords file comes first, from the bucket: docs/RECOVERY.md
# step 2 (`restore --digests`, broker#72). It refuses a file that exists, and the
# mint below appends, so the mint must not run before it.
# The node credentials, minted into systemd's store, and their digest lines
# in the passwords file - before the ACL render: docs/NODE-CREDENTIALS.md,
# "On a new or rebuilt node". /etc/broker/.env's BROKER_REDIS_URL names the user alone.

# Unit ordering + the boot-race wait
sudo install -m 0755 deploy/wait-for-tailnet-addr.sh /usr/local/sbin/
sudo install -m 0644 -D deploy/valkey-server.service.d/broker.conf \
    /etc/systemd/system/valkey-server.service.d/broker.conf

# The health timer. The unit runs /srv/broker/live (#107), which the first
# deploy makes (Deploying, below): install and enable it BEFORE that deploy.
# The deploy verifies the probe by its next natural tick, which a timer not
# active never gives, so it refuses before the switch while the timer is off
# (#122). Ticks before live exists fail at chdir: a missed check-in, nothing
# worse. Its user comes first: a User= that does not exist fails every tick,
# and the deploy refuses it before the switch (#121, #122).
sudo useradd --system --no-create-home --shell /usr/sbin/nologin broker-bus-health
id broker-bus-health                                 # its own group alone
sudo install -m 0644 deploy/broker-bus-health.service \
    deploy/broker-bus-health.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now broker-bus-health.timer

# The backup (broker#4). The timer is enabled only once the key is in place -
# see docs/RECOVERY.md, "Provisioning the bucket and the writer". The unit runs
# /srv/broker/live (#108): a run before the first deploy fails at chdir. Its
# user, env and key come BEFORE that deploy, which forces one backup run and
# switches back if it fails; it refuses a User= that does not exist (#122).
# backup.env is the restore's, and the #108 unit's a switch back restores; this
# unit names its bucket and takes the key as a credential.
sudo useradd --system --no-create-home --shell /usr/sbin/nologin broker-backup
id broker-backup                                     # its own group alone: never valkey
sudo install -m 0644 deploy/broker-backup.service deploy/broker-backup.timer /etc/systemd/system/
sudo install -m 0400 -o root -g root /dev/null /etc/broker/backup.env
printf 'BROKER_BACKUP_BUCKET=co-gcs-broker-backup\nGOOGLE_APPLICATION_CREDENTIALS=/etc/broker/co-broker-backup.json\n' \
    | sudo tee /etc/broker/backup.env >/dev/null
sudo systemctl daemon-reload
sudo systemctl enable --now broker-backup.timer      # after the key exists

# The drift check (#110): its key BEFORE the deploy that installs its units,
# which enables the timer once it verifies, and whose first run checks in at
# once. The copy: docs/NODE-UNITS.md, The drift check, "The key".

# then ~/broker/scripts/deploy.sh, detached (Deploying, below)

# Memory protection (broker#21). All live - nothing on the bus restarts:
# daemon-reload applies MemoryLow= to running units (checked on a scratch unit).
sudo install -m 0644 -D deploy/sysctl.d/60-broker-memory.conf /etc/sysctl.d/60-broker-memory.conf
sudo sysctl -p /etc/sysctl.d/60-broker-memory.conf
for d in system.slice.d/broker-memory.conf valkey-server.service.d/memory.conf tailscaled.service.d/memory.conf; do
    sudo install -m 0644 -D "deploy/$d" "/etc/systemd/system/$d"
done
sudo systemctl daemon-reload
# OOMScoreAdjust= applies at exec; take it live rather than restarting the bus.
for u in valkey-server tailscaled; do
    sudo choom -n -900 -p "$(systemctl show -p MainPID --value "$u")"
done
# earlyoom: installed and configured, NOT running (broker#58). The install starts
# it on stock arguments, so disable it in the same step.
sudo apt-get install -y earlyoom
sudo install -m 0644 deploy/earlyoom.default /etc/default/earlyoom
sudo systemctl disable --now earlyoom

# needrestart lists, never restarts (broker#65). Takes effect at the next apt run;
# `sudo needrestart -b -m u` prints "Disabling Ubuntu mode" once it is read.
sudo install -m 0644 -D deploy/needrestart.conf.d/broker.conf /etc/needrestart/conf.d/broker.conf

# Tailscale's origin scoped to the packages it was added for (broker#67).
# `apt-cache policy tailscale` shows 600 once it is read.
sudo install -m 0644 -D deploy/apt/preferences.d/tailscale.pref /etc/apt/preferences.d/tailscale.pref
```

Then verify against the running broker rather than against the files:

```bash
set -a; . /etc/broker/.env; set +a
uv run pytest tests/deploy -rs        # the only skips: test_redis_acl.py's unassigned-DLQ rows
```

**Restarting `valkey-server` is a cohort-wide event.** Every service connects
to this instance, so anything needing a restart waits for a window rather than
being applied in passing.

## Deploying (broker#22, #106)

`scripts/deploy.sh` builds a **release**: a root-owned, read-only `git archive`
of one CI-green commit on `origin/main`, with only the wheels `uv.lock` names
and a venv of its own. It then points `/srv/broker/live` at the release. The
design is `docs/plans/2026-10-17-22-release-deploy.md`. A unit runs a release
once its `WorkingDirectory=` is `/srv/broker/live`.

- **The probe has run `live` since #107.** A merge alone no longer reaches it:
  a change to `src/`, `uv.lock`, `pyproject.toml` or its unit is live only once
  deployed.
- **The backup has run `live` since #108**, as `broker-backup` since #109. A
  deploy that moves `live` forces one backup run, so each ships one more
  digests object; the bucket's lifecycle rule ages it out. No unit reads
  `~/broker` now, and its venv is the dev tree's alone.

```bash
# Once, on a new or rebuilt node: root's, and writable by root alone. The
# deploy refuses any other owner or mode.
sudo install -d -o root -g root -m 755 /srv/broker

# From the checkout, as exedev. Never as root, and never from a release, which
# has no .git. Its uv sync takes the co-pypi token from scripts/co-pypi.sh (#144).
# The script and that wrapper run from the checkout's working tree; the release is
# `git archive` of the commit. So ~/broker stays on a clean main: a branch or an
# edit there changes the deploy's logic, never what it deploys (#111).
~/broker/scripts/deploy.sh                 # origin/main
~/broker/scripts/deploy.sh <sha12>         # an older main commit: how a rollback is spelled
~/broker/scripts/deploy.sh --skip-ci ...   # GitHub cannot answer: an emergency, journaled
~/broker/scripts/deploy.sh --build-only    # build and check releases/<sha12>, and stop (below)
journalctl -t broker-deploy -n 20          # CI passed for ..., live -> <sha12> (was ...), ...
                                           # live is on <sha12>: the verified verdict (#122)
```

**In order:**

1. **CI gate.** The commit's `push` run of `ci.yml` on `main` must be
   `success`, and so must every job in it. GitHub is asked unauthenticated, and
   a pending run is waited for, up to 600 s.
   - A merged branch's commit, a person's or a workflow's (the weekly context
     measurement's), is refused at once: it reaches `main` only inside a
     person's PR merge (#168), and only that merge has a `push` run. The
     refusal names the merge that carried it into `main`, "Deploy it,
     `scripts/deploy.sh <merge>`", never the commit under it, the branch's base,
     which may be older than `live` (#175).
   - So is a commit pushed straight to `main` before #168 with no run: one
     behind the tip ("deploy that one", the newest commit of its push), or one
     a workflow pushed ("Deploy a later main commit with a green run").
   - `audit.yml` is not gated.
   - The `pytest` step must have run and passed, in whichever job
     (`CI_STEPS`, #147). A push run that skipped the `pytest` job, the local
     gate having attested the commit (`.skills/attest-local-gate`), is
     replaced by the commit's newest dispatch or schedule run on `main`, judged
     the same way. With none, it is refused at once with the way to start one:
     `gh workflow run ci.yml --ref main`, then deploy again
     ([docs/CI.md](../docs/CI.md), *The local gate's attestation*).
2. **Build** `releases/<sha12>` at its final path, or reuse it when it is
   complete, root's, and still imports. A release `live` links is never rebuilt.
   Then two refusals before the switch, each journaled (#122):
   - a release service whose `User=` does not exist (`getent passwd`), unless
     it is `DynamicUser=yes`: every run of it would fail. The release's unit
     file is read, not a `systemctl edit` drop-in;
   - a deploy the probe's tick will verify (step 5) while
     `broker-bus-health.timer` is not active, as when the deploy would add the
     probe's unit before Install enabled its timer. No tick would come.
3. **Switch** `live` with a `sudo` rename.
4. **Install** each `deploy/broker-*.{service,timer}` that differs from its
   installed copy, with one `daemon-reload`. A new unit is installed, never
   enabled, with one exception: `broker-drift.timer` (step 6).
5. **Verify** each unit the deploy changed: one whose unit file it installed,
   or one that runs `live` when `live` moved.
   - The probe is verified by its **next natural tick**, never a forced one,
     because of the two-tick `pending` rule. The tick must exit 0 and log the
     sha12.
   - The backup is verified by one forced run, after any running one finishes.
     The run must report `uploaded` or `unchanged`, with that sha12.
   - The drift check is not verified, on purpose: its hourly run and
     `co-broker-drift` are its check (#110). The deploy does import
     `src.broker.drift` from the release before it switches.
   - Each proof is journaled, then `live is on <sha12>` (#122): a detached
     deploy's outcome is in `journalctl -t broker-deploy`, not only its log.
   - On failure, `live` and the units switch back, and the old build is proved
     the same way.
   - A quiet deploy can take up to 15 minutes waiting for the probe's tick,
     and twice that when it switches back.
   - The deploy reads the tick's summary line from the system journal. `exedev`
     can read that journal because it is in `adm`.
6. **Enable `broker-drift.timer`** if this deploy installed it new, after it
   verified. `--now` starts it, and its first run fires at once
   (`journalctl -u broker-drift -n 5`). A switched-back deploy never enables
   it, and one installed before is never enabled again, so an operator's
   `systemctl disable --now` sticks. A failed enable is a note.
7. **Compare** the host configs, then **prune** to 5 releases plus `live`,
   newest first by last build or deploy. The release `live` replaced is never
   pruned by the deploy that replaced it: it is the rollback target.

**Accepted limit** (#111): **the switch races `daemon-reload`**, about 0.25 s
measured once (#107). A tick in that gap runs the new `live` under the previous
unit file. Only a deploy that changes a unit has the gap. Reloading before the
switch would reverse the race, not remove it, and would put unit changes ahead
of the switch that today's switch back and signal handling assume (#122).

**`--build-only`** (#122, #108's option (b)) runs steps 1 and 2's build and
stops, journaling `built <sha12> (--build-only); live stays on ...`. Nothing is
switched, installed, verified, backed up or pruned, and step 2's refusals are
skipped: they guard a switch. It is how a rebuild gets a release to run
`restore` from before Install makes the units' users (docs/RECOVERY.md, step 2).
- **`live`, and so the drift check, are unchanged.** The drift check reports
  the `REVISION` of the release its unit runs, which is `live`'s.
- **Pruning.** The release counts as built at that moment, so it is the newest,
  and is pruned only once 5 newer releases exist. A deploy of the same commit
  reuses it. The release `live` replaced is spared whatever the count, so no
  number of build-only builds pushes the rollback target out.

**Run it detached when an agent runs it.** A deploy can outlast a 10-minute
tool call: up to 600 s waiting for CI, then up to 900 s for a probe tick, and
that twice when it switches back. Run it in the background and read
`journalctl -t broker-deploy`. A deploy ended by a signal says where it stopped:
- before the switch: nothing switched, exit 1;
- after the switch: what `live` names, `unverified`, in the journal too, exit 4;
- while pruning: still verified, exit 0.

**Exit codes:**

- `0`: deployed and verified, or built with `--build-only`.
- `1`: refused before anything switched, or switched back to a build that answers.
- `4`: nothing answers. Read `journalctl -t broker-deploy` and each unit's own journal.

**It never installs a host config, and never restarts `valkey-server`.** It
compares the files Install puts in place verbatim, and a difference is a note.
`redis.conf.broker` and `redis-acl.conf` are installed derived, under an
`/etc/valkey` that `exedev` cannot read. They are compared with the release
`live` ran before, and a change is a note pointing at the restart window.

## Why the tuning is in `redis.conf` and not in the drop-in

broker#1 Phase 1 step 1 left this open - "keep layering on Debian's package unit
or own the whole thing on a dedicated host" - and this repo arrived from archiver
carrying a drop-in that overrode `ExecStart` to state the tuning as CLI flags.
Phase 2 had already answered it the other way on the node, and Phase 5 settled
it in the repo's favour of what was actually deployed.

The deciding argument is `requirepass`. A drop-in states its settings as
`ExecStart` arguments, which puts the password in `argv` - visible in `ps` and
in journald. The secret has to live in `redis.conf` regardless, so splitting the
rest of the tuning across two mechanisms buys nothing and costs a second place
to look. The drop-in slot is therefore used for the one thing a config file
cannot express, unit ordering, and `test_the_dropin_does_not_override_execstart`
keeps it that way.

## Installing the ACL users

[../docs/ACL-GRANTS.md](../docs/ACL-GRANTS.md): rendering and installing
`users.acl`, *Changing a grant*, rotating a password, *Removing a user*, and why
the `aclfile` line needs a restart.

## Memory protection (broker#21)

[../docs/MEMORY-PROTECTION.md](../docs/MEMORY-PROTECTION.md): the defences
against dev tooling, *Changing the cap*, and why `maxmemory` is load-bearing.
**Do not change the cap or archiver's `_TRANSIENT_PUBLISH_ERRORS` alone.**

## Environment

- The files in `/etc/broker`, what each carries and who reads it:
  [../docs/NODE-CREDENTIALS.md](../docs/NODE-CREDENTIALS.md), *Environment*.
- The co-pypi index, building a pre-#144 commit, and Google's TLS trust:
  [../docs/CI.md](../docs/CI.md), *The co-pypi index*.

## The drift check (broker#110)

[../docs/NODE-UNITS.md](../docs/NODE-UNITS.md): reading `lag` and `missing`,
silencing one, copying and rotating the co-status key, the test alert. Beside it
there, *The co-status check-in* and *The backup*.

## DLQ evidence

[../docs/DLQ-DRAINING.md](../docs/DLQ-DRAINING.md), *DLQ evidence*.
