# The node's units

What each `broker-*` unit does past its first line: the probe's co-status
check-in, the hourly drift check, and how the backup job runs. What the probe
watches is [BUS-HEALTH.md](BUS-HEALTH.md); what the backup ships and how it is
restored is [RECOVERY.md](RECOVERY.md); the files each unit reads are
[NODE-CREDENTIALS.md](NODE-CREDENTIALS.md), *Environment*.

Moved out of deploy/README.md in CannObserv/broker#230.

## The co-status check-in

Every tick, the probe posts to co-status whether or not it found anything:

```
POST http://status:9000/api/v1/monitors/<id>/checkin
X-API-Key: <key>
{"status": "ok" | "alert", "variables": {"source", "revision", "finding_count", "findings"},
 "metadata": {"fault": ["<check>:<subject>", ...]}}
```

**`variables.revision` is the code the tick ran** (broker#105): a release's
`REVISION` file, `dev` from a checkout, or `unknown` when the file is there but
unreadable or empty: a broken release, never a reason to skip the report. The
`Bus health summary` line carries it too. It is never in `metadata`, where every deploy would open a new fault.

**`metadata.fault` is the one value co-status compares** (CannObserv/status#28,
broker#84): the sorted, duplicate-free `check:subject` of this tick's findings,
`[]` on `ok`. Since 2026-10-09 co-status reports a run of `alert` check-ins
once and then daily (`renotify_seconds` 86400, CannObserv/status#39), sends *has cleared* on the first `ok`, and opens a new fault -
reporting at once, with no *cleared* for the old one - whenever this value
changes. So a finding that arrives mid-fault reports, and so does one that
clears while another stays open: that smaller report is the only notice a
partial clear gets. A key that only grew until the next `ok` would hear
additions alone, need its own state, and stay silent through a finding's flap
after its first appearance; a flap here costs at most one report a tick, the
rate every `alert` had before 2026-10-09.

The monitor lived in notifier until CannObserv/notifier#83 moved dead-man's
timers into co-status (`CannObserv/status`, tailnet node `status`). co-status
kept the wire contract - path, body, the 202, the monitor id - so broker#66
changed the host and the key and nothing else.

Broker's access to notifier is gone, not dormant (broker#70). Notifier deleted
the `co-broker` tenant on 2026-10-02 (CannObserv/status#2), which revoked the
old key. Its file, `/etc/broker/notifier.env.pre-status-66`, was shredded on
2026-10-05. `notifier` is no longer in this node's tailnet netmap. From here, a
`notifier:9000` timeout is the expected state and not a fault, so do not ask
for `tag:broker -> tag:notifier:9000` back. `tag:broker -> tag:status:9000` is
the rule that stays.

**The report goes every tick regardless of `finding_count`, and that is the
design rather than chattiness.** A findings-only push is silent in exactly the
cases that matter most - a dead probe, a stopped timer, a wedged tick or a
dead node all produce zero findings and zero traffic, which is indistinguishable
from a healthy broker. co-status alarms on the *absence* of a report, so the
arrival is the signal. `status` is the probe's own judgement (`finding_count > 0`
maps to `alert`) because the alternative is co-status learning this repo's
taxonomy.

**Configure it with two variables, and never a host or a port:**

| Variable | Where |
|---|---|
| `STATUS_MONITOR_ID` | `/etc/broker/status.env` |
| `STATUS_API_KEY` | `/etc/broker/status.env` |

```bash
sudo install -m 0400 -o root -g root /dev/null /etc/broker/status.env
sudo tee /etc/broker/status.env >/dev/null <<'ENV'
STATUS_MONITOR_ID=<the monitor's own id - NOT the tenant_id>
STATUS_API_KEY=<key>
ENV
sudo systemctl start broker-bus-health.service
journalctl -u broker-bus-health -n 5 -o cat --no-pager
```

`0400 root:root`, and **not** `/etc/broker/.env`. That file is `0640
root:exedev`, so the operator's account can read it at any time, running or not.
systemd reads an `EnvironmentFile` as root *before* dropping privileges, so a
root-only file still reaches the process while staying unreadable to every
account. The probe's own user, since #121, reads neither file. The process
seeing its own environment is unavoidable; a second copy in a file `exedev` can
`cat` is not.

Both unset is the supported default and costs nothing - the `EnvironmentFile`
line carries a leading `-`. One set without the other is a config mistake and is
logged at ERROR, because the failure it would otherwise produce is silence.

**The host and port are not configurable, deliberately.** `status:9001` is
`status_dev`, against its own database. Since this monitor alarms on the absence
of check-ins, a wrong destination would not degrade it but **invert** it:
reports land where nothing alarms, the production monitor receives nothing, and
it declares a healthy broker dead. The retired `notifier:9000` is the same trap
one host over. So the operator supplies a monitor id and the base URL is a
constant in `src/broker/checkin.py`, which the drift check posts from too. Same move as `databases 1` against the
db15 vector - make the wrong destination unnameable rather than merely
discouraged.

That reasoning outlived the move; one of notifier's did not. Notifier's `:9001`
was admitted to this node and its `/health` was byte-identical to production's,
so the wrong port could not be caught by looking. co-status's `/health` names
its `environment`, and the tailnet admits `tag:broker` to `:9000` only. Neither
is a reason to make the host configurable: the constant is what keeps a typo
from being possible at all, and a per-tick `/health` assertion would be one more
request whose failure is silent.

A failed check-in is a WARN line and never a failed unit. The probe is WARN-only
by contract, and a monitoring unit that starts failing on its own transport
trains an operator to ignore it.

### Two things to check when a check-in fails

**`HTTP 404` means the monitor id is wrong, and the likeliest cause is a
`tenant_id`.** Both are ULIDs of the same shape and both appear in the monitor's
own JSON, so they are easy to transpose. Read it back and compare:

```bash
sudo sh -c 'set -a; . /etc/broker/status.env; set +a
  printf "X-API-Key: %s\n" "$STATUS_API_KEY" |
    curl -s -H @- http://status:9000/api/v1/monitors/$STATUS_MONITOR_ID' | python3 -m json.tool
```

The key goes to `curl` on stdin, not as `-H "X-API-Key: $KEY"`: that form
expands into `curl`'s `argv`, readable from `ps` for as long as it runs.
`printf` is a shell builtin, so it has no `argv` of its own (broker#47's rule,
applied to an HTTP header).

`last_checkin_at`, `last_status` and `last_variables` should reflect the most
recent tick, and `fault_key` the last `alert`'s `metadata.fault` while a fault is
open (`null` after an `ok`). This is the only end-to-end confirmation - a clean
journald line proves the POST returned 2xx, not that co-status recorded anything
useful.

**`enabled: false` means the dead-man's timer is not running.** co-status's
sweep selects enabled monitors only, so a disabled monitor records check-ins and
reports state while alarming on nothing when they stop. Its check-in route does
*not* gate on the flag, so an `alert` that opens a fault still dispatches -
which makes the failure asymmetric and easy to miss: findings reach a person,
silence does not.
Silence is the half this probe exists for. The cutover relies on the same
asymmetry: the monitor is imported disabled, the first check-in lands on it,
and only then is it enabled.

## The drift check

Since #107 a merge reaches nothing the probe runs until `scripts/deploy.sh`.
`broker-drift.timer` asks, hourly, whether that has been left undone:
`python -m src.broker.drift`, from `/srv/broker/live`, asks GitHub how far the
release's `REVISION` is behind `main`, and checks in once to co-status's
`co-broker-drift` monitor (id `01M5CVMEFPKRGP2Y48F7QTPP7D`, tenant `co-broker`,
CannObserv/status#51). A unit of its own, not a probe finding, so a lag you mean
to keep is silenced without silencing the bus (#22 D6). The rules are
`src/broker/drift.py`, ported from CannObserv/processor's.

**What runs** is `src/`, `deploy/broker-*`, `scripts/deploy.sh`,
`pyproject.toml` and `uv.lock`, defined once in `drift.py`. The rest of
`deploy/` is installed by hand and never runs from `live`, and docs, tests, CI
and the skills never run at all, so the skills hook's refresh and the weekly
context measurement are `ok` at any age. Both reach `main` as PRs (#168), and
their merge commits run CI.

Each run logs one `drift check` record (`journalctl -u broker-drift -n 5 -o cat`)
with `build`, `main`, `kind`, `body`, `clock` and `checkin`, and sends `kind`,
`live`, `main`, `body` and `clock` on every check-in. `clock` says how the
clock's push was found: `measured`, `within_grace`, `walk_limit` (a bound, the
body's "or later"), or empty when nothing waits (#201). Every `alert` carries
`metadata.fault`, its `kind`, so a change of fault reports at once; an `ok`
carries no metadata.

| `kind` | Means | Do |
|---|---|---|
| `ok` | live is `main`, behind only in what never runs, or behind in code for 8 h or less since the push | nothing |
| `lag` | behind in code for more than 8 h since the push (timed from that push's CI run); the body names `main`'s CI | deploy `main`'s tip, `~/broker/scripts/deploy.sh`; or, to keep the lag, silence it (below) |
| `off_main` | GitHub says live is not on `main`, or does not know it | deploy `origin/main`: a deploy never builds off `main`, so a hand-made link or a rewritten `main` is the likeliest cause |
| `unstamped` | live has no `REVISION` (`dev`), an unreadable or empty one (`unknown`), or one that is not a commit id; sent as `live: unknown`, the body says which | deploy again: the release is a broken one |
| `test` | `--test-alert`, by hand | the next run sends *has cleared* |

**GitHub silent** (a rate limit, a 5xx, a timeout) sends **no check-in** and
exits 1, so a long outage ends in `missing`, never a false `ok`. The record
says `checkin: null` and the body quotes GitHub. A 422 from co-status (a
template preview that failed, nothing recorded) or any answer but 202 is a
failed run too: exit 1, `checkin: failed: ...`, no retry; the next hour is it.

**`missing`** on `co-broker-drift` (2.5 h with no check-in) means the drift
check is not reporting: the timer is stopped, the node is down, the tailnet path
is gone, the key is wrong (`checkin: failed: 401 ...`), or GitHub was silent two
runs running. It says nothing about the Redis broker, which `co-broker` watches.

**Silencing a lag you mean to keep:** `sudo systemctl stop broker-drift.timer`,
and `start` it when the lag ends. `co-broker-drift` reads `missing` after
2.5 h, as intended: a silenced check should look silenced.

**Rolling back past #110** leaves the timer running a release with no
`src/broker/drift.py`: every run fails and the monitor goes `missing`. The
deploy never removes a unit; it says the drift units are not in the release.
Stop it with `sudo systemctl disable --now broker-drift.timer`, and enable it
again by hand after deploying forward, since the deploy enables it only the
first time it installs it.

**Budget:** GitHub is asked unauthenticated, as the deploy gate asks it: 60
requests an hour per address, shared with `scripts/deploy.sh`. A run costs 1 in
sync or behind in docs, 2 behind in code, and at most 10 past the grace. Past
that walk limit the clock is a bound, not a measurement: the body says "or later
... walk limit 8 reached", and the check-in's `clock` variable is `walk_limit`
(#201).

**No Redis.** The unit holds no Redis credential, loads no `EnvironmentFile=`,
and the module imports no Redis client, so `ACL LOG` cannot gain an entry from
it. `tests/deploy/test_drift_units.py` and `tests/test_drift.py` pin both.

### The key

The drift check presents `co-broker`'s production key, `co-broker-checkin`, the
one the probe sends from `/etc/broker/status.env`. `LoadCredential=` needs it
in a file of its own, `/etc/broker/status-checkin.key`, `0400 root:root`,
holding the key alone. Copy it inside the root shell, so the key is only ever a
shell variable and `printf`'s output, never an `argv` (`printf` and `[` are
builtins). The copy refuses unless the sourced value is the line's raw text: an
empty, quoted, `$`-expanded or repeated `STATUS_API_KEY=` could parse
differently here than under systemd's `EnvironmentFile=`, which is what the
probe sends:

```bash
sudo sh -c 'set -eu; umask 077
  set -a; . /etc/broker/status.env; set +a
  raw=$(sed -n "s/^STATUS_API_KEY=//p" /etc/broker/status.env)
  if [ -z "$raw" ] || [ "$raw" != "$STATUS_API_KEY" ]; then
    echo "status.env: STATUS_API_KEY is empty, quoted, expanded or repeated; nothing copied"; exit 1; fi
  install -m 0400 -o root -g root /dev/null /etc/broker/status-checkin.key
  printf "%s\n" "$raw" > /etc/broker/status-checkin.key
  if [ "$(tr -d "\n" < /etc/broker/status-checkin.key)" = "$raw" ]; then
    echo "status-checkin.key: matches status.env"; else echo "status-checkin.key: DIFFERS"; exit 1; fi'
sudo stat -c '%U:%G %a' /etc/broker/status-checkin.key      # root:root 400
```

The unit reads it at each start: nothing to reload. Absent, the unit's
`SetCredential=` fallback runs the check, logs `not sent: missing the
status-checkin-key credential`, and exits 1. The backup's `/etc/broker`
allowlist hides it from the backup, and the probe's user cannot read it (#121).

**Rotating `co-broker-checkin`** is four files, one source and three copies:
put the new key in `/etc/broker/status.env` (*The co-status check-in*, above),
then run the copy above again, which replaces `/etc/broker/status-checkin.key`
from it, then copy that file root to root over the other two, each `0600`:

```bash
sudo install -m 0600 -o root -g root /etc/broker/status-checkin.key /etc/cannobserv/disk-gc/checkin.key        # the disk GC's sensor (#127)
sudo install -m 0600 -o root -g root /etc/broker/status-checkin.key /etc/patching-hosts/status-checkin.key     # the patch-due check (#187)
```

Until all four are done, whichever of the probe, the drift check, the disk
sensor (`co-broker-disk-headroom`) and the patch-due check
(`co-broker-patch-due`) still presents the old key gets a 401, and its monitor
goes *missing* after its grace.

### Reading it, and the test alert

```bash
sudo systemctl start broker-drift.service             # one run now: drift check, kind, checkin: 202
                                                      # (OnUnitActiveSec=1h: the hourly run moves to now)
journalctl -u broker-drift -n 5 -o cat --no-pager
systemctl list-timers broker-drift.timer              # the next run

# co-status's view: last_checkin_at, last_status, last_variables, fault_key.
# The key reaches curl on stdin, never its argv.
sudo sh -c 'printf "X-API-Key: %s\n" "$(cat /etc/broker/status-checkin.key)" |
  curl -s -H @- http://status:9000/api/v1/monitors/01M5CVMEFPKRGP2Y48F7QTPP7D' | python3 -m json.tool

# One deliberate alert (kind: test, metadata.fault: test), asking GitHub nothing.
# A transient unit holding the same credential and the unit's own Environment=,
# since the key is root's alone. It reports at once, enabled or not; the next
# `systemctl start broker-drift.service` sends "has cleared".
sudo systemd-run --quiet --pipe --wait --collect -p DynamicUser=yes \
  -p LoadCredential=status-checkin-key:/etc/broker/status-checkin.key \
  -p "$(systemctl show -p Environment broker-drift.service)" -p WorkingDirectory=/srv/broker/live \
  /srv/broker/live/.venv/bin/python -m src.broker.drift --test-alert
```

No dev or test run may use the production key or this monitor id: co-status's
check-in route has no dry run, so a test `ok` resets the monitor's timer and a
test `alert` pages. The suite stubs both calls, and `tests/conftest.py` points
both destinations at nowhere for every test.

## The backup

`broker-backup.service` copies `dump.rdb`, verifies the copy with
`valkey-check-rdb` or `redis-check-rdb` (#102), gzips it, and creates
`gs://co-gcs-broker-backup/co-broker/<snapshot time>.rdb.gz` with
`if_generation_match=0` - never an overwrite, and the identity holds no
`delete`, so the bucket's 30-day lifecycle rule is the only thing that removes
a snapshot. It holds **no Redis credential**: the server rewrites `dump.rdb`
atomically at its `save` points, so the file is the interface.

It runs as `broker-backup` (#109), a static system user in no supplementary
group, with no capability. `/var/lib/valkey` is `0750 valkey:valkey`, so the
user cannot read `dump.rdb`; the unit's one `+` line, `install -p`, copies it
as root into the unit's `0700` runtime directory, and the user reads the copy.
The writer key and `/etc/valkey/broker-acl-passwords` arrive through
`LoadCredential=`. The `valkey` group is not an option: it holds write on
`dump.rdb` and on `/etc/valkey` (`2770`, the package's). Neither is `DynamicUser=`, under which the probe could not read `state.json`
(#22 B1). A missing key or passwords file is an empty credential, and a failed copy is no start failure: each fails inside the
run and is recorded, so the probe reports it on its next tick.

Each run also ships the service users' ACL digests, `<run time>.digests`, so a
rebuilt node re-admits every service without reissuing a password (broker#72).
A plaintext line in the passwords file fails the run; a digest is not a
credential. [RECOVERY.md](RECOVERY.md), *The backup*.

The probe reads the job's state file (`/var/lib/broker-backup/state.json`)
every tick and reports, in order of precedence: never completed a run; the last
attempt failed (with the error); the last success older than three hours. The
case where the job succeeds every hour while shipping the same stale file is
judged from the server instead - a `persistence` finding when `INFO
persistence` shows changes left unsaved for over three hours, or any of its
`*_status` fields not `ok` - because only the server can tell an idle broker
from one whose save points have stopped. A missing state *directory* means the
unit is not installed on this node and is not a finding. After a failed run the
state file's `outcome` is `failed`; the last success stays on record beside it,
which is what the staleness rule reads.

**A restored snapshot is ignored under `appendonly yes` unless it is staged as
the AOF base** - `python -m src.broker.restore` does that, and
[RECOVERY.md](RECOVERY.md) is the runbook around it.

**Why the file, and not `BGSAVE` or `valkey-cli --rdb`.** Both would need a
grant for this job and both fork the server; the file needs neither, is
consistent by construction (the server renames a complete temp file into
place, and a copy holding the old inode reads it to the end), and its freshness
is bounded by the `save` points and reported by the probe when they stop. If
the RPO ever needs tightening, `valkey-cli --rdb` under a user holding
`+sync +replconf` is the upgrade path; nothing else changes. A patch run does
`BGSAVE` first, so its recovery point is fresh: as `patching`, a login of its
own (CannObserv/broker#220). This job still holds none.

**Why create-only.** Overwriting an object needs `storage.objects.delete`, and
the identity does not hold it, so the history is append-only at IAM: a node
that is compromised can add snapshots and cannot destroy them.
`if_generation_match=0` says the same thing in code, and shipping the same
snapshot twice - an hour with no `save` point - is a 412 the job reports as
`unchanged`, a success. Retention lives in the bucket's lifecycle rule for the
same reason it does for replicator's temp store: the process that writes must
not be the process that can erase. Same property as replicator's replicate
writer, for the same reason.
