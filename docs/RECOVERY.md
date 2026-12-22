# Recovery: losing `co-broker`

Runbook for CannObserv/broker#4. What is backed up, how, what it costs, and how
to rebuild the node from it. The restore is rehearsed by
`tests/deploy/test_backup_restore_rehearsal.py` against the node's engine
(`valkey-server` since #85) on every test run, and by hand against a real object: the dated record is
[archive/RECOVERY-REHEARSALS.md](archive/RECOVERY-REHEARSALS.md).

---

## What is exposed

`/var/lib/valkey` is the only copy of:

- every stream's entries;
- **every consumer group's `last-delivered-id`** and PEL - the messages
  delivered and not yet acked;
- replicator's `replicator:cmd:*` expiring state - the namespace, not one
  segment of it: there is one per command stream, and naming only `fetch` is
  the mistake broker#9 corrected in the ACL. Inventoried in
  [NON-STREAM-KEYS.md](NON-STREAM-KEYS.md).

A group's position is recoverable from nowhere else. A restore keeps it (the
snapshot holds the groups; `restore.py` creates none). Losing the data outright
re-provisions processor's, watcher's and replicator's groups at `ensure_group`'s
default `$`, silently skipping everything between the lost position and the
tail - the failure broker#1 went to some length to avoid during a *planned*
migration, arriving unplanned. Archiver and provisioner re-create theirs at `0`
(provisioner's claim, CannObserv/provisioner#43). And
a single-purpose node's loss presents as an idle cluster: participants connect,
find nothing, and log nothing interesting.

`appendonly yes` protects against a process restart, not against the disk.
The AOF history is also shorter-lived than it looks: every rewrite collapses it
into a fresh base, on its own past `auto-aof-rewrite-min-size 64mb` and by hand
in [RESTART-WINDOW.md](RESTART-WINDOW.md)'s step 1a-bis, and the incr file
holds only the writes since. The 2026-09-10 incident was recovered by replaying
a history no rewrite had yet collapsed; that was margin, not design.

---

## The backup

| | |
|---|---|
| **What** | the server's own `dump.rdb` - rewritten atomically at its `save` points (`3600 1`, `300 100`, `60 10000`), so a copy at any moment is a consistent point in time |
| **When** | hourly - `broker-backup.timer`, `OnCalendar=hourly`, five minutes of jitter, `Persistent=true` so a reboot's missed tick still runs |
| **Where** | `gs://co-gcs-broker-backup/co-broker/<snapshot time>.rdb.gz` - the prefix is the hostname - and the ACL digests beside it as `<run time>.digests` (below) |
| **Named by** | the snapshot's own `ctime`, the aux field the save writes into the file, as `20260910T153511Z`. A listing reads as a timeline and the newest name is the newest data |
| **Verified** | `valkey-check-rdb`, else `redis-check-rdb`, on the private copy before anything is uploaded - the format, every record, the CRC64 trailer. A file that fails is refused. Valkey's first: it reads 7.0's RDB v10, and 7.0's rejects Valkey's v11 (#102) |
| **Described** | object metadata: `snapshot_at`, `sha256`, `size_bytes`, `redis_version`, `rdb_version`, `keys`, `source_host` - readable without downloading. `redis_version` is the file's `valkey-ver` or `redis-ver`, one key for both engines (#102) |
| **Retained** | 30 days, by the **bucket's lifecycle rule**. The node's identity cannot delete |
| **RPO** | the backup interval plus the save interval: under two hours worst case, about an hour typically |
| **Credential** | `/etc/broker/co-broker-backup.json` (0400 root:root), handed to the job's `broker-backup` user as a credential at start (#109), `roles/storage.objectCreator` + `roles/storage.objectViewer` on that one bucket. **No Redis credential** - the job reads files, and a digest is not one (below) |
| **Watched by** | the probe: `backup` findings (never completed, last attempt failed, last success too old) and `persistence` findings (`rdb_last_bgsave_status` and friends, and changes left unsaved for over three hours - the case where every hourly backup is the same stale file, judged from the server because only it can tell idle from broken), both reaching co-status through the check-in |

It holds no opinion on the AOF (never shipped - point in time is the contract),
on configuration (this repo is the copy), or on secrets (step 0).

**The ACL digests ship beside each snapshot** (CannObserv/broker#72): the
service lines of `/etc/valkey/broker-acl-passwords`, sorted, as
`<run time>.digests`. They cannot be reproduced, because each service holds its
own plaintext, and they are what re-admits it. The reasoning is in
`src/broker/backup.py`'s docstring. What an operator needs:

- **The node users never ship.** A rebuild mints `acladmin`, `brokeradmin`,
  `patching` and `default` fresh and appends them (step 2).
- **A plaintext line fails the run, commented or not.** The error names a line,
  never a value, and says the snapshot already shipped. The `backup` finding
  reports it.
- **A digest is not a credential**, because `AUTH` takes the plaintext. That
  rests on each plaintext being high-entropy (40 alphanumerics,
  [ACL-CUTOVER.md](ACL-CUTOVER.md) step 1). A hash-only handoff minted
  service-side (CannObserv/archiver#251) is as strong as that service chose.
  Whoever reads the bucket reads the digests.
- **The newest set is the greatest name.** Every run creates one, so the
  30-day rule never reaches it. `--list` and `--latest` never offer one.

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

**Why root.** `/var/lib/valkey` is 0750 `valkey:valkey` and `dump.rdb` is 0660,
so the reader is root or a member of the `valkey` group - and the group holds
*write* on the live snapshot. Root confined by the unit's sandbox is the safer
of the two: `ProtectSystem=strict` makes the filesystem read-only except the
state directory and a private `/tmp`, and the only capability left is the one
that reads. Verified before the credential existed: the unit reads the
snapshot, runs the checker, compresses, reaches GCS, and can write nothing of
Redis's.

---

## The trap: a restored RDB is ignored under `appendonly yes`

broker#4 said a restored snapshot "needs the AOF directory removed for it to
be read at all". It is the other way round, and the difference is an empty
broker that looks like a successful restore.

**Redis 7 with `appendonly yes` loads the AOF manifest and nothing else.** A
`dump.rdb` beside an absent `appendonlydir` is not read: the server starts
empty, logs `Creating AOF base file ... on server start`, and writes a fresh
base over the silence. `tests/deploy/test_backup_restore_rehearsal.py` pins
that behaviour so a Redis upgrade that changes it is noticed rather than
assumed.

So the snapshot has to *become* the base of a multi-part AOF. That is all
`src/broker/restore.py` does:

```
/var/lib/valkey/appendonlydir/
    appendonly.aof.1.base.rdb    <- the snapshot, byte for byte
    appendonly.aof.1.incr.aof    <- empty
    appendonly.aof.manifest      <- file appendonly.aof.1.base.rdb seq 1 type b
                                    file appendonly.aof.1.incr.aof seq 1 type i
```

Redis recognises the base by its `REDIS` magic, loads it, opens the incr file,
and the next write appends there. Every stream and every group's position and
PEL come back exactly, and every TTL comes back as its absolute expiry - a key
whose expiry passed during the outage is gone, correctly. The rehearsal asserts
each one.

`restore.py` refuses to touch an existing `appendonlydir`. Moving one aside is
the operator's decision, made by hand, because the directory it would replace
may be the better copy.

---

## Rebuilding the node

### 0. What must exist outside the node

**The ACL digests are in the backup** since CannObserv/broker#72, and step 2
restores them. Without them, a rebuild updates four services on four hosts. A
password-manager copy is optional, and nothing checks that it is current.

None of the rest are in the backup, and the runbook stops without them. Keep
them in the operator's password manager; nothing in this repo ships them
anywhere.

| Secret | Path on the node | Mode | Why the value matters |
|---|---|---|---|
| the probe's env | `/etc/broker/.env` | 0640 root:exedev | `BROKER_REDIS_URL` (`redis://brokeradmin@...`, the user alone); nothing else since #144 (`GOOGLE_APPLICATION_CREDENTIALS` was the retired wheelhouse sync's, removed 2026-11-12; the probe's unit still unsets it) |
| the co-pypi reader | `/etc/broker/co-pypi-reader.json` | 0640 root:exedev | `scripts/co-pypi.sh` mints the index token from it; every build's `uv sync` needs that token (#144) |
| the co-status check-in | `/etc/broker/status.env` | 0400 root | the monitor id is node-agnostic; the same monitor continues |
| the drift check's key | `/etc/broker/status-checkin.key` | 0400 root | the same key as `status.env`, copied from it (`deploy/README.md`, *The drift check*); not a second secret to keep |
| the disk sensor's key | `/etc/cannobserv/disk-gc/checkin.key` | 0600 root | the same key again, copied root to root from the drift check's (#127, [HOST-DISK.md](HOST-DISK.md)); not a second secret to keep |
| the patch-due check's key | `/etc/patching-hosts/status-checkin.key` | 0600 root | the same key again, copied the same way (#187); `install-due.sh` reads `key_file_ok: false` on any other mode or owner; not a second secret to keep |
| the backup writer | `/etc/broker/backup.env` + `/etc/broker/co-broker-backup.json` | 0400 root | also what the **restore** reads with - `objectViewer` lists and downloads |

**Not on the list, deliberately** (CannObserv/broker#52): `requirepass`, which the
install mints and which authenticates nobody; `default`'s password, which is the
digest of a value nobody kept; and the node credentials in
`/etc/credstore.encrypted/`, which are encrypted to the old node's host key and
could not be decrypted here. A rebuild mints `acladmin`, `brokeradmin` and
`patching` fresh and a new tombstone digest for `default` -
[NODE-CREDENTIALS.md](NODE-CREDENTIALS.md) - because nothing off the node authenticates as any of them.

Plus the tailnet: services connect to `broker` by name, so the new node
joins as `broker` under `tag:broker` once the old one is removed to free the
name, then gets the same address before step 3
([NETWORK-PATHS.md](NETWORK-PATHS.md#the-address-on-a-rebuild)), all
in the Tailscale admin console.

### 1. The VM

Same distro family, **Ubuntu's `valkey-server` 7.2.x** (#85), never
`valkey-redis-compat` - a newer server loads an older RDB; an older one refuses
a newer (the object's `rdb_version` metadata says which it is; 10 is Redis 7.0,
11 is Valkey 7.2). `sudo apt-get install valkey-server` starts a default-config
server; **stop it** before touching `/var/lib/valkey`.

```bash
sudo systemctl stop valkey-server
sudo ls -la /var/lib/valkey       # a default-config dump.rdb is fine; no appendonlydir yet
```

### 2. The repo, the config, the secrets

Everything in `deploy/README.md`'s *Install* section, in order: restore the
secrets at the paths and modes above, then the repo and its venv. Install
also makes the `broker-backup` user (#109), before step 6's deploy, whose
forced backup run fails without it:

```bash
bash scripts/co-pypi.sh uv sync --locked --group dev
```

Then a release to run `restore` from, and the passwords file from the bucket.
The newest digests are what you want, whichever snapshot step 3 stages: rolling
data back is not rolling back who is admitted. The file is created 0400 and
never overwritten:

```bash
sudo install -d -o root -g root -m 755 /srv/broker
~/broker/scripts/deploy.sh --build-only     # "built <sha12> (--build-only)"
sudo sh -c 'set -a; . /etc/broker/backup.env; set +a
  /srv/broker/releases/<sha12>/.venv/bin/python -I -B -m src.broker.restore --digests /etc/valkey/broker-acl-passwords'
```

**Steps 2 and 3 run that release as root, not `live`** (#122): `live` comes
with step 6's deploy, whose forced backup run would ship this default-config
`dump.rdb` as the newest snapshot, the one `--latest` takes. `--build-only`
switches, installs and backs up nothing (`deploy/README.md`, *Deploying*).
`-I -B`: no caller's `PYTHONPATH` or user site, no bytecode written.

The prefix defaults to the hostname. On a VM not named `co-broker`, pass
`--prefix co-broker` here and in step 3, and set `BROKER_BACKUP_PREFIX=co-broker`
in `backup.env` for restores and, since the unit reads no env file (#109), in
`sudo systemctl edit broker-backup.service` under `[Service]` as an
`Environment=` line, so later backups continue the same history.

It prints what it restored, then the lines a rebuild mints: `default`'s
tombstone (one printed line), then the node credentials
([NODE-CREDENTIALS.md](NODE-CREDENTIALS.md), "On a new or rebuilt node").
Then append `redis.conf.broker` with a freshly minted `requirepass`, and
render and install the ACL file. After that come the drop-in and the wait
script, the units, and then the memory protection (broker#21).

Do not start `valkey-server` yet. `appendonly yes` is now in its config, and
started empty it would create the fresh base the trap above describes.

### 3. The data

```bash
sudo sh -c 'set -a; . /etc/broker/backup.env; set +a
  /srv/broker/releases/<sha12>/.venv/bin/python -I -B -m src.broker.restore --list'          # newest first
sudo sh -c 'set -a; . /etc/broker/backup.env; set +a
  /srv/broker/releases/<sha12>/.venv/bin/python -I -B -m src.broker.restore --latest --into /var/lib/valkey'
```

`--object <name>` for a specific snapshot rather than the newest; `--file
<path>` for one already on disk (`.rdb` or `.rdb.gz`). The command prints what
it staged and the three lines to run next:

```bash
sudo chown -R valkey:valkey /var/lib/valkey/appendonlydir
sudo chmod 0750 /var/lib/valkey/appendonlydir && sudo chmod 0640 /var/lib/valkey/appendonlydir/*
sudo systemctl start valkey-server
```

### 4. Verify the positions, not the key count

```bash
cred() { sudo -n systemd-creds decrypt --name="broker-$1" "/etc/credstore.encrypted/broker-$1" -; }
# Refuses rather than connecting with an empty password: a failed decrypt would
# otherwise be a WRONGPASS naming the user in ACL LOG, the evidence log.
rcli() { local u=$1 p; shift
         p="$(cred "$u")" && [ -n "$p" ] || { echo "rcli: no credential for $u" >&2; return 1; }
         REDISCLI_AUTH="$p" valkey-cli --user "$u" -h localhost -p 6379 "$@"; }

# The server's own log is the file, not the journal (docs/RESTART-WINDOW.md, 1d).
sudo grep -E 'loaded from base file|Creating AOF base|DB index' /var/log/valkey/valkey-server.log | tail -5
rcli acladmin INFO keyspace                         # db0:keys=N,expires=M - the rule is below

GROUPED="content.fetch content.revisions content.artifacts content.replicate content.blobs
         content.persist content.process content.derived
         info.watch-events info.watch-check content.capture content.media"   # test-pinned; each must come back
for s in info.changes info.registry info.watch-status content.fetch-policy $GROUPED; do
    printf '%-22s %s\n' "$s" "$(rcli acladmin XLEN "$s")"
done
for s in $GROUPED; do
    echo "== $s"; rcli acladmin XINFO GROUPS "$s"       # last-delivered-id, pending, lag
done

# Only where a `pending` count above is non-zero and does not fall - any stream
# and group from that loop. Per entry: who holds it, its idle time, and how many
# times it has been delivered, which no XINFO reply carries (CannObserv/broker#32):
rcli acladmin XPENDING content.fetch replicator.fetch - + 10
```

`DB loaded from base file appendonly.aof.1.base.rdb` in the log is the
line that says the snapshot was read. `Creating AOF base file` is the line
that says it was not - stop, the directory is wrong.

The key count is a bound, not an equality. `keys` is at most the object's
`keys` metadata (`restore --list` prints it), short by exactly the
`replicator:cmd:*` guards whose expiry passed between the snapshot and
now - and the base loads those before the expiry cycle removes them, so for a
second after start the count can read higher than it will settle at. After an
outage longer than a guard's TTL, `expires` is 0, and that is correct:
replicator refetches those commands unguarded, which is what a guard expiring
means. The checks that must be exact are the `XLEN` and `XINFO GROUPS` lines.
(`DBSIZE` is granted to no user, and is not needed.)

### 5. What the participants see

Whether they reconnect on their own depends on how long the node was gone:
replicator absorbs about 64 minutes at the floor, then leaves its unit `failed`
for an operator, and the others have no established bound
(`docs/NETWORK-PATHS.md`, *Recovery is bounded*). So before calling it done,
confirm each `user=` in `CLIENT LIST` and each group at its stream's tip.
Once they are back:

- **Entries published after the snapshot are gone from the bus.** Archiver's
  outbox has already marked them published, so nothing re-emits them; the
  facts survive only in archiver's database. That is the RPO.
- **Group positions roll back consistently** with the entries, so nothing is
  skipped and nothing is double-delivered beyond the PEL.
- **Create no group by hand.** Each consumer creates its own; one created
  first keeps its position, so a `$` there, made while provisioner is down,
  makes it skip silently (CannObserv/broker#97). Broker runs no reset: no
  broker user holds `+xgroup`.
- **PEL entries are redelivered** through each consumer's `XAUTOCLAIM`, which
  is what the PEL is for.
- **Watcher's LWW streams** republish their full set within five minutes.
- **Replicator's `replicator:cmd:*` guards** that lapsed during the outage
  are gone, correctly (step 4).

### 6. Close out

```bash
sudo systemctl enable --now broker-bus-health.timer broker-backup.timer
# No live link yet (#107): deploy, reusing step 2's release if main has not moved.
# The timer first: a deploy refuses to wait on a probe whose timer is off (#122).
readlink /srv/broker/live || ~/broker/scripts/deploy.sh
sudo systemctl start broker-backup.service && journalctl -u broker-backup -n 3 -o cat --no-pager
set -a; . /etc/broker/.env; set +a
uv run pytest tests/deploy -rs         # the only skips: test_redis_acl.py's unassigned-DLQ rows, and step 7's conf
```

Both units run `live` (#107, #108): a run before the deploy fails at `chdir`,
never a wrong backup. The deploy's forced run is the first good one.

The first probe tick after the timer starts should be `finding_count: 0`; the
`stream-reset` check will not fire, because `entries-added` on a restored
stream is whatever the snapshot recorded and the probe's own state file was
lost with the node.

### 7. The check-ins the deploy does not install

The disk GC and the patch-due check come from the vendored skills. Their
monitors read *missing* until each is reinstalled, a host step the owner
approves (#189). Both skills are in the submodule: `bash .skills/doctor.sh` in
`~/broker` first.

- **Disk GC:** [HOST-DISK.md](HOST-DISK.md), *The disk GC*. Install from the
  skill's pin, write `disk-gc.conf` from *The config* before the report-only
  run, then the timers. The monitor and key carry over.
- **Patch-due:** the skill's `references/due.md`, *Turning it on*, steps 4-6,
  from `~/broker`'s top directory, never a worktree, whose path the unit
  would pin (#187):

  ```bash
  sudo bash skills/patching-hosts/scripts/install-due.sh --host co-broker --config /home/exedev/broker/.skills/patching-hosts
  sudo bash skills/patching-hosts/scripts/patch-due.sh --host co-broker --print
  ```

  Enable `patching-hosts-due.timer` at `ok` or `due`. The run record
  (`/var/backups`) went with the old node, so anything pending reads `no-run`:
  the catch-up run first.

---

## Same node, lost data

When the node is fine and the data is not - a wipe, a bad restart - the AOF
may be the better copy, and the incident in `docs/RESTART-WINDOW.md` was
recovered exactly that way. Check it first:

```bash
sudo systemctl stop valkey-server
sudo valkey-check-aof /var/lib/valkey/appendonlydir/appendonly.aof.manifest
```

If it is intact and holds what was lost, a restart replays it and this runbook
is not needed. If not, move it aside - **never delete it** - and continue from
step 3:

```bash
sudo mv /var/lib/valkey/appendonlydir "/var/lib/valkey/appendonlydir.$(date -u +%Y%m%dT%H%M%SZ)"
```

---

## Verifying a backup by hand

```bash
sudo sh -c 'set -a; . /etc/broker/backup.env; set +a
  /srv/broker/live/.venv/bin/python -I -B -m src.broker.restore --list'       # newest first, with keys and sha256
sudo sh -c 'set -a; . /etc/broker/backup.env; set +a
  /srv/broker/live/.venv/bin/python -I -B -m src.broker.restore --latest --into /tmp/rehearsal'
sudo chown -R "$(id -u)" /tmp/rehearsal       # staged as root; the throwaway server runs as you
valkey-check-rdb /tmp/rehearsal/appendonlydir/appendonly.aof.1.base.rdb  # \o/ RDB looks OK! \o/  N keys read, M expires
sha256sum /tmp/rehearsal/appendonlydir/appendonly.aof.1.base.rdb         # == the sha256 `--list` printed for it
valkey-server --port 6399 --bind 127.0.0.1 --dir /tmp/rehearsal --appendonly yes --save '' \
    --daemonize yes --pidfile /tmp/rehearsal/pid --logfile /tmp/rehearsal/log
sleep 1; grep -E 'loaded from base file|Creating AOF base' /tmp/rehearsal/log   # the first line, never the second
valkey-cli -p 6399 INFO keyspace
for s in ${GROUPED:?step 4 above}; do
    echo "== $s"; valkey-cli -p 6399 XINFO GROUPS "$s"
done
valkey-cli -p 6399 SHUTDOWN NOSAVE; rm -rf /tmp/rehearsal   # nothing left listening, nothing left on disk
```

The throwaway server holds a copy of production data, unauthenticated, on
loopback; the last line is not optional.

The state file the job writes is `/var/lib/broker-backup/state.json`; the
probe reads it every ten minutes and its `backup` finding is what turns a
silent failure into an alert. Its `revision` is the code the last run was, on
success or failure: a release's `REVISION`, `dev` from a checkout, or `unknown`
for a release whose file is unreadable or empty (broker#105).

---

## Provisioning the bucket and the writer

**Done 2026-09-10**: the bucket `co-gcs-broker-backup` and its writer
`co-broker-backup`, in project `co-gcs`. The block that made both, as run and
kept for the next cluster (its last command mints a writer key, the one below):
[archive/RECOVERY-BUCKET-PROVISIONING.md](archive/RECOVERY-BUCKET-PROVISIONING.md).
The bucket's location and lifecycle rule are readable only from a workstation
with `roles/storage.admin`, by that record's `describe`.

Two predefined roles rather than replicator's custom one, because the backup
needs no `update`: `objectCreator` is `create` alone, `objectViewer` is `get`
and `list`, and nothing in either deletes or overwrites. Leave the bucket's
soft-delete default (seven days) in place - on a backup bucket it is a second
safety net against an administrator's mistake, not litter. Versioning off.

On the node:

```bash
sudo install -m 0400 -o root -g root co-broker-backup.json /etc/broker/co-broker-backup.json
sudo systemctl enable --now broker-backup.timer
sudo systemctl start broker-backup.service && journalctl -u broker-backup -n 3 -o cat --no-pager
```

`/etc/broker/backup.env` names that path and the bucket for the restore; the
unit takes the key as a credential, as the `broker-backup` user *Install* makes (#109).

---

## What this does not cover

- Anything written after the newest snapshot: the RPO above.
- The AOF's history. Point in time is the contract.
- The secrets other than the ACL digests, the tailnet identity, and the
  policy that admits the node - the operator's, listed in step 0 so they are a
  checklist rather than a discovery.
- The participants' own state. Their databases and stores are theirs.
- Losing the *path* to the node rather than the node. The tailnet relay (DERP)
  is a third-party dependency, measured as a boot-time transient and accepted:
  [NETWORK-PATHS.md](NETWORK-PATHS.md), *Risk: the tailnet relay (DERP) -
  accepted*.
