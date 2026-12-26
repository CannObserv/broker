# Node credentials - `acladmin`, `brokeradmin` and `patching`

The three users something on this node authenticates as: the operator (and the
deploy tests), the probe, and the patch run's save (CannObserv/broker#220).
Since CannObserv/broker#52 no such password exists in plaintext at rest. Each is
a `systemd-creds` credential in `/etc/credstore.encrypted/` (`0700 root`), named `broker-<user>` and encrypted
with the host key `/var/lib/systemd/credential.secret` (created on first use;
this VM has no TPM). The passwords file carries each one's digest, for the
render. Root decrypts on demand - `cred`, under *Loading the helpers* below - with
no prompt; the probe's unit decrypts `broker-brokeradmin` into its own
`$CREDENTIALS_DIRECTORY` for each tick, and the patching-hosts skill decrypts
`broker-patching`, the key file its knob names, for each command it sends.

**What that buys, and what it does not.** Root on this node can decrypt any,
and so can `exedev`, which has passwordless sudo; nothing on this node could
change that without taking sudo away. What it removes is the plaintext in a file
- the thing that gets copied, grepped, backed up or read into an agent's
context, which is how CannObserv/archiver#251 happened - and host-bound
ciphertext is useless off the node. The host key sits on the same disk
(`systemd-creds` says "not located on encrypted media"), so an image of the disk
carries both. While a probe tick runs, systemd also grants the unit's `User=`
read on its decrypted copy, in RAM, never on disk. Since #121 that is
`broker-bus-health`, a user of the unit's own, so no other unprivileged
account's process can read it for that second ([deploy/broker-bus-health.service](../deploy/broker-bus-health.service)).

**Rotate one** - on exposure, not on a schedule. Run it as a script (`bash
rotate.sh`); it defines its own helpers, and refuses any `u` but these users
before its first write. It is not where `cred`/`rcli` load from: that is
*Loading the helpers*, below. It adds before it retires, as #46's
rotation did, and checks each write before the next, so a failure at any step
leaves the old password working. That matters most for `acladmin`, the only
`+acl` user: losing its credential means editing `users.acl` and a cohort-wide
restart. Nothing puts the value on a command line (CannObserv/broker#47):

```bash
set -euo pipefail
u=acladmin                                 # or brokeradmin, or patching
cred() { sudo -n systemd-creds decrypt --name="broker-$1" "/etc/credstore.encrypted/broker-$1" -; }
# Refuses rather than connecting with an empty password: a failed decrypt would
# otherwise be a WRONGPASS naming the user in ACL LOG, the evidence log.
rcli() { local u=$1 p; shift
         p="$(cred "$u")" && [ -n "$p" ] || { echo "rcli: no credential for $u" >&2; return 1; }
         REDISCLI_AUTH="$p" valkey-cli --user "$u" -h localhost -p 6379 "$@"; }
digest() { printf %s "$1" | sha256sum | cut -d' ' -f1; }
mint() { (set +o pipefail; LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 40); }
# The target, checked here rather than beside u=: an extraction from cred() never
# ran that line, and eval'd, this exit ends the caller's shell (broker#132).
case "${u:-}" in acladmin|brokeradmin|patching) ;; *) echo "rotate: set u to acladmin, brokeradmin or patching" >&2; exit 1 ;; esac
C=/etc/credstore.encrypted/broker-$u
OLDH="$(digest "$(cred "$u")")"
NEW="$(mint)"; [ "${#NEW}" -eq 40 ] || { echo "minted ${#NEW} chars, want 40"; exit 1; }
NEWH="$(digest "$NEW")"

# 1. ADD the new password; both authenticate until 4. Checked live, because
#    valkey-cli's exit status does not say whether the reply was an error.
rcli acladmin ACL SETUSER "$u" "#$NEWH" >/dev/null
rcli acladmin ACL GETUSER "$u" | grep -qx "$NEWH" || { echo "1: not live"; exit 1; }
[ "$(rcli acladmin ACL SAVE)" = OK ]
# 2. The credential - the value on a pipe, printf being a builtin. The old
#    ciphertext stays as $C.old until 4 has run.
printf %s "$NEW" | sudo systemd-creds encrypt --name="broker-$u" - "$C.new"
unset NEW
[ "$(digest "$(sudo -n systemd-creds decrypt --name="broker-$u" "$C.new" -)")" = "$NEWH" ]
sudo chmod 0400 "$C.new" && sudo cp -p "$C" "$C.old" && sudo mv "$C.new" "$C"
# 3. The digest line the render reads.
sudo cat /etc/valkey/broker-acl-passwords \
    | awk -F= -v k="__${u^^}_PW_SHA256__" -v h="$NEWH" '$1==k {print k "=" h; next} {print}' \
    | sudo install -m 0400 -o root -g root /dev/stdin /etc/valkey/broker-acl-passwords.new
sudo grep -qx "__${u^^}_PW_SHA256__=$NEWH" /etc/valkey/broker-acl-passwords.new \
    || { echo "3: no __${u^^}_PW_SHA256__ line to replace"; exit 1; }
sudo mv /etc/valkey/broker-acl-passwords.new /etc/valkey/broker-acl-passwords
# 4. RETIRE the old one - as the new credential, which proves it for acladmin.
rcli acladmin ACL SETUSER "$u" "!$OLDH" >/dev/null
[ "$(rcli acladmin ACL GETUSER "$u" | grep -cE '^[0-9a-f]{64}$')" -eq 1 ]
[ "$(rcli acladmin ACL SAVE)" = OK ]
sudo rm "$C.old"
```

For `brokeradmin` the next tick simply authenticates with the new credential
(`systemctl start broker-bus-health.service` to see it now). For `patching`,
`rcli patching PING` is the check: it proves the login and saves nothing.
Between 1 and 4 the live suite is red by design - `test_every_tracked_user_still_carries_a_password`
counts two against one - and after 4 it holds all three places to each other:
`test_each_node_credential_authenticates_its_user` and
`test_the_nodes_passwords_file_renders_the_credentials_that_are_live`.

**On a new or rebuilt node, mint rather than restore.** No copy of these
passwords exists off the node, and none needs to: nothing off the node
authenticates as these users, and a rebuilt node has a new host key that could
not decrypt the old credential anyway (RECOVERY.md). Run this **after** the
passwords file exists - on a rebuild, `restore --digests` from the bucket
(RECOVERY.md step 2, broker#72); on a new cluster, [ACL-CUTOVER.md](ACL-CUTOVER.md)
step 1's `install`, which truncates it - and before the first render. It
appends, so neither source may carry these lines already; the backup never
ships them. It refuses a credential that exists: on a running node, rotate that
one instead. If a rebuild's mint stopped partway, remove the last user's
credential and its line, if it got one, and run it again for the names left.

```bash
set -euo pipefail
mint() { (set +o pipefail; LC_ALL=C tr -dc 'A-Za-z0-9' < /dev/urandom | head -c 40); }
sudo install -d -m 0700 -o root -g root /etc/credstore.encrypted
for u in acladmin brokeradmin patching; do
    C=/etc/credstore.encrypted/broker-$u
    if sudo test -e "$C"; then echo "mint: $C exists" >&2; exit 1; fi
    NEW="$(mint)"; [ "${#NEW}" -eq 40 ] || { echo "minted ${#NEW} chars, want 40"; exit 1; }
    printf %s "$NEW" | sudo systemd-creds encrypt --name="broker-$u" - "$C"
    sudo chmod 0400 "$C"
    echo "__${u^^}_PW_SHA256__=$(printf %s "$NEW" | sha256sum | cut -d' ' -f1)" \
        | sudo tee -a /etc/valkey/broker-acl-passwords >/dev/null
    unset NEW
done
```

**A new node user on a running node** (`patching` was the first,
CannObserv/broker#220): that block with the new name alone in `for u in`, then
its tracked rules live, then the login checked with a command it holds:

```bash
u=patching
D="$(sudo sed -n "s/^__${u^^}_PW_SHA256__=//p" /etc/valkey/broker-acl-passwords)"
[ "${#D}" -eq 64 ] && rcli acladmin ACL SETUSER "$u" on "#$D" resetchannels +ping +info +bgsave +lastsave
rcli acladmin ACL SAVE
rcli "$u" PING                             # -> PONG
```

The user joins `NODE_USERS` in `src/broker/backup.py` in the same change. Until
that is deployed, each hourly run ships the new digest as a service's, so deploy
as soon as it merges.

## `requirepass` belongs to no user

It accepts plaintext only, so it is the one Redis secret-shaped value left on
disk, in `/etc/valkey/valkey.conf` (`0640 valkey:valkey`). Since CannObserv/broker#52
it is a random value minted at install and kept nowhere else ([deploy/README.md](../deploy/README.md), *Install*),
and it authenticates nobody: the aclfile's `default` line overrides it while the
aclfile loads, and `default` is a tombstone besides. Its only job is the
last-resort restart with `aclfile` commented out, where it keeps `default` from
being `nopass`; whoever makes that edit is root, and writes a fresh one in the
same edit. `test_requirepass_is_nobodys_password` holds both the running value
and the file's to that, by digest.

Until #52 it was `default`'s password, in three plaintext places -
`/etc/redis/broker-acl-passwords`, `/etc/redis/broker-password` and this
directive - and the reason `/etc/redis/broker-password` existed. That file is
gone.

## Rotating `__DEFAULT_PW__` - retired

Retired by CannObserv/broker#52.

It was four writes, and they ran once: on 2026-09-23, as `acladmin`, after the
credential every service held before the cutover leaked into archiver's
journald (CannObserv/archiver#251, CannObserv/broker#46). That credential was
also the break-glass for every restart window, because opening one meant
`ACL SETUSER default on` - so one leaked string was also every future window's
key. The procedure is in [ACL-CUTOVER.md](ACL-CUTOVER.md)'s history, before a567fa5.

On 2026-09-29 #52 retired it instead of rotating it again. The window's commands
moved to `acladmin`; `default` lost every grant; its password became the digest
of a value nobody kept; `/etc/redis/broker-password` was shredded; and
`requirepass` was re-minted to belong to no user. There is nothing left to
rotate: the digest is of a value nobody has, and the tombstone would grant no
read command and no operator command if it were found. Since
CannObserv/broker#101 it holds `%W~* +@write -@dangerous`, which the AOF replay
re-checks `MULTI` blocks against while loading; `deploy/redis-acl.conf`, the
`default` stanza.


The rest of the cutover - the passwords, the dry run, each service onto its own
user, and *What `CONFIG GET requirepass` does not tell you* - is
[ACL-CUTOVER.md](ACL-CUTOVER.md).

## Environment

`/etc/broker/.env` (`root:exedev`, `0640`) carries:

- `BROKER_REDIS_URL` - what the probe connects to:
  `redis://brokeradmin@localhost:6379/0`, **the user alone**. The password is
  the unit's `LoadCredentialEncrypted=` credential (broker#52), and a password
  put back here would override it - redis-py lets the URL win - and be readable
  by the account again; `tests/deploy/test_bus_health_units.py` reads this file
  for one, verdict only. The username is
  load-bearing twice over: the empty-username form means `default`, which is
  disabled since 2026-09-10, and even while it worked it **failed** for
  `redis-cli`, which sends a two-argument `AUTH "" <password>`, so every shell
  tool degraded silently while the services looked green
  (CannObserv/archiver#195). `localhost` rather than `broker`, because this
  probe runs *on* the broker and `redis.conf` binds loopback as well as the
  tailnet address, deliberately.
Nothing else. `GOOGLE_APPLICATION_CREDENTIALS`, the `co-pypi-reader` key's
path for the wheelhouse sync #144 retired, was removed from the node's file
2026-11-12: `scripts/co-pypi.sh` names its own key. The unit still unsets it, so
putting it back ([CI.md](CI.md), *A pre-#144 commit*) reaches no probe; the
probe runs a release whose venv was resolved at build, so nothing resolves at
start (CannObserv/broker#37, #107).

The probe holds **no** database credential, joins **no** consumer group, and
inherits no variable from `/etc/broker/.env` that it does not read. All three
are asserted by `tests/deploy/test_bus_health_units.py`; the last one against
the live file, so a variable added there on the node fails it.

`/etc/broker/status.env` (`0400 root:root`, **optional**) carries the check-in
credential - see [NODE-UNITS.md](NODE-UNITS.md), *The co-status check-in*.

`/etc/broker/status-checkin.key` (`0400 root:root`) carries the same key alone,
for the drift check's `LoadCredential=` - see [NODE-UNITS.md](NODE-UNITS.md),
*The drift check*.

`/etc/broker/backup.env` (`0400 root:root`) carries `BROKER_BACKUP_BUCKET` and
the `GOOGLE_APPLICATION_CREDENTIALS` path of the **writer** key. Every
`restore` in [RECOVERY.md](RECOVERY.md) reads it as root, and
so does the #108 backup unit a switch back restores. The current unit reads no
env file (#109): it names the bucket itself and takes the key as a
credential, so the file keeps naming the key's own path. Not in
`/etc/broker/.env`, and the reason cuts both ways: that file is readable by
`exedev`, which must not hold a credential that can write to the backup
bucket; and the backup must not inherit a Redis URL it has no use for.
`BROKER_BACKUP_PREFIX` is optional and defaults to the hostname; the unit
takes it from a drop-in, `sudo systemctl edit broker-backup.service`.

## Loading the helpers

`cred` and `rcli`, for a read outside a runbook: the operator's, or an agent's.
Each runbook that needs them carries its own copy - RESTART-WINDOW.md,
RECOVERY.md step 4, ACL-GRANTS.md, and the rotation above - so each stays
copy-paste whole on a rebuilt node. `tests/deploy/test_runbook_helpers.py` holds
every copy byte-identical to the one below.

Load them from here, in `~/broker`, by this recipe and no other. It prints what
it will define before it defines it:

```bash
h="$(sed -n '/^# broker-helpers: begin$/,/^# broker-helpers: end$/{p;/^# broker-helpers: end$/q;}' docs/NODE-CREDENTIALS.md)"
printf '%s\n' "$h"
eval "$h"
```

Why here, and why last (broker#132). On 2026-10-30 (#128) an extraction of
the rotation's copy ran past `rcli()`, and `eval` ran the rotation with `u`
empty. This range starts on a line nothing else carries and quits on the
sentinel, and past the sentinel is the end of the file. The rotation's guard is
the second line of defence, not the first; the test runs this recipe as written.

```bash
# broker-helpers: begin
cred() { sudo -n systemd-creds decrypt --name="broker-$1" "/etc/credstore.encrypted/broker-$1" -; }
# Refuses rather than connecting with an empty password: a failed decrypt would
# otherwise be a WRONGPASS naming the user in ACL LOG, the evidence log.
rcli() { local u=$1 p; shift
         p="$(cred "$u")" && [ -n "$p" ] || { echo "rcli: no credential for $u" >&2; return 1; }
         REDISCLI_AUTH="$p" valkey-cli --user "$u" -h localhost -p 6379 "$@"; }
# broker-helpers: end
```
