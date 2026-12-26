# ACL grants

Changing a grant, a password or a user on the running broker, and installing the
tracked ACL on a node. The users and their rules are
[deploy/redis-acl.conf](../deploy/redis-acl.conf); the order a new cluster or a
new service repeats is [ACL-CUTOVER.md](ACL-CUTOVER.md); this node's own three
passwords are [NODE-CREDENTIALS.md](NODE-CREDENTIALS.md).

Moved out of deploy/README.md in CannObserv/broker#230.

## Changing a grant, and the half of it that is not a command

The mechanism is deliberately live. An ACL that can only be changed by a
cohort-wide restart is an ACL nobody will dare tighten, which is the whole
reason the grants are in a separate `aclfile` rather than in `redis.conf`:

```bash
# $1 is the ACL user - acladmin, the probe's brokeradmin or patching. Each is a
# systemd-creds credential encrypted to this node, decrypted by root on demand
# with no prompt (broker#52). It reaches valkey-cli's ENVIRONMENT and never its
# argv - CannObserv/broker#47, and the reason no line here says `-u`.
cred() { sudo -n systemd-creds decrypt --name="broker-$1" "/etc/credstore.encrypted/broker-$1" -; }
# Refuses rather than connecting with an empty password: a failed decrypt would
# otherwise be a WRONGPASS naming the user in ACL LOG, the evidence log.
rcli() { local u=$1 p; shift
         p="$(cred "$u")" && [ -n "$p" ] || { echo "rcli: no credential for $u" >&2; return 1; }
         REDISCLI_AUTH="$p" valkey-cli --user "$u" -h localhost -p 6379 "$@"; }

rcli acladmin ACL SETUSER <user> <rule>   # applies now
rcli acladmin ACL SAVE                    # -> /etc/valkey/users.acl
# then mirror the same rule into deploy/redis-acl.conf, with its reason, and commit
```

What the grants enforce, from [STREAMS.md](STREAMS.md)'s inventory:

**The `Producer → consumer` column is enforced, not only documented.** Since
CannObserv/broker#14 each service holds a `+xadd` **selector** naming the
streams this column says it produces, plus the dead-letter queues it writes,
and a `+xtrim` selector, if any, naming no more than that - since
CannObserv/broker#41 archiver's, on `info.changes`, is the only one - and holds
neither command on its root permission set - where a Redis key pattern applies
it to every stream the service can name, including the ones it only reads. A row
that says **Never XTRIMmed** is enforced the same way: no `+xtrim` selector on
the instance names that stream (CannObserv/broker#34). The consumer half is
enforced the same way since CannObserv/broker#43: the four group commands
(`XREADGROUP`, `XACK`, `XAUTOCLAIM`, `XGROUP CREATE`) ride a **consume
selector** naming only the streams this column says the service consumes in a
group, so a producer cannot take delivery in its consumer's group and `XACK` the
entry away. Processor keeps them on its root, which names only the stream it
consumes and its own queue. The other three services' reads are selectors of
their own, on the streams each owner named; the three groupless tails
(`info.watch-status`, `info.registry`, `content.fetch-policy`) are reads, not
group commands. `tests/deploy/test_redis_acl.py` parses this column and that
phrase and asks redis to prove both halves, so a row changed in STREAMS.md without the
grant following fails a test rather than degrading a service quietly.

**Credentials never reach a command line.** `REDISCLI_AUTH` is the whole of it:
a `redis://user:<plaintext>@host` URL lands the secret in `argv`, readable from
`ps` by any local user for the life of the call, in root's shell history, and -
under `sudo` - in journald, which is what cost CannObserv/archiver#251 a
rotation. Verified on a scratch 7.0.15, and `valkey-cli` honours the same
variable: `REDISCLI_AUTH` authenticates identically and emits no "may not be
safe" warning, so a `--no-auth-warning` in a diff here is itself the tell that
the old form is back.
`tests/deploy/test_runbook_credentials.py` fails on either spelling.

**`ACL SETUSER` ADDS; it does not replace.** `-xadd`, `clearselectors` and the
like are how a rule comes *off*. The obvious shortcut - `ACL SETUSER <user>
reset <the whole line>` - works and costs something that is not obvious: `reset`
sets an explicit `sanitize-payload` flag that a user loaded from an aclfile does
not carry, `ACL SAVE` then writes it into `/etc/valkey/users.acl`, and
`test_live_acl_matches_tracked_acl.py` goes red on a difference that is
behaviourally nil (it is the default, stated; only `RESTORE` reads it, which no
user here holds). **There is no keyword that clears it** - verified on a scratch
7.0.15 - so the repair is `ACL DELUSER` and recreate, which terminates every
connection authenticated as those users. Done during broker#14, pipelined into
one `redis-cli` invocation so the gap was sub-millisecond: all three services
reconnected, `ACL LOG` recorded no denial, and no group lost its position. Cheap
here, but a disconnect is not nothing - prefer the delta rules, and keep `reset`
for the case where the whole line is being re-declared anyway.

**A password comes off by digest, and the plaintext is the fallback.** The same
"ADDS, does not replace" applies to `>secret`, so a rotation is two rules in one
`SETUSER` - and `#<64-hex>` / `!<64-hex>` are the forms of both that put no
*secret* on a command line. The digest is on it; the digest is not the
credential, which is the whole of the distinction. Verified on a scratch 7.0.15: `!<hash>` removes exactly that
password and keeps the others, `#<hash>` adds one that then authenticates, and
neither disturbs an `off` flag. The digest is
`printf %s "$pw" | sha256sum | cut -d' ' -f1` over the plaintext - the `cut`
is not optional, `sha256sum` prints `<hash>  -` and redis refuses the trailing
filename. For a user `/etc/valkey/broker-acl-passwords` holds by digest
(`__X_PW_SHA256__`), the old digest is that line's value:

```bash
rcli acladmin ACL SETUSER <user> "#<new-sha256>" "!<old-sha256>"   # rotate, no plaintext
rcli acladmin ACL SAVE
rcli acladmin ACL GETUSER <user>           # -> exactly one hash, and it is the new one
```

`>newsecret <oldsecret` is the plaintext spelling of the same pair. It is the
fallback, for the case where the digest is not to hand - not the default, and
on a rotation it is often not even available: a hash-only handoff leaves this
node holding no plaintext for that user at all (CannObserv/archiver#251).

**A rotation is not done until the passwords file says so,** or the next
re-render reinstates the old credential. For a **service** user the new line is
its digest, and a digest may sit on a command line; the old line's value,
plaintext or digest, is matched by `.*` and never spelled:

```bash
sudo sed -i 's/^__<USER>_PW\(_SHA256\)\?__=.*/__<USER>_PW_SHA256__=<new-sha256>/' \
    /etc/valkey/broker-acl-passwords     # GNU sed -i keeps the 0400 root:root
sudo grep -c '^__<USER>_PW_SHA256__=<new-sha256>$' \
    /etc/valkey/broker-acl-passwords     # -> 1; sed says nothing when no line matched
```

The three **node** users - `acladmin`, `brokeradmin` and `patching` (broker#220) -
have a digest line too, and one more place their password lives: the encrypted
credential `rcli`, the probe and a patch run authenticate from. Rotating one is four checked steps,
[NODE-CREDENTIALS.md](NODE-CREDENTIALS.md). `default`'s
line is the digest of a value nobody kept, and there is nothing to rotate.

`test_the_nodes_passwords_file_renders_the_credentials_that_are_live` renders
the node's file under `sudo -n` and compares every user's digest with
`ACL GETUSER`, so a forgotten line fails the suite rather than waiting for a
rebuild (CannObserv/broker#49). The service users `archiver`, `watcher` and
`replicator` are held by digest alone since 2026-09-23; nothing on this node
needs their plaintext. `processor` never had a plaintext here: its
handoff was hash-only (CannObserv/broker#75), and `provisioner`'s is
(CannObserv/broker#78) - the shape a service minted since
the backup refuses plaintext lines takes - [ACL-CUTOVER.md](ACL-CUTOVER.md),
step 1. The three operator lines joined on 2026-09-29 (broker#52).

**The third line is the one that gets skipped.** Until broker#11 nothing
checked it, and it rested on someone remembering four times: eleven corrections
during the broker#2 cutover, step 4 of the restart window, and broker#9's key
pattern. `tests/deploy/test_live_acl_matches_tracked_acl.py` now compares every
tracked user's rules against the running broker, loading the tracked file into
the throwaway server the parse tests already spawn (the node's engine) - a byte comparison
is out, because `ACL SAVE` rewrites in Redis's canonical form (`#<sha256>` for
passwords, the rule string reordered, `-@admin` folded into `-@dangerous`).
This is the ACL's counterpart to reading `maxmemory` back through `CONFIG GET`.

**The second line gets skipped too, and a restart is where it shows.** Memory
is not the file: an `ACL SETUSER` mirrored but never saved passes the
comparison above, then reverts when the broker restarts. On the node, the same
module reads the broker's `aclfile` through `sudo -n` - digests and rules only,
nothing `ACL SAVE` writes is a credential - loads it into a second throwaway
server, and compares every tracked user's rules *and* digests with the live
ACL (CannObserv/broker#54).

It runs as `acladmin` since broker#52, the operator's credential decrypted
through `sudo -n`; until then it cost the probe's `brokeradmin` a
`+acl|getuser` that put every digest behind a credential readable without sudo.
One limit, deliberate:

- **It enumerates now**, which the probe's grant never could: `ACL USERS`
  catches a user the tracked file never declared, idle or not. `CLIENT LIST`'s
  `user=` and the saved file each still catch what they did - who is connected,
  and what a restart would load.
- **It cannot see a grant that is wrong in both places.** Both real ACL bugs
  in this epic were exactly that. Where a grant has a derivable source, prefer
  a test over the source - `test_replicator_can_name_every_dedupe_namespace`
  derives the dedupe namespaces from co-core's command taxonomy, and that is
  what caught broker#9.

### Removing a user

Three writes, in this order, and the passwords line is the one that gets
forgotten: render-acl.sh ignores a line whose placeholder the tracked file no
longer carries, so nothing fails while the line sits there - except
`test_the_nodes_passwords_file_names_only_declared_users` - and the backup ships
it hourly as the digest of a user no rebuild creates.

```bash
rcli acladmin ACL DELUSER <user>          # -> (integer) 1; drops its connections
rcli acladmin ACL SAVE
# then delete its stanza from deploy/redis-acl.conf, commit, and push
sudo sed -i '/^__<USER>_PW\(_SHA256\)\?__=/d' /etc/valkey/broker-acl-passwords
sudo grep -c '^__<USER>_PW' /etc/valkey/broker-acl-passwords   # -> 0
```

The tracked file goes before the passwords line, not after. A rebuild renders
main's tracked file over the newest shipped digests, and a placeholder with no
line is the one mismatch render-acl.sh refuses. An extra line, the other way
round, renders. `citest` went this way on 2026-10-06 (CannObserv/broker#53).
Rehearse the `DELUSER` on a throwaway server loaded from the tracked file first,
as any grant change.

## Installing the ACL users

```bash
# passwords file, 0400 root:root, one line per placeholder, every one a digest
# since broker#52 - nothing on this node holds a Redis password in plaintext:
#   __ARCHIVER_PW_SHA256__=<64-hex>       one only its service holds (broker#49)
#   __ACLADMIN_PW_SHA256__=<64-hex>       one this node authenticates as, from
#                                         /etc/credstore.encrypted/broker-acladmin
# `__X_PW__=<plaintext>` still renders - for the interval a new service's
# password waits to be handed off - and the live suite fails while one exists.
# Every user renders as #<sha256>; the output carries no plaintext.
sudo deploy/render-acl.sh /etc/valkey/broker-acl-passwords \
    | sudo install -m 0640 -o root -g valkey /dev/stdin /etc/valkey/users.acl
# then, in the restart window, add `aclfile /etc/valkey/users.acl` to valkey.conf
```

### The cutover order, and why only step 1 needs the window

**`default` is the sharp edge, in both directions.** Omitting it from an aclfile
silently makes it `nopass` - an anonymous client is served while `CONFIG GET
requirepass` still returns the password, which is R2 arriving as a side effect
of turning on the mechanism meant to prevent it. And setting it `off` at the
first load locks out every service still on `default:`, because that restart
lands before any of them has moved onto its own credential. So on this cluster
the file went in reading `on` with the then-current password, retiring it was
the last step rather than the first, and **the tracked file now says `off`** -
and since broker#52 grants no read command and no operator command, behind the
digest of a value nobody kept. Its one grant, writes on keys, is the AOF
replay's (broker#101). It still carries a password, because `off` is a flag that
leaves the password set intact, and a line with none would be `nopass` the
moment anything flipped it `on`. A new cluster repeats the order: `on` with the
shared grants for the first load, migrate, then the tombstone live.

1. **In the window** - install `/etc/valkey/users.acl`, add `aclfile` to
   `valkey.conf` (and `databases 1` only after a `BGREWRITEAOF` - see the
   runbook's step 1a-bis), restart. Nothing changes for any service:
   every URL still says `default:` and `default` still has the same password.
   Confirm the tailnet wait fired, `NRestarts=0`, and that an anonymous
   `valkey-cli` is refused.
2. **Rolling, no window** - flip each service's URL to its own credential, one
   at a time, verifying each before the next.
3. **Rolling** - flip the probe's `BROKER_REDIS_URL` to `brokeradmin` (the
   user alone; the password is the unit's encrypted credential since
   broker#52).
4. **Live** - `ACL SETUSER default off` then `ACL SAVE`, run as **`acladmin`**,
   the operator user that exists because `+acl` would otherwise belong to
   nobody once `default` is off, freezing every grant on the broker
   permanently. Done 2026-09-10; `default` became a tombstone, and the
   window's commands `acladmin`'s, on 2026-09-29 (broker#52). Widening any
   grant afterwards is done the same way. See `docs/ACL-CUTOVER.md` step 4.

Steps 2 to 4 are reversible and need no restart, which is the point of putting
the irreversible-feeling step last. And all three participants classify `NOPERM`
as transient, so a grant that is too narrow degrades to a backing-off publisher
rather than dead-lettering valid events - bought deliberately (archiver#193
Phase 1, replicator#82) and the reason a wrong rule here is recoverable.

## The ACL users need a restart, and that was not obvious

`aclfile` is an **immutable** config. `CONFIG SET aclfile` fails with "can't set
immutable config", so turning it on costs one restart of an instance every
service depends on. Everything *after* that is live - `ACL SETUSER` applies
immediately and `ACL SAVE` persists - which is why a separate file still beats
`user` lines in `redis.conf`: an ACL that can only be changed by a cohort-wide
restart is an ACL nobody will dare tighten.

The alternative is `ACL SETUSER` plus `CONFIG REWRITE`, which needs no restart
and does **not** destroy this repo's delimited block (checked, rather than
assumed - the comments survive and the users land in a generated section below
them). It is still the worse option: it splits the ACL's source of truth across
a file this repo only partly tracks, and `CONFIG REWRITE` normalises unrelated
directives (`dir` and `logfile` get rewritten), which the live-config test would
then see as drift.

So the ACL cutover rode broker#5's window on 2026-09-10, and `databases 1` a
second one that day, after the `BGREWRITEAOF` it needs first
([INCIDENT-2026-09-10.md](INCIDENT-2026-09-10.md)).

Two things the tracked file cannot be written without knowing, both found by
`tests/deploy/test_redis_acl.py` loading it into a throwaway server rather than
by reading it:

- **An aclfile permits no comments and no blank lines.** Redis aborts startup
  on one - and refuses the *whole file*, not the offending line. `render-acl.sh`
  strips them, so the reasoning can live with the rules where it belongs.
- **`+client|setinfo` loads only on an engine that has `CLIENT SETINFO`.**
  7.0 refused the grant, and with it every user; it arrived with Valkey 7.2 in
  #85's window, for archiver, watcher, replicator, processor and acladmin -
  not `brokeradmin`, whose probe sends none since #102, nor provisioner.
  `redis-acl.conf`, *+client|setinfo FOR EVERY CLIENT THAT SENDS IT*.
