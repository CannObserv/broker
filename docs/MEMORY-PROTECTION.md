# Memory protection

What the `maxmemory` cap does to the producers on this instance when it is
reached, why the policy beside it is `noeviction` and not an eviction
policy (CannObserv/broker#9), how to change the cap, and what defends the bus
from this node's dev tooling.

The cap and the policy themselves are in [../deploy/redis.conf.broker](../deploy/redis.conf.broker);
what the bus-health probe does with both - the 75% warning and the
`eviction-policy` finding - is [BUS-HEALTH.md](BUS-HEALTH.md).

Moved out of BUS-HEALTH.md on 2026-09-22, when it ran past the per-doc
context budget. It was there because CannObserv/broker#1 R5's answer had no
other home in this repo, not because it describes the probe. The cap and the node's
defences came from deploy/README.md in CannObserv/broker#230.

## Behaviour under the `noeviction` cap - broker#1 R5's three producers, and Processor

CannObserv/broker#1 R5 asked whether the cap protects the broker at the cost of
breaking its clients. It does not: **R5's three producers - Archiver, Watcher
and Replicator - survive `OOM command not allowed`, and none of them drops or
dead-letters.** Measured against scratch instances at `maxmemory 1mb`, never
against this broker - the cap is instance-wide, so forcing it here would be an
outage. That covers the streams each published at R5; a stream added since
carries its own verdict in [STREAMS.md](STREAMS.md)'s column, and several read
"not yet shown under `OOM`". Processor, the fourth `+xadd` user, joined after R5 and survives it by
its reclaim path: [`content.derived`: retries by reclaim](#contentderived-retries-by-reclaim).

Per-stream answers are in the `Producer durability under OOM` column of [STREAMS.md](STREAMS.md).
Three broker-level facts came out of that work and belong here rather than in
any one participant's repo:

**Only `denyoom` commands are refused, which makes an OOM a *publishing*
incident rather than a total one.** `XADD` and `SET` are refused; `XREADGROUP`,
`XACK`, `XAUTOCLAIM`, `XPENDING`, `XRANGE`, `XREAD`, `XLEN`, `EXISTS` and
`PING` are all admitted at the cap. So consumers keep draining their backlogs
throughout, which is why every loop re-arms instead of wedging, and why the
bus-health probe keeps reporting - every command it issues is on the admitted
side.

**`XGROUP CREATE ... MKSTREAM` is `denyoom`; `XGROUP CREATE` against an
existing key is not.** A cold boot into a latched cap therefore succeeds
wherever the stream already exists and fails at `ensure_group` only where it
does not. First-boot hazard only, and it self-heals when the cap clears - but
it presents as a service that will not start rather than as a memory incident.

**OOM is a threshold, not a latch**, and the client's argument buffer counts
toward `used_memory` when a `denyoom` command runs. So at the boundary a large
entry can be refused and free enough on the error reply to put usage back under
the cap, and a naive fill-then-probe sees `XADD` succeed two commands after it
was refused. Anyone reproducing this should fill to the first refusal, then
lower `maxmemory` below the current `used_memory` so the state holds still.

### `content.derived`: retries by reclaim

The `Producer durability under OOM` cell for `content.derived` in
[STREAMS.md](STREAMS.md), moved here when that file passed its context budget
again (CannObserv/broker#114). **Retries by reclaim - NOPERM shown here, OOM
stated** (CannObserv/broker#75, the way CannObserv/watcher#245 and
CannObserv/replicator#19 stated theirs).

A planned rehearsal on 2026-10-04 withheld Processor's grant on this stream for 112 s: the refused publish left the command pending, and the reclaim published `processing_complete` 659 s after delivery, at attempt 1, with no strike and no dead letter (`deploy/redis-acl.conf`, the processor stanza). The same path covers `OOM`: Processor classifies `OOM command not allowed` on this `XADD` as transient, publishes nothing and leaves the `content.process` entry pending, and the reclaim **re-runs** the extraction - deterministic, into a write-if-absent store - rather than re-publishing a cached result, so no dedupe key. A re-run after an `XADD` that landed and an `XACK` that did not publishes the fact twice; Watcher's consumer keeps the first terminal fact per `command_id` and drops later ones (CannObserv/watcher#325, `81e4083`). Not shown on this broker: the first traffic (2026-10-03) met no `OOM`. Processor showed it on a scratch 7.0.15 under these grants with `maxmemory 1` (broker#75), and rehearsing it here would refuse every participant's writes, not only Processor's

## The streams `maxmemory` alone bounds

Moved out of [STREAMS.md](STREAMS.md), whose rows say **No retention cap**, when
it passed its context budget again (CannObserv/broker#114).

**A row that says No retention cap is a fact about behaviour, not about
grants** (CannObserv/broker#60). Nothing trims the ten `content.*` streams
or the headless-Watcher pair, `info.watch-events` and `info.watch-check`:
no producer passes a `maxlen` (CannObserv/watcher#317, CannObserv/replicator#106;
the processing pair has none by contract, CannObserv/broker#62, nor have
`content.persist`, `content.capture` and `content.media`, CannObserv/broker#64, #114, #185, nor a fact Watcher publishes,
CannObserv/watcher#327, nor `info.watch-check`'s issuer, CannObserv/archiver#370) and archiver's
trim allowlist is `info.changes` alone (CannObserv/archiver#239).
`maxmemory` is their only bound, so the probe gives them no `XLEN` threshold -
`test_the_probe_and_the_inventory_agree_on_which_streams_have_no_cap`, in
`tests/deploy/test_redis_acl.py`, pins the phrase to exactly the rows the probe leaves
unthresholded. All of them but `content.derived` are
also **Never XTRIMmed**: CannObserv/broker#41 took Watcher's and Replicator's
`+xtrim` off, never issued (CannObserv/watcher#327, CannObserv/replicator#119),
so no selector names any of them. No selector names `content.derived` either;
its row keeps the phrase off because a cap there would ride its producer's
publish. Whether each stream gets a cap is its
producer's call, filed on its producer's repo - `content.replicate`'s is
CannObserv/archiver#267.

## `noeviction` is load-bearing beyond refusing writes

**Replicator's `replicator:cmd:*` keys are the only volatile keys on this
instance.** Every other tenant writes streams, and a stream never carries a TTL.
So under any `volatile-*` policy - `volatile-lru`, `volatile-ttl`,
`volatile-random` - that one namespace is the *entire* eviction candidate set,
and memory pressure would evict precisely it and nothing else: every stream,
every consumer group and every PEL left intact, and every issuer none the wiser.

The two failure modes are not comparable, and the worse one is the one that
looks safer:

| | `noeviction` at the cap | any `volatile-*` at the cap |
|---|---|---|
| What happens | the `denyoom` write is refused | replicator's dedupe keys are deleted |
| How it presents | `OOM command not allowed`, instance-wide | **nothing** - eviction is not an error anyone sees |
| What it costs | producers retry through it; R5's three verified (broker#1 R5), Processor by its reclaim path | a TTL window of duplicate fetches against live origins |
| How you learn | immediately, from every producer's journal | from the origins, or not at all |

So "evict something rather than refuse writes" - the obvious change to reach for
under memory pressure - buys a silent failure in exchange for a loud one, and
picks the one namespace on the instance nobody would choose to lose. If a future
tuning pass moves off `noeviction`, that trade has to be made deliberately, and
`allkeys-*` is not the escape either.

**Archiver's argument against it is the sharper one: silence**
(CannObserv/archiver#234). Eviction takes a whole key, so `info.registry` comes
back with the next delta but not its replay-from-`0-0` floor, and a consumer
booting before the next snapshot converges to a partial set and **reports
success**. [LOSS-DETECTION.md](LOSS-DETECTION.md) flags the reset after the fact; the wrong answer is
in the consumer. The dedupe keys cost re-work; this costs correctness.

All three claims are checked rather than trusted, and the third is the one
that matters at 3am:

- `test_tracked_config_sets_an_explicit_nonzero_maxmemory` pins the policy in
  the tracked config, with the hazard in the failing test's own docstring so
  whoever changes it deliberately reads why;
- `test_the_dedupe_keys_are_the_only_volatile_keys_on_the_instance` pins the
  keyspace claim against the live broker: the day a second service writes a key
  with a TTL is the day this section stops being true;
- **the probe reports a wrong policy every tick**, which is what closes the gap
  the other two leave. A `CONFIG SET maxmemory-policy volatile-lru` is live and
  persisted nowhere, so until this check existed the only detector was a test
  suite someone had to remember to run on the node. The finding names the
  family, because the two fail differently, as above.

## `maxmemory` is load-bearing, not decoration

`noeviction` with the default `maxmemory 0` is *inert*: there is no ceiling to
refuse writes at, so an untrimmed stream never produces the retryable write
errors the "a stream broker must never evict" reasoning assumes - it grows until
the kernel OOM-killer takes `valkey-server`, costing the whole broker plus an
AOF-replay restart (CannObserv/archiver#128). The explicit cap converts that
into bounded, instance-wide `OOM command not allowed` errors.

**Those errors are only survivable because archiver classifies them as
transient.** `_TRANSIENT_PUBLISH_ERRORS` in
`CannObserv/archiver:src/core/changes/publisher.py` retries through them instead
of dead-lettering valid events. The cap and that classification are one decision
now made in two repositories with no test spanning them; each side names the
other in a comment. **Do not change either alone** (archiver#193 R5).

**The cap changes the failure mode for every producer, not just archiver's.**
Once it is reached, `XADD` is refused instance-wide - Watcher's `content.fetch`
and Replicator's `content.blobs` included. Archiver rides that out because its
outbox retries indefinitely; **each other producer's durable retry is its own
property.** A producer that publishes straight from a request handler with no
outbox will *drop* on OOM. The current answers are the `Producer durability under OOM` column
of [STREAMS.md](STREAMS.md) and *Behaviour under the `noeviction` cap* above.

AOF needs no separate cap: `auto-aof-rewrite-percentage 100` /
`auto-aof-rewrite-min-size 64mb` self-bound the file at roughly 2x the dataset,
so bounded retention bounds the AOF. The independent exposure is fork/COW at
rewrite time, which `maxmemory` also caps.

## Changing the cap

Prefer applying it live - no restart, no dropped client connections - then
persist it in both places:

```bash
# `cred` and `rcli` as defined in docs/ACL-GRANTS.md, "Changing a grant".
rcli acladmin CONFIG SET maxmemory <value>  # applies now
sudo sed -i 's/^maxmemory .*/maxmemory <value>/' /etc/valkey/valkey.conf
sed -i 's/^maxmemory .*/maxmemory <value>/' deploy/redis.conf.broker
```

**`CONFIG SET` is `acladmin`'s, and only since broker#52.** This line handed the
probe's own `BROKER_REDIS_URL` straight to `redis-cli` until CannObserv/broker#47
swept the credential out of `argv`, and that URL is `brokeradmin`, which never
held `CONFIG SET` - so it was a `NOPERM` from the 2026-09-10 cutover and nothing
said so. Until #52 raising the cap then meant `ACL SETUSER default on`, the
`CONFIG SET`, and `off` again; the operator holds the command by name now, and
`default` holds nothing.

Pass the value **exactly as the config file spells it** - `CONFIG SET` accepts
the same unit suffixes, so there is no byte conversion to get wrong.

**Raising it moves two more files.** `valkey-server.service.d/memory.conf` holds
`MemoryLow=` at twice the cap, and `system.slice.d/broker-memory.conf` at least
that plus tailscaled's; `test_memory_protection.py` fails until both follow.
Both apply live:

```bash
sudo install -m 0644 deploy/valkey-server.service.d/memory.conf /etc/systemd/system/valkey-server.service.d/memory.conf
sudo install -m 0644 deploy/system.slice.d/broker-memory.conf /etc/systemd/system/system.slice.d/broker-memory.conf
sudo systemctl daemon-reload                     # no restart; read back /sys/fs/cgroup/.../memory.low
```

`CONFIG SET` is not persisted (no `CONFIG REWRITE`), which is what keeps the
tracked file authoritative, and it can drift the running broker from that file
in either direction. Three checks cover the gap from different sides:
`test_live_broker_matches_tracked_config.py` compares the running values against
this repo, each participant's `check_redis_floor.sh` reads `maxmemory` at its own
service start (warn-only), and the bus-health probe reports `maxmemory 0` as a
finding every tick.

## The node's defences against dev tooling

CannObserv/broker#21. On 2026-09-16 the then-2 GB node ran out of memory under
dev tooling (broker#17). Nothing was OOM-killed. The kernel failed **atomic** allocations in `kswapd0`,
`tailscaled` and `ksoftirqd`, so the bus's network path degraded while every
process stayed alive, and the probe was silent for most of an hour. The VM is 8
GB now; these defences are the part that does not depend on size, and these
things about this node shaped them:

- **Dev tooling runs in `init.scope`, not `user.slice`.** exe.dev's agent starts
  sessions itself, so VSCode Server and Claude Code are outside any slice
  systemd can cap. A `user.slice` `MemoryMax=` contains nothing here - which is
  why the defences are protection for what matters (`MemoryLow=`), a reserve
  (`vm.min_free_kbytes`) and a kill order, not a limit on what does not.
- **cgroup2 has no `memory_recursiveprot`.** A service's protection is capped by
  its slice's, and `system.slice` defaults to 0. Check
  `/sys/fs/cgroup/system.slice/valkey-server.service/memory.low`, not
  `systemctl show`, which reports the configured value either way.
- **exe.dev's own processes sit at `oom_score_adj` -1000; its sessions no
  longer do.** `exe-init` runs there, and nothing can kill it. It has served SSH
  itself since `c65bfed` (running since 2026-11-26); `sshd` ran beside it at
  -1000 until then, and is checked only where it still runs (broker#154).
  Until broker#71 every session process inherited it too - VSCode Server,
  `claude`, SocratiCode's `npx` - an `exe-init` bug exe.dev confirmed, so neither
  killer could take the processes that exhausted the node in broker#17. The fixed
  `exe-init` (`14fd603`) went in on 2026-10-06, and sessions read 0. The kernel's
  order measured that day: the user `systemd` and `(sd-pam)` (adj 100, ~734, a
  few MiB), then `claude` (690), `MainThread` (683), `node`, `npm exec`, then the
  small daemons at ~666, and the bus last. `test_live_sessions_are_killed_before_the_bus`
  pins it, and fails if a session reads -1000 again.
- **earlyoom stays installed and disabled.** broker#58 disabled it when it could
  reach only small daemons: anything above -1000 whose `oom_score` stays above 0
  after `--avoid` - the session `dbus-daemon`, `(sd-pam)`, cron, polkitd, logind,
  timesyncd and journald (at -250 it still scores 502, 202 after `--avoid`) -
  tens of MiB, journald's evidence included. Since broker#71 `--prefer` reaches
  dev tooling (a 2026-10-06 dry run ended on `MainThread`), but the kernel
  already takes it before the bus, and it stays off by the operator's decision of
  that date. What it would add is acting at `-m` available instead of at
  exhaustion. Its config is kept current: `systemctl enable --now earlyoom` is
  the whole change.
- **The bus is out of earlyoom's reach and near-last for the kernel.** A unit at
  the default adj 0 reads ~667, which `--avoid` only takes to ~367, so as first
  installed earlyoom's dry run would have killed tailscaled and redis-server.
  Both run at -900 now (the engine as `valkey-server` since #85): `oom_score` under 300, so `--avoid` puts them below the
  badness-0 victim earlyoom starts each scan with, and never picks. Not -1000,
  so the kernel's own OOM killer still has a restartable victim instead of a
  panic that `kernel.panic = 0` turns into a hung node. Its order, measured
  2026-09-24: every small daemon, then `tailscaled` (~72), then `redis-server`
  (~68) - the network path before the bus - with only the system `dbus-daemon`
  (~67, also -900) behind them. Check the order with
  `earlyoom --dryrun -d -m 99,99 -s 100,100 <the regexes>`, which kills nothing,
  and read its `new victim` lines, not the badness column.
- **earlyoom's regexes carry no backslash.** The unit runs
  `earlyoom $EARLYOOM_ARGS`, which systemd splits on whitespace, stripping quotes
  and dropping a backslash for the character after it: `\.` would arrive as `.`.
  When it runs, `journalctl -u earlyoom -b` prints both regexes at start - read
  them there.

**`vm.overcommit_memory = 1`, and the warning it answers (broker#26).** Redis
logs `WARNING Memory overcommit must be enabled!` at every start on any value
but 1 - `checkOvercommit`, `src/syscheck.c` - and step 1d of the restart runbook
walks a reader straight into it. On this kernel that warning is **inert**, which
is the whole reason the setting is cheap: measured with untouched private
anonymous mappings on 6.12.93, mode 0 granted 7.29 GiB (more than
`MemAvailable`, ~6.3 GiB) and refused only 8.75 GiB (`MemTotal` + 1 GiB). Mode 0
here does not consider free memory at all, there is no swap, and a fork commits
at most redis's own private memory, which `maxmemory` bounds - so it could not
have refused a save or an AOF rewrite at any dataset size the cap allows. The
jemalloc issue the warning cites is about mode **2**; jemalloc's own
`os_overcommits_proc` treats 0 and 1 alike.

What the change costs is where a too-large allocation fails: at first touch,
as an OOM kill in the order above, rather than up front with `ENOMEM`. That only
reaches a process asking for more than the whole machine at once - and if that
process is dev tooling, which neither killer can take, the kill lands on the
daemons and then the bus instead. **The running server keeps its warning** - it
is logged at start, so the log goes quiet at the next restart, not now. And
**re-measure after a kernel change**: "mode 0 ignores free memory" is this
kernel's behaviour, not a guarantee.

**One VSCode Server build at a time.** After the 2026-09-16 reboot two builds
ran side by side, about 300 MiB of dev baseline for nothing. When the client
updates, close the old window rather than leaving both connected.

`tests/deploy/test_memory_protection.py` pins all of it: the reserve's floor,
overcommit at the value redis asks for, redis's protection against twice the
tracked cap, the slice covering its children, the bus's score out of earlyoom's
reach, both regexes against the real process names and systemd's split, and -
on this node - installed parity, every tracked sysctl key read back from
`/proc/sys`, the host class (exe.dev's roots at -1000, every `--prefer` match
above it and ranked ahead of the bus), and earlyoom stopped and disabled.
