# How each participant reaches this broker

Where each participant runs, the measured latency between it and this node,
the path each number was taken on, and the one risk that path carries. Who
produces and consumes each stream is [STREAMS.md](STREAMS.md). Both halves
moved out of it when it ran past the per-doc context budget: the measurements
first (CannObserv/broker#14 review, finding 8), the participant table on
2026-10-07.
How each rides out a broker outage came from
[RESTART-WINDOW.md](RESTART-WINDOW.md) on 2026-10-15, for the same reason.
This node's own public DNS, which rides on tailscaled, is here too (#159), and
how a rebuild keeps this node's address (#193).

## Participants, hosts and paths

Where each participant runs, and how its packets reach this broker. The four
live nodes are in `pdx` since 2026-09-15, which closes the cross-region interval
broker#1 R6 made unavoidable (CannObserv/broker#8). Processor's VM is a
fifth, consuming since 2026-10-02 (CannObserv/broker#75, which re-homed the
role #62 had declared for Observo): `co-processor`, on the tailnet as
`tag:processor` since 2026-09-29, admitted to `tag:broker` on 6379 by a policy
rule the same day. It runs Tailscale with `--accept-dns=true` since
CannObserv/processor#8, so its bus URL names the broker as `broker`, like the
other three.

Provisioner's is a sixth, consuming since 2026-10-12 (CannObserv/broker#78):
`co-provisioner`, on the tailnet as `provisioner`, `tag:provisioner`, since
2026-10-07, admitted to `tag:broker` on 6379 by a policy rule the same day. Its
`PING` as `provisioner` answered that evening; its consumer connected about
20:34Z on 2026-10-12, once the Tailscale feed was registered
(CannObserv/archiver#317), and created `provisioner.revisions` at `$`. From
`co-broker` the path was relayed before any traffic - 20 of 20 via DERP (sea),
p50 16 ms, 2026-10-07 - and direct once the consumer ran, as `co-processor`'s
went.

| Service | Tailnet node | VM | Region | Tailnet address | Path to broker |
|---|---|---|---|---|---|
| `archiver` | `archiver` | `co-registrar` | pdx | `100.109.138.101` | direct |
| `watcher` | `watcher` | `co-watcher` | pdx | `100.66.24.24` | direct |
| `replicator` | `replicator` | `co-replicator` | pdx | `100.114.136.20` | direct |
| `processor` | `co-processor` *(consuming since 2026-10-02, CannObserv/processor#1)* | `co-processor` | not recorded | `100.110.22.56` | direct - a hairpin through the exe.dev NAT both VMs share, both ways since the service runs (CannObserv/processor#15, *Latency, with the path beside every number* below) |
| `provisioner` | `provisioner` *(consuming since 2026-10-12, CannObserv/broker#78)* | `co-provisioner` | pdx | `100.105.197.95` | direct, `via 44.253.177.50:41641` from here since the consumer runs; DERP (sea) before it |
| broker | `broker` | `co-broker` | pdx | `100.97.91.19` | - |

**This table is checked against the live broker.** `CLIENT LIST` reports each
connection's peer address and `user=`, so a participant that moves reconnects
from an address this table does not name and
`test_every_connected_participant_is_where_the_docs_say` goes red on the node
until the row follows. A host table here has rotted silently before: the one in
[ACL-CUTOVER.md](ACL-CUTOVER.md) kept watcher in `lax` and replicator on
watcher's VM for days after both had moved.

The measured latency from each participant, the path beside every number, and
the accepted DERP risk: the two sections after the next.

## The address on a rebuild

The broker row's `100.97.91.19` is the one address this node's own config pins.
Participants reach `broker` by name and would follow a new address; three
tracked configs would not (#193):

- `deploy/valkey-server.service.d/broker.conf`, the `ExecStartPre=` wait: on
  any other address it exits 1 after 90 s, and `valkey-server` never starts.
- `deploy/redis.conf.broker`, the `bind`.
- `.skills/patching-hosts`, the tailnet `health` line every patching step checks.

So a rebuild keeps the address (operator, 2026-12-16), in
[RECOVERY.md](RECOVERY.md)'s step 0:

1. In the Tailscale admin console, remove the old machine, so the name `broker`
   is free.
2. On the new node, join as `broker` under `tag:broker`. No runbook here covers
   the join itself.
3. In the console, edit the new machine's IPv4 to `100.97.91.19`. "You can also change the
   IPv4 address of a node at any time by an admin in your tailnet"
   (https://tailscale.com/kb/1304/ip-pool, in beta). No API or CLI route is
   documented.

Then confirm on the node, before step 3 starts `valkey-server`:

```bash
tailscale ip -4                                         # -> 100.97.91.19
grep -A1 -F -- '|-- 100.97.91.19' /proc/net/fib_trie    # -> a "/32 host LOCAL" line: the wait's own check
```

Tailscale lists an admin's change among the cases where a node "gets a new IP
address when it rejoins a tailnet"
(https://tailscale.com/kb/1033/ip-and-dns-addresses), so the node may hold the
old address until it reconnects. If it does, `sudo systemctl restart tailscaled`
and confirm again: nothing on the bus runs before step 3 (not rehearsed).

**If the console will not assign it, the rebuild stops there.** Whether a
removed machine's address is free at once is not documented. Moving the three
configs to a new address is the operator's call (#193, option 2), not a runbook
step: it changes tracked files and the tests that pin them,
`tests/deploy/test_installed_redis_config_matches_repo.py`.

## Latency, with the path beside every number

Record the path, not only the milliseconds. A relayed path has no warm case to
converge on - it does not improve with traffic - so a number without its path
reads as a tuning question when it is a topology one.

Client-side, from each participant's own host, as its own ACL user:

| Participant -> broker | Cold: fresh TCP + `AUTH` + `PING`, p50 | Warm `PING`, p50 | Path | Measured |
|---|---|---|---|---|
| `replicator` -> broker | **4.05 ms** (n 6, 3.96-10.48) | **0.47 ms** (n 30, 0.44-0.56) | direct | 2026-09-11, `co-replicator` (CannObserv/replicator#88) |
| `watcher` -> broker | **7.31 ms** (n 6, 5.17-9.94) | **1.55 ms** (n 30, 0.57-2.09) | direct | 2026-09-15, `co-watcher` (CannObserv/watcher#296) |
| `archiver` -> broker | not taken | not taken | direct | - |
| `provisioner` -> broker | **7.0 ms** (n 5, 5.3-11.7) | **1.6 ms** (n 20, 0.6-2.4) | direct, `via 16.145.19.221:13487` | 2026-10-12 20:44Z, `co-provisioner`, redis-py 7.4.1 in the live release's venv, the URL from `consumer.env` on stdin (CannObserv/broker#78) |
| `processor` -> broker | **4.5 ms** (n 5, 4.1-9.5) | **0.51 ms** (n 20, p95 0.66) | direct - a NAT hairpin, `via 16.145.19.221:13487` | 2026-10-03 18:45Z, `co-processor`, redis-py in the service's venv (CannObserv/broker#75); the service's own `XADD content.derived` took 2.0 ms (n 1, the first command's `publish_ms`) |

Network-side, one vantage point and one method for all three, so the rows are
comparable with each other rather than only with themselves - `tailscale ping`
x20 from `co-broker`, 2026-09-15 21:01Z:

| From `co-broker` to | min | p50 | max | Path |
|---|---|---|---|---|
| to `archiver` | 1 ms | **1 ms** | 4 ms | direct, 20 of 20 |
| to `replicator` | 1 ms | **1 ms** | 1 ms | direct, 20 of 20 |
| to `watcher` | 1 ms | **1 ms** | 1 ms | direct, 20 of 20 |
| to `co-processor` | 1 ms | **1 ms** | 3 ms | direct, 20 of 20 - 2026-10-04 02:21Z, with the service running; DERP (sea) 20 of 20 at each of three runs before it, 2026-09-30 to 2026-10-02 |
| to `provisioner` | 1 ms | **1 ms** | 1 ms | direct, 20 of 20 - 2026-10-12 20:38Z, with the consumer running; DERP (sea) 20 of 20, p50 16 ms, at two runs before it, 2026-10-07 |

Archiver's client-side cold and warm cells were never taken with the method the
other two used; its network path is confirmed direct above, and a Redis `PING`
adds microseconds to it. Only archiver's host can fill those cells.

**`co-processor` is direct through a shared NAT, once its service runs**
(CannObserv/broker#75, CannObserv/processor#15). The two VMs sit behind the
same exe.dev public address: `tailscale netcheck` reports `16.145.19.221` on
both, and this node advertises `16.145.19.221:13487` [measured 2026-10-02].
From `co-processor` the path goes direct within seconds of traffic - `via
16.145.19.221:13487 in 1ms`, a NAT hairpin onto this node's own endpoint - and
lapses back to DERP (sea) after about 150 s idle (processor#15). From this side
it has never gone direct: 20 of 20 relayed at each of three runs, the last at
2026-10-02T17:41Z, with the peer showing no current address where `watcher`
shows its public one.

**Settled once the service ran.** The consumer's blocking `XREADGROUP` keeps
the session warm. From `co-processor` the path stayed direct under the service
(installed 2026-10-02T23:27Z), including 5 minutes with no pings, and it
re-formed direct on the first ping after a graceful reboot of `co-processor`
(2026-10-03 16:53Z; processor#15, closed). From this side it went direct too:
20 of 20 at 1 ms via `16.145.19.221:41641`, `co-processor`'s endpoint behind the
same NAT (2026-10-04T02:21Z), where three runs before the service all relayed.
Two things stay unmeasured: a reboot of **this** node, and a fall back to DERP
under load, which would come back to broker#75. The path depends on exe.dev's
NAT hairpinning, which no participant controls. Before 2026-10-02 it never
formed at all (2026-09-30, both ends relayed); what changed is not known -
processor#8's re-up is one candidate.
The row it replaces was `observo-primary`'s, the host #62 declared for the
role: direct at 1 ms, 17 of 20, on 2026-09-24.

**History, kept for the comparison.** Before 2026-09-12 watcher and replicator
shared a VM in `lax`, and that path went through DERP (sea) at 36-40 ms and never
went direct - across 24 pings in three runs, despite `UDP: true` on that side.
The same replicator worker's `content.fetch-policy` replay took 333 ms there and
39 ms from `pdx`. D1 in broker#1 ("the broker must be in the same region as its
highest-frequency participants") reads like a tuning preference; measured, it
was the difference between a 1 ms direct hop and a 40 ms round trip through a
third party's relay.

## Risk: the tailnet relay (DERP) - accepted

A path through DERP is a second single point of failure beside this node
(broker#1 R7), operated by a third party, and the epic's risk list did not carry
it. Measured, it is **a boot-time transient, not a steady-state dependency**:

- **Steady state is direct for all four**, confirmed from both ends.
  `co-processor`'s is a NAT hairpin, and it was relayed until its service ran
  (above, CannObserv/processor#15).
- **DERP appears only in the first seconds after a participant boots.**
  Replicator's first `tailscale ping` after a boot went through DERP (sea) at
  17-18 ms before the direct path formed at 1 ms, and the path was direct again
  after each of four reboots. Watcher after its cold reboot at
  2026-09-15 16:46Z: home DERP at 16:46:32, direct at 16:46:37 - the same second
  as its first `PING` of the boot, which took 52 ms against 28 ms on an
  established path. The first packets rode the relay, then the switch.

So a relay outage does nothing to a path that is already direct - direct packets
do not touch it. What it can touch is a participant **booting during** the
outage, whose first connection may be delayed while the path forms.

**Accepted**, because a delayed first connection is a failure every
participant already absorbs at every broker restart: the 2026-09-10 `databases 1`
window took this broker away for about two seconds and every group resumed at its
exact position with nothing pending ([RESTART-WINDOW.md](RESTART-WINDOW.md)). The
cost is a slower start, not a lost message. Revisit if a participant ever
settles on a relayed path again - the table above would show it as a path that
stops saying `direct`.

## Through a broker outage

**As measured, 2026-10-13** (broker#67). Redis restart: down 04:17:26.829Z to
04:17:27.346Z. tailscaled restart: 04:18:45Z. Reboot: stop 04:22:08.491Z to
`Ready` 04:22:19.093Z. Broker's side [measured], after the restart and the
reboot: `entries-added` only forward, all nine groups at their tips with pending
0, none recreated, all five users blocked in their reads. Each reconnect is the
participant's own claim, from its journald:

| Participant | Redis restart | tailscaled | Reboot, after `Ready` |
|---|---|---|---|
| archiver | ~0.6 s, 1 failed cycle | rode through | ~1.5 s, 3 cycles |
| watcher | within its 5 s backoff | rode through | ~4.5 s |
| replicator | `recovered` 04:17:32.96Z, 1 cycle | rode through | +6.5 s, 3 cycles |
| processor | no time stated | rode through | ~6.5 s |
| provisioner | within a 1 s backoff | rode through | ~6 s, then consumed a post-boot entry |

No `NOGROUP`, no unit restarted.

**Recovery is bounded, not unconditional.** All five treat a broker outage as
transient, but each rides one out only so far (backoffs as each told broker#67):

| Consumer | Backoff | Absorbs a sustained outage of | Past that |
|---|---|---|---|
| replicator | 30 s cap | **~64 min** floor at `StartLimitBurst=8`, past 2026-09-16's 57 m 48 s: 8 starts per 2 h, every recent one included, each waiting 451 s even when booted into the outage, plus 7 gaps of 34 s; more if unreachable [replicator's claim, running `bd49943`: CannObserv/replicator#133, #134] | unit `failed`: on its host, `sudo systemctl reset-failed replicator && sudo systemctl start replicator`, then `journalctl -t replicator-failure` |
| archiver, watcher | 30 s cap; flat 5 s | not established | unknown. Both came back unaided from 2026-09-16's 57 m 48 s, the worst on record |
| processor, provisioner | 30 s cap (provisioner: 15 s socket timeout) | not established | unknown. First through a broker restart 2026-10-13 |

A planned restart window ([RESTART-WINDOW.md](RESTART-WINDOW.md)) is minutes and
sits inside every bound. An unplanned outage
or a node restore (`docs/RECOVERY.md`) may not. And a bound is not a guarantee.
On 2026-09-16 replicator's unit failed *inside* its bound, because a start guard
refused the restarts. **A `user=` missing after the broker is back means check
that unit now, whatever the outage length** - waiting is how that one took an
hour to find.

## Public DNS through tailscaled

This node runs MagicDNS in direct mode (`CorpDNS` true): tailscaled owns
`/etc/resolv.conf` and forwards public names to the upstream it read at start,
`nameserver 169.254.169.254` from `/etc/resolv.pre-tailscale-backup.conf`.
`systemd-resolved` is installed and masked, and its package ships
`/usr/sbin/resolvconf -> ../bin/resolvectl`. **A tailscaled start that finds
its own `resolv.conf` in place and that shim on `PATH` reads the shim as
openresolv and keeps no upstream**: every public name SERVFAILs, tailnet names
keep resolving (CannObserv/power-map#944, at a boot, 2026-12-02;
CannObserv/provisioner#250).

**The bus would not notice.** Each participant resolves this broker on its own
host and reaches it over the tailnet; this node's resolver serves only its own
jobs. What fails here is the hourly backup (`storage.googleapis.com`,
and `oauth2.googleapis.com` for its key), drift (`api.github.com`), and a deploy
(`github.com`, the co-pypi index). The knob's `getent hosts` health line names
all five. Without it a patching run's post-boot checks pass, since every other
line goes over loopback or the tailnet. Only the probe's `backup` finding sees
the failure, after the next hourly run.

**A clean restart is safe, a boot may not be.** `ExecStopPost=tailscaled
--cleanup` puts the backup back before the next start, so a restart never finds
its own file. A boot that followed no clean stop would, which is the likely
path at power-map's boot but unconfirmed (CannObserv/provisioner#250): treat
every boot as exposed until the shim is diverted. Keep `systemd-resolved` masked and the backup file in place.

**Diverted 2026-12-04T05:51:11Z** (#159, on the operator's go): tailnet names
down 05:51:11.15Z to 13.04Z, public names never failed, every `CLIENT LIST`
`age=` carried over, `ACL LOG` 0 throughout. `tests/deploy/test_resolvconf_shim.py`
fails while a `resolvconf` on tailscaled's `PATH` is the shim, or while the
package is installed undiverted. Until provisioner#250's standard (sensor, image
bake) lands, the interim form is:

```bash
# apply
sudo dpkg-divert --local --rename --divert /usr/sbin/resolvconf.disabled-by-cannobserv --add /usr/sbin/resolvconf
sudo systemctl restart tailscaled
# revert: --rename is required; --remove alone on dpkg 1.22.6 leaves the shim missing (CannObserv/notifier#190)
sudo dpkg-divert --local --rename --remove /usr/sbin/resolvconf
sudo systemctl restart tailscaled
```

Triage, with its signature:

```bash
tailscale debug prefs | grep CorpDNS                # false: tailscaled leaves DNS alone
dpkg-divert --truename /usr/sbin/resolvconf         # itself: not diverted
journalctl -u tailscaled -b | grep 'dns: \['        # healthy: rc=unknown ret=direct, or rc=resolvconf resolvconf=no
                                                    # failing: resolvconf=openresolv
journalctl -u tailscaled -b | grep 'health(warnable=dns-read-os-config-failed)'
getent hosts storage.googleapis.com status          # public fails, tailnet answers: this failure
```

`dpkg -S /usr/sbin/resolvconf` still prints `systemd-resolved: ...` after the
diversion, so it can't tell you whether the node is mitigated. `tailscale status
--json`'s `.Health` holds messages, never the warnable code, so grep the journal
for it.

## No test traffic on this broker

Moved out of [STREAMS.md](STREAMS.md) when it passed its context budget
again (CannObserv/broker#114).

⚠️ **`content.replicate` is the one stream where a test message is not free.**
Every other topic on this broker carries a fact or a piece of state - the worst a stray
one costs is a confusing dashboard. A replicate command asks another service to
write bytes into a **permanent** store, and one of the providers (archive.org)
cannot be deleted at all. Two rules follow, and neither is enforceable by the
broker:

- **Never point a dev or test process at the production broker.**
  `ARCHIVER_DEV_REDIS_URL` is unset by default and prod's `ARCHIVER_REDIS_URL`
  is never inherited (the Redis analogue of the DB `_test` guard); CannObserv/archiver#157 is what
  the DB half of that lesson cost, and CannObserv/archiver#162 is what a DLQ full of test residue
  costs to clean up.
- **The "Replicate now" button (CannObserv/archiver#171) writes for real.** It is an
  operator action on the live dashboard - port 8000 - and it enqueues a genuine
  command against the item's latest revision. It is `hx-confirm`-guarded for
  that reason. There is no dry-run.
