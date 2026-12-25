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

Where each participant runs, and how its packets reach this broker. **All six
VMs are in `sjc`** (operator, 2026-12-24), and two of the five participants
reach this node through Tailscale's relay, DERP: *Why two paths are relayed*
below. Until 2026-12-18 it was `pdx`, for the first four since 2026-09-15
(CannObserv/broker#8); `co-processor`'s was never recorded.

Processor's VM is the fifth, consuming since 2026-10-02 (CannObserv/broker#75,
which re-homed the role #62 had declared for Observo): `co-processor`, on the
tailnet as `tag:processor` since 2026-09-29, admitted to `tag:broker` on 6379 by
a policy rule the same day. It runs Tailscale with `--accept-dns=true` since
CannObserv/processor#8, so its bus URL names the broker as `broker`, like the
other three.

Provisioner's is a sixth, consuming since 2026-10-12 (CannObserv/broker#78):
`co-provisioner`, on the tailnet as `provisioner`, `tag:provisioner`, since
2026-10-07, admitted to `tag:broker` on 6379 by a policy rule the same day. Its
`PING` as `provisioner` answered that evening; its consumer connected about
20:34Z on 2026-10-12, once the Tailscale feed was registered
(CannObserv/archiver#317), and created `provisioner.revisions` at `$`.

| Service | Tailnet node | VM | Region | Tailnet address | Path to broker |
|---|---|---|---|---|---|
| `archiver` | `archiver` | `co-registrar` | sjc | `100.109.138.101` | direct |
| `watcher` | `watcher` | `co-watcher` | sjc | `100.66.24.24` | direct |
| `replicator` | `replicator` | `co-replicator` | sjc | `100.114.136.20` | **relayed**, DERP (sfo), since 2026-12-18 |
| `processor` | `co-processor` *(consuming since 2026-10-02, CannObserv/processor#1)* | `co-processor` | sjc | `100.110.22.56` | **relayed**, DERP (sfo), since 2026-12-18 |
| `provisioner` | `provisioner` *(consuming since 2026-10-12, CannObserv/broker#78)* | `co-provisioner` | sjc | `100.105.197.95` | direct |
| broker | `broker` | `co-broker` | sjc | `100.97.91.19` | - |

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

**Network-side, 2026-12-24**: `tailscale ping --until-direct=false -c 20` from
`co-broker`, 22:30Z to 22:32Z, #8's method. One vantage point for all five, so
the rows are comparable with each other:

| From `co-broker` to | min | p50 | max | Path |
|---|---|---|---|---|
| `archiver` | 1 ms | **1 ms** | 2 ms | direct, 20 of 20 |
| `watcher` | 1 ms | **1 ms** | 1 ms | direct, 20 of 20 |
| `provisioner` | 1 ms | **1 ms** | 3 ms | direct, 20 of 20 |
| `replicator` | 1 ms | **1 ms** | 6 ms | DERP (sfo), 20 of 20 |
| `co-processor` | 1 ms | **1.5 ms** | 3 ms | DERP (sfo), 20 of 20 |

`tailscale ping` prints whole milliseconds, so this table can't show what the
relay adds below one. The client-side rows can.

**Client-side**, from each participant's own host, as its own ACL user. Only
replicator's has been retaken since the move to `sjc`; the rest describe the old
site, and only each participant's own host can retake them:

| Participant -> broker | Cold: fresh TCP + `AUTH` + `PING`, p50 | Warm `PING`, p50 | Path | Measured |
|---|---|---|---|---|
| `replicator`, raw socket | **4.26 ms** (n 30, 3.16-12.38) | **1.41 ms** (n 100, 0.93-4.08) | DERP (sfo) | 2026-12-23, `co-replicator` (CannObserv/replicator#416) |
| `replicator`, redis-py | **7.50 ms** (n 30, 5.40-19.09, name lookup included) | **2.01 ms** (n 100, 0.99-9.78) | DERP (sfo) | the same run |
| `replicator`, client not recorded | 4.05 ms (n 6, 3.96-10.48) | 0.47 ms (n 30, 0.44-0.56) | direct, old site | 2026-09-11 (CannObserv/replicator#88) |
| `watcher` | 7.31 ms (n 6, 5.17-9.94) | 1.55 ms (n 30, 0.57-2.09) | direct, old site | 2026-09-15 (CannObserv/watcher#296) |
| `provisioner`, redis-py | 7.0 ms (n 5, 5.3-11.7) | 1.6 ms (n 20, 0.6-2.4) | direct, old site | 2026-10-12 20:44Z (CannObserv/broker#78) |
| `processor`, redis-py | 4.5 ms (n 5, 4.1-9.5) | 0.51 ms (n 20, p95 0.66) | direct, old site, a NAT hairpin | 2026-10-03 18:45Z (CannObserv/broker#75) |
| `archiver` | not taken | not taken | - | - |

Warm, replicator's round trip is 3 to 4 times its old direct figure, about 1 to
1.5 ms more. The site changed with the path, so not all of that need be the
relay. The cold rows depend too much on the client to compare.

### Why two paths are relayed

**This node, `co-replicator` and `co-processor` share one public address, and
two VMs behind it can't reach each other through it** (CannObserv/broker#219).
A direct path between them would have to leave by that address and come back in,
a NAT hairpin.

- **The split is exact** [measured 2026-12-24]. Both relayed peers advertise
  `104.225.5.157`, which `tailscale netcheck` reports as this node's own. The
  three direct ones advertise other addresses.
- **The NAT doesn't hairpin** [measured on `co-replicator`, 2026-12-23]: two UDP
  sockets there couldn't reach each other's public mapping. Both were on one VM,
  so that it also holds between two VMs is [derived].
- **Since 2026-12-18** [measured, this node's tailscaled journal]. It last logged
  a direct path to `replicator` at 20:00:06Z and to `co-processor` at 20:00:08Z,
  and none since. This node had booted at 19:59:48Z from exe.dev's unplanned
  power-cycle, its home relay `sfo` where the three starts before it had `sea`.
  The three direct participants went direct from new public addresses between
  20:13Z and 21:11Z, and `co-replicator` reports its own at 20:00:54Z, so all six
  VMs probably moved that evening [derived].
- **An address only this node held did work.** At 20:00:06Z that day
  `co-replicator`, not yet restarted, logged this node direct at its new address.
  It has been relayed since its own boot put it behind the same one.

No Tailscale setting on these VMs brings the direct path back [derived]. To check
whether it still holds, compare each host's `tailscale netcheck` IPv4 line.

**History: the old site, to 2026-12-18.** All five were direct at p50 1 ms by the
same `tailscale ping` x20: archiver, replicator and watcher on 2026-09-15,
`co-processor` on 2026-10-04, provisioner on 2026-10-12. This node, `co-replicator`
and `co-processor` shared an address there too, `16.145.19.221`, and it did
hairpin. `co-processor` and provisioner were relayed through DERP (sea) until
their consumers ran, and `co-processor`'s path lapsed back after about 150 s idle
(CannObserv/processor#15). Today's relayed paths carry live consumers, so
idleness isn't the cause.

**Before 2026-09-12** watcher and replicator shared a VM in `lax`, relayed
through DERP (sea) at 36-40 ms, never direct. Replicator's `content.fetch-policy`
replay took 333 ms there. It took a median 46 ms direct from `pdx`, and takes
70 ms relayed now (CannObserv/replicator#416). D1 in broker#1 ("the broker must
be in the same region as its highest-frequency participants") is what keeps the
relay cheap: `sfo` is under 1 ms from this node.

## Risk: the tailnet relay (DERP) - accepted

**DERP is a steady-state dependency for `replicator` and `processor`**, and has
been since 2026-12-18: a second single point of failure beside this node
(broker#1 R7), operated by a third party. Until then this section called it a
boot-time transient, which now holds only for the other three.

**Accepted as the steady state** (operator, 2026-12-23, CannObserv/broker#219).
exe.dev won't be asked about hairpinning or placement. The reasons:

- **The latency is small**: p50 1 to 1.5 ms by `tailscale ping`, above.
- **The risk is a stall, and the consumer absorbs one.** One is on record, on
  2026-12-22: replicator lost the broker for about a minute, first failed poll at
  12:43:48Z, all six loops `recovered` by 12:44:48Z. Its own backoff reconnected
  it, with no restart and no command in flight [replicator's claim]. This node's
  server logged nothing and every other participant kept its connection. The
  fault was on `co-replicator`'s relayed path; whether in the relay itself or at
  that host's end is not known. `processor` was idle, so it neither confirms nor
  rules out a relay-wide stall.
- **It looks like a broker outage to the consumer**, so the bounds in the next
  section apply: a longer one is a delay until a unit passes its bound.

Not measured: what a full outage of DERP `sfo` does to the two.

**For the three direct paths** a relay outage does nothing once the path has
formed, and forming takes seconds. At this node's reboot on 2026-12-23 its home
relay came up at 18:37:10Z and all three were direct by 18:37:11Z. One of them
booting *during* an outage may connect late.

**Suggested trigger for a revisit: a second stall traced to the relay**
(broker#219's coordinator; not an operator decision). Looked at already, so it
isn't researched again:

- **In reserve, suggested and not decided: a
  [Tailscale peer relay](https://tailscale.com/docs/features/peer-relay).**
  One of our own VMs behind another address relays for the pair, with DERP as the
  fallback and no service change. It needs `tailscale set --relay-server-port`
  there and a tailnet grant. Untested: whether that UDP port is reachable through
  exe.dev's NAT.
- **Ruled out: exe.dev's [VM-to-VM integration](https://exe.dev/docs/integrations-vm-to-vm.md).**
  It proxies HTTPS, not Redis over long-lived TCP, and goes through exe.dev's
  edge, so it isn't direct either.
- **No probe for "relayed".** It is the steady state, so it would never clear.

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
