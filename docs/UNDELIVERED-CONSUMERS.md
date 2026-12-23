# Consumers that stopped reading

The `group-undelivered` check: the 2026-09-16 event that asked for it, why
`pending`, `lag` and `idle` are each blind to it, the positions it compares
instead, and what no duration can size.

The probe that runs it, and every other check on this node, is
[BUS-HEALTH.md](BUS-HEALTH.md); which stream carries which group
is [STREAMS.md](STREAMS.md).

Moved out of BUS-HEALTH.md on 2026-09-22, when it ran past the per-doc
context budget. The one-line contract stayed there, in *The bus-health
probe*; this is the reasoning behind it.

Provenance: CannObserv/broker#20.

**A group whose consumer is gone was invisible to every other check on this
node**, and
the probe said so out loud: after the node's reboot on 2026-09-16
(redis-server up 15:26:34Z, AOF intact) replicator never reconnected,
`replicator.fetch` held one undelivered command from 15:27:00Z onwards, and the
tick at 15:38 and every tick after it reported **0 findings**. It was found by
hand.

Each existing signal is blind to a consumer that has stopped *reading*:

- **`pending` counts what was delivered and not acked.** A consumer that never
  calls `XREADGROUP` is delivered nothing, so its pending count sits at `0` -
  which is the healthy value. The two-tick pending rule in
  [BUS-HEALTH.md](BUS-HEALTH.md) catches a consumer wedged
  *after* delivery; this is the half before it.
- **Last-entry age catches a stopped producer**, and exists only for the
  permanently-groupless streams.
- **Consumer `idle` is useless right after a restart** - exactly when it is most
  wanted. It read 869 s for every consumer on every group at 15:41: the time
  since the AOF load, not since each consumer's last read.

## The `Health primitive` column

The legend for [STREAMS.md](STREAMS.md)'s `Health primitive` column, moved here
when that file passed its context budget again (CannObserv/broker#114).

**`Health primitive` says `XPENDING` + undelivered age, and no longer group
lag.** `lag` is `entries-added` minus a group's `entries-read`, and that input
does not survive a reload - measured on this Redis, three groups reported lags
of 152, 147 and 153 while two of them stood at their stream's
`last-generated-id` (CannObserv/broker#20). The broker's primitive is the pair
of positions instead; `lag` survives as a dashboard number in archiver, where it
is read rather than alarmed on. `XPENDING` in that column names the **signal** -
a group's pending count - not the command this repo's probe issues: it reads the
same number out of `XINFO GROUPS`, beside the position (CannObserv/broker#29).

## Positions, not counters - and why not `lag`

`XINFO GROUPS` reports a `lag` per group, which looks like the answer and is
not. Measured that morning:

| Group | `lag` | Where it actually stood |
|---|---|---|
| `watcher.blobs` | 152 | at the stream's `last-generated-id` - caught up |
| `archiver.revisions` | 147 | at the stream's `last-generated-id` - caught up |
| `replicator.fetch` | 153 | behind by **one** entry - the real fault |

A lag-based check would have raised three findings, two of them false, and
misstated the third. The cause is structural rather than a quirk: `lag` is
`entries-added` minus the group's `entries-read`, and **`entries-read` does not
survive a reload** - `test_a_reload_keeps_the_position_and_loses_lags_input`
restarts a server to show it. `last-delivered-id` does survive, because it is
what the consumer's next read resumes from.

So the check compares positions and dates one entry:

1. `XINFO STREAM <stream>` -> `last-generated-id`, which the length and
   continuity checks already read;
2. `XINFO GROUPS <stream>` -> that group's `last-delivered-id`, plus the
   `pending` count and the group names the checks in
   [BUS-HEALTH.md](BUS-HEALTH.md) read out of the same
   reply - one round trip, one observation (CannObserv/broker#29);
3. equal - or the group *ahead*, which happens when an `XADD` lands between the
   two replies - and the group is caught up, whatever `lag` says. Nothing
   further is read;
4. behind, and `XRANGE <stream> (<last-delivered-id> + COUNT 1` gives the oldest
   entry it has not been offered. The timestamp in that id is its age.

**The threshold is 5 minutes on ten of the fourteen groups, and it is not a
mirrored constant.** Every other threshold in this probe copies a retention cap
owned in another repo; this one is owned here, because it describes the
consumer's read loop as this node can observe it. The six groups live when it was set were blocking `XREADGROUP`
readers, so delivery was immediate - `replicator.fetch` answered the 14:18:00Z
command at 14:18:01Z - and five minutes is two orders of magnitude of slack over
that, and ~55x the slowest handler: `content.replicate`'s, 5.4 s at the 64 MiB
blob ceiling (CannObserv/replicator#96, broker#30). A consumer that ever moves
to a schedule rather than a blocking read needs its own value on its row: that
schedule's period plus margin, with the source named the way a mirrored constant
names its owner. The two groups declared ahead of their consumers by
CannObserv/broker#62, `processor.process` (re-homed from Observo by #75) and
`watcher.derived`, take the value on the same assumption - a blocking read
through co-core-aio's driver, which Processor confirmed for its loop when it
went live (broker#75, 2026-10-03) - and CannObserv/processor#1 and watcher#325
are where a different loop would be stated. `processor.process` keeps that read
but not the value since CannObserv/broker#185 PR B: Archiver's slice C puts two
requests of up to three 300 s runs each ahead of the head, so it takes 1,980 s,
`PROCESS_WARN_UNDELIVERED_AGE_SECONDS`, derived from Processor's settings and
Archiver's throttle, and an entry age in place of the two-tick rule
([BUS-HEALTH.md](BUS-HEALTH.md), *Pending age*). `archiver.derived`, the same
PR's, takes five minutes: one row write per fact, every fact acked.
`provisioner.revisions` (CannObserv/broker#78) takes it on the same
assumption, read off its source: the driver's blocking read, 5 s, one entry.
`replicator.persist` (CannObserv/broker#64) took it on `content.replicate`'s
measurement and keeps it on its own (CannObserv/broker#76). Replicator timed
the first three persists once CannObserv/archiver#283 switched issuance on:
265-571 ms for pages of ~130 KB, over the whole handler - digest check, source
lookup, temp-tier read, re-hash and create-if-absent, the `blob_persisted`
publish - the window replicate's `duration_ms` covers. Archiver saw 1.35-1.68 s
from issue to `blob_persisted`, so delivery is immediate there too. The 64 MiB
ceiling is inferred, not measured: replicate's 5.4 s transfer plus a SHA-256
over 64 MiB. Five minutes is ~500x the measured persists and ~50x the inferred
ceiling. The headless-Watcher pair (CannObserv/broker#93), `archiver.watch-events`
and `watcher.watch-check`, took it on the shared assumption too, before either
consumer existed (CannObserv/archiver#369, CannObserv/watcher#371); a
watch-check's handler is a pre-flight and a deferred job, not the fetch it
asks for. `replicator.capture` (CannObserv/broker#114) takes the fetch
handler's, sized before its consumer existed: a render runs within Replicator's
fetch ceiling (CannObserv/replicator#138), so one capture holds the serial loop at most
Replicator's own stop-budget sum for a fetch handler - a 5 s poll, a 5 s pacing
sleep, the 120 s whole-fetch deadline and a 30 s store, 160 s
(`FETCH_HANDLER_CEILING_SECONDS`, with its movers). The stream's head can wait
two of those - the handler in flight, then one reclaim (replicator's
`PollCadence`, CannObserv/replicator#98) - so the threshold is 320 s,
`FETCH_HANDLER_WARN_UNDELIVERED_AGE_SECONDS`, derived. `replicator.fetch`, on
the same handler, took five minutes until CannObserv/broker#117 gave it the
same 320 s; the rule moves neither replicate nor persist, whose handlers are
measured above.
**`replicator.media` (CannObserv/broker#185) takes 9 h.** A media command runs
for hours, so neither five minutes nor the fetch handler's 320 s fits: either
would fire on every command queued behind a running one. One serial worker
runs Archiver's commands in flight, at most two (CannObserv/archiver#662's
throttle), so the head waits at most two media handlers - `PollCadence`'s
bound again - each at Replicator's 4 h per-command deadline
(CannObserv/replicator#362), plus the hour Replicator suggested:
`MEDIA_WARN_UNDELIVERED_AGE_SECONDS`, derived from mirrors that name their
movers - the deadline and Archiver's throttle. More media workers only shorten
it. The same mirrors size the entry-age pending rule the group takes instead
of the two-tick one ([BUS-HEALTH.md](BUS-HEALTH.md), *Pending age*). Both had
to be deployed before Archiver's first media command.
`test_every_probed_group_carries_an_undelivered_threshold` fails if a
fourteenth group arrives without one; it held `replicator.media` as a named,
equality-pinned exception until these landed. `StreamCheck` refuses the other direction - a threshold on a row
with no group - at import.

**What no duration sizes: a consumer alive and not reading**, since a reader
inside a handler is not reading - one stalled-provider attempt, or recovery
re-claiming its own failing entry every cycle so `XREADGROUP` never runs.
Replicator had the second until CannObserv/replicator#98 (2026-09-22), which
bounds its head at two handler durations; any consumer can still take the
shape. Both hold a delivered entry, so the finding words
itself by the group's `pending` count: at 0, a stopped reader (for a consumer
that acks after handling, as replicator's does); above 0, run `XPENDING <stream>
<group> - + 10` twice. A delivery count that climbs is a consumer alive and
retrying; one that stands still is one long attempt or a dead holder, which
`CLIENT LIST` separates.

**A stream trimmed past its group's position is its own finding**
(`group-undelivered-lost`), not an age. The group is behind and the entries it
is behind by are gone - trimmed or deleted before delivery - so there is nothing
to date and nothing that will ever arrive. Reported as an age it would read as
either healthy or as a stopped consumer, and the remedy is neither: it is the
hazard `content.replicate` is carved out of every trim path for, happening on a
stream that is not carved out.

**It costs no grant, no round trip, and joins nothing.** `XINFO STREAM`,
`XINFO GROUPS` and `XRANGE` are all read-only introspection `brokeradmin`
already held - and, since CannObserv/broker#52, about all it holds - so the check shipped without touching `deploy/redis-acl.conf`;
since CannObserv/broker#29 that `XINFO GROUPS` is the one the pending count
comes from; `test_the_probe_can_read_a_groups_position_without_joining_it`
asserts both halves - that the reads are permitted, and that `XREADGROUP` and
`XGROUP CREATE` are still refused. A probe that joined a group would take delivery of another
service's messages, which is the rule it exists on the other side of.

**Corroboration, not contract.** Zero `user=replicator` connections in
`CLIENT LIST` was the first visible sign on the day, and it is the right thing
to check next when this finding fires on a group holding nothing. It is not the
check itself: a connection count is not what a consumer promises, and a
connected process that has stopped reading looks identical to a healthy one.

## Who owns the threshold

The `content.*` and `info.watch-*` streams carry no retention row
([AGENTS.md](../AGENTS.md), *Rules*: nothing trims them, and this repo owns no cap). Their
groups *are* probed - the old unqualified "never `content.blobs`" was
archiver's role boundary, retired by broker#1 Phase 5 because a neutral node
has no role to be out of bounds of. A group's `warn_undelivered_age_seconds`
is not the exception it looks like: an undelivered age is a statement about
the consumer's read loop, which this node measures directly and therefore
owns, not about how long entries are kept.
