# DLQ draining

Who writes, who triages and who backstops each dead-letter queue, and the
procedure that empties one. Split out of [STREAMS.md](STREAMS.md), whose table
names each queue's writer and drainer - the assignment this doc explains; its
**Never XTRIMmed** rows are the streams the drain below is refused on.

## Who drains a DLQ

Provenance: CannObserv/archiver#162.

Three roles, and no two of them are reliably the same service:

- **Writer** - whichever service's consumer calls `AsyncBusConsumer.dead_letter()`
  on that topic; the `DLQ` column of [STREAMS.md](STREAMS.md) names it per stream. Archiver writes
  `content.revisions.dlq`, `content.artifacts.dlq` and `info.watch-events.dlq`;
  Replicator `content.fetch.dlq`, `content.replicate.dlq`, `content.persist.dlq`,
  `content.capture.dlq` and `content.media.dlq`; Processor `content.process.dlq`;
  Watcher `content.derived.dlq` and `info.watch-check.dlq`. The groupless
  config/state streams can write none at all. Of the queues added since
  CannObserv/broker#62, two had held an entry by 2026-12-23, one each:
  `content.media.dlq` a real failure, drained by its operator
  (CannObserv/replicator#395), and `info.watch-events.dlq` a deliberate probe
  (CannObserv/archiver#399).
- **Drainer - the stream's own consumer, per stream.** Named in the `DLQ`
  column of [STREAMS.md](STREAMS.md), so an unowned queue reads as a blank cell rather than something
  to infer. **Settled by CannObserv/broker#1 Phase 5**, replacing "Archiver, for
  every DLQ on this broker" - a claim that was a corollary of operating the
  instance (CannObserv/archiver#109, CannObserv/archiver#162) and lost its
  premise when CannObserv/archiver#193 D6 moved the broker to a neutral node.

  Two things forced it rather than tidiness. **D3's per-service ACL users make
  the old assignment unimplementable**: draining `content.fetch.dlq` would need
  Archiver granted `~content.fetch.dlq` plus `+xrange +xtrim`, and finding a
  queue nobody told it about would need instance-wide `SCAN` - a cluster-wide
  hole through the one model whose payoff is that Archiver cannot name
  `content.blobs`. The consumer-drains rule needs a far smaller grant: every
  service already holds `~<its own topic>.dlq`. **It is not "no extra grant",
  which is what this said until CannObserv/broker#12** - a key pattern is not a
  deletion grant, and for five of the six queues then assigned the named drainer could
  write its queue and not empty it. Each drainer now holds a **selector**,
  `(+xdel ~<its own>.dlq)`, which is the only ACL grammar that scopes a command
  to a pattern; the root permission set never holds `+xdel`, so the grant cannot
  reach the stream the queue is a copy of. And **triage is not mechanical**
  - "residue, or a real permanent failure?" is a question about the payload, and
  the consumer is the party that can read it. The #162 drain settles that: those
  110 were Replicator's writes, of Watcher's commands, caused by Archiver's test
  suite, and nothing about operating the instance would have told you so.

- **Broker - detection, evidence, escalation, and the backstop.** The mechanical
  half of the old drainer role stays cluster-wide, because it is suffix-keyed
  and needs no payload semantics, and because the broker is the only party that
  can `SCAN` for a queue nobody claims. `src/broker/bus_health.py` warns on any
  non-zero `*.dlq` depth, names the drainer from `DLQ_DRAINERS` (a mirror of the
  column in [STREAMS.md](STREAMS.md)), and **dumps the entries to `dlq-evidence/` under the unit's
  `StateDirectory` on first sight**. A `*.dlq` key with no named drainer is
  reported as unassigned rather than skipped - a DLQ with nobody named is a DLQ
  nobody empties, which is exactly how `content.fetch.dlq` reached 110.
- **Polluter** - whoever put junk in it, which is automatically none of the
  above. The 110 were Replicator's writes, of Watcher's commands, caused by
  Archiver's test suite (CannObserv/archiver#157).

**Resting state is depth 0 on every `*.dlq` key.** That is the invariant worth
holding: a non-zero depth then means a real dead-letter awaiting triage, rather
than a number an operator has to know the backstory of before ignoring it. This
repo's bus-health probe scans every `*.dlq` key each tick and WARNs on any
non-zero depth; a dashboard rendering of the same numbers is archiver's
(CannObserv/archiver#147), alongside the other streams that cannot use group
lag.

Draining is never in-band cleanup. Audit, back up, trim, verify - in that order,
because reversing it destroys the evidence you needed to justify the trim.

**The back-up step is already done.** It is the one an operator under time
pressure skips, so the probe does it on the tick that first sees the depth: the
entries are at
`/var/lib/broker-bus-health/dlq-evidence/<topic>/<last-id>.json` on the broker
node, and the finding names the exact path. Capture is incremental by stream id,
so a queue that keeps growing accumulates one dump per growth rather than
re-dumping itself every ten minutes. Read those before the `XRANGE` below;
re-dump only if you want the entries in `valkey-cli`'s own framing.

```bash
# `cred` and `rcli` as defined at the top of RESTART-WINDOW.md - the operator,
# acladmin; bare valkey-cli is NOAUTH, and a password on its argv is the wrong fix.
rcli acladmin XLEN content.fetch.dlq                # what you are about to delete
rcli acladmin XINFO STREAM content.fetch.dlq | grep -A1 last-generated-id   # the boundary, FIRST
rcli acladmin --no-raw XRANGE content.fetch.dlq - <last-generated-id> > /var/tmp/fetch-dlq-$(date +%F).txt
# read it: every payload residue, or is a real permanent failure hiding in there?
rcli acladmin XTRIM content.fetch.dlq MINID <last-generated-id, +1ms>
rcli acladmin XLEN content.fetch.dlq                # -> 0, or what landed since the boundary
```

`XTRIM MINID`, not `DEL`: the boundary confines the deletion to the entries you
actually audited, and the key plus any consumer groups stay in place. **The
boundary is taken before the read, and the dump stops at it.** Taken after -
this runbook's order until CannObserv/broker#59 - it lands above anything
dead-lettered while you were reading, and the trim removes those unread. Taken
first, a later entry carries a higher id and survives, and everything the trim
removes is in the dump. The same hazard is why archiver's triage disposes by
`XDEL` of named ids (CannObserv/archiver#238).

**For `*.dlq` keys only.** Every stream row of [STREAMS.md](STREAMS.md) but
`info.changes` and `content.derived` says **Never XTRIMmed** (CannObserv/broker#34, #41),
and this procedure pointed at any stream is refused: `acladmin`, the credential it runs as since CannObserv/broker#52,
holds `+xtrim` on `~*.dlq` and nothing else (CannObserv/broker#34; it was
`brokeradmin`'s until #52). The refusal is the backstop against the incident
reflex - `acladmin` could lift it with its own `+acl`, and must not; the reasons
are in the rows.

Worked example, the CannObserv/archiver#162 drain (2026-08-19): 110 entries, every one a
`content_fetch` command against `example.com`, all inside one 18-minute window on
2026-08-13, zero non-residue payloads, zero consumer groups on the key.
`XTRIM content.fetch.dlq MINID 1786635782730-0` removed exactly those 110 and
left the key at depth 0.

## What the probe reports on a queue

Beside the depth finding (*Who drains a DLQ*, the Broker role), every tick of
[BUS-HEALTH.md](BUS-HEALTH.md)'s probe reports:

- **a `*.dlq` key that a tick's `SCAN` no longer returns**, after a tick that
  recorded it (`stream-reset`, the same name and the same meaning - this queue's
  identity is gone). `entries-added` cannot report its own stream's deletion, and
  every legitimate disposal leaves the key: `XDEL` per entry, and the
  `XTRIM MAXLEN 0` it replaced. Fires once, because the baseline is not carried
  into the tick that reports it;
- **`entries-added` climbing past what the depth accounts for, on a dead-letter
  queue** (`dlq-unobserved`, CannObserv/broker#13) - entries arrived and were
  removed between two ticks, so evidence capture never saw them and those
  payloads are gone. Reported as a floor, `added - <last tick's added> - depth`,
  because depth can include entries captured on an earlier tick. Depth and
  `entries-added` are read from one `XINFO STREAM` rather than an `XLEN` and an
  `XINFO`, so an `XADD` cannot land between them and push the floor above the
  truth. It makes the *existence* of a drained failure undeniable, which is what
  the per-queue drain grants (CannObserv/broker#12) made worth having.

The disposal primitive is `XDEL <queue> <id>`, per entry. It is deliberately not
`XTRIM MAXLEN 0`, which was the only tool the broker had before
CannObserv/broker#12 and which takes every *other* entry with it - on a queue
that reached 110, emptying it to remove one triaged frame destroys 109 audits
nobody did. `XTRIM` stays granted for the retention trims in the [STREAMS.md](STREAMS.md) table.

## DLQ evidence

The probe writes captured DLQ entries to
`/var/lib/broker-bus-health/dlq-evidence/<topic>/<last-id>.json`, inside the
unit's `StateDirectory`. That is the "back up" step of the drain runbook, done
on the tick that first sees a non-resting queue rather than by an operator
under time pressure. Delete a topic's dumps once its triage is finished; the
high-water mark is read back from the filenames, so deleting them correctly
re-arms capture rather than leaving a gap. 

The **disposal** step is `XDEL <queue> <id>`, per entry, and since broker#12
each named drainer can do it for its own queues without an operator - a
selector, `(+xdel ~<its own>.dlq)`, which cannot reach the stream the queue
copies from. The operator's `acladmin` holds `(+xdel +xtrim ~*.dlq)` as the
backstop for a queue nobody claimed - `brokeradmin`'s until broker#52, which left
the probe unable to delete anything. `+xtrim` joined that selector in broker#14,
having been a root grant riding `~*`, where the one identity that can see every
stream on the instance could also cap any of them. Before that the only tool was `XTRIM MAXLEN 0`, which empties
the queue: on one that has reached 110 entries, removing a single triaged frame
took the other 109 with it.

**Capture and disposal have a 10-minute gap between them, and what closes it is
a counter rather than a faster tick** (broker#13). Capture happens on a probe
tick, so an entry written and deleted inside one interval leaves no dump - and
depth cannot see it either, because the queue is empty at both observations. The
probe therefore records each queue's `entries-added`, which is monotonic and
survives `XDEL`: a counter that advanced by more than the depth accounts for
means entries passed through unseen, and the probe says so (`dlq-unobserved`).
It reports a **floor**, `added - <last tick's added> - depth`, not a count -
depth can include entries captured on an earlier tick, so subtracting it can
only understate. The baseline is the `@entries-added/<queue>` key in
`StateDirectory=broker-bus-health`; no baseline (first tick after a deploy, or a
lost state file) means no comparison and no finding.

The payloads are still gone; what the check buys is that their *existence*
cannot be. The queue's **identity** going is a different and worse finding, and
it is reported under the same name the declared streams use, `stream-reset` -
one condition should not need two names in an alert rule. It arrives two ways:
`entries-added` going backwards, which only happens when the stream was deleted
and recreated, and the key being **absent** from a tick's scan after a tick that
had it. Both mean any evidence dump still on disk describes a queue that no
longer exists. Disposal never does this: `XDEL` and `XTRIM MAXLEN 0` both leave
the key behind.
