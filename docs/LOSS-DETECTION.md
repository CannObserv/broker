# Detecting loss

How the bus-health probe tells a broker that lost data from one under load. Its
findings are `stream-reset`, `stream-shrank` and `entries-removed`; the probe
that raises them is [BUS-HEALTH.md](BUS-HEALTH.md). A declared stream whose key
is gone is `stream-reset` too; on a `*.dlq` key, `stream-reset` is
[DLQ-DRAINING.md](DLQ-DRAINING.md)'s, *What the probe reports on a queue*.

Split out of BUS-HEALTH.md in CannObserv/broker#167, when that file neared its
context budget.

## Detecting loss - the one check that is not an upper bound

Every other threshold in the probe is a ceiling: length against a retention cap,
memory against `maxmemory`, DLQ depth against zero, disk against a fraction. So
until CannObserv/broker#10, **a broker that had lost data looked healthier than
one under load.** That was not hypothetical - a `databases 1` restart on
2026-09-10 replayed a historical `FLUSHDB` against db0, the broker came up
holding 4% of its entries, and the probe ticked twice reporting
`finding_count: 0`, correctly by its own rules.

**Length cannot be the signal.** `info.changes` rides archiver's periodic
`XTRIM` and the two LWW streams sit at a producer-side `maxlen`, so both shrink
as normal operation, and a percentage threshold would either miss a wipe or
fire on them.

**`entries-added` is what separates them.** It is monotonic for the life of a
stream *object*: a trim removes entries while it keeps climbing, and it can only
fall if the stream was destroyed and recreated. Verified against Redis 7.0.15
rather than assumed:

| Operation | `length` | `entries-added` |
|---|---|---|
| 50 x `XADD` | 50 | 50 |
| `XTRIM MAXLEN 10` | **10** | **50** - unchanged, so no finding |
| `FLUSHDB` then one `XADD` | 1 | **1** - went backwards, so a finding |

A `FLUSHDB`, a `FLUSHALL`, a restore from a stale snapshot and a `DEL` followed
by a fresh `XADD` are indistinguishable from here, which is the point: the probe
is not diagnosing a cause, it is refusing to call an empty broker healthy.

The six command streams the probe marks `never_trimmed` - `content.replicate`,
`content.process`, `content.persist`, `info.watch-check`, `content.capture` and
`content.media` -
additionally get the cheaper rule (`stream-shrank`): each is carved out of every
trim path, so **any** decrease in its length is a fault.

**`info.registry` gets a precise one** (`entries-removed`, CannObserv/broker#42).
Its only removal is archiver's `XADD MAXLEN` - nobody can `XTRIM` it since
CannObserv/broker#41 or holds `+xdel` on it - and `MAXLEN ~ N` never leaves
fewer than N. So `entries-added - length`, every entry ever removed, rising
between ticks while the stream is under `REGISTRY_PRODUCER_MAXLEN` is a fault,
even when growth hid it from the length. The rise has no threshold: the 2,605
a hand-run trim took on 2026-09-08 (CannObserv/archiver#247) is a constant
baseline. `max-deleted-entry-id` names the removal: `XTRIM` leaves it `0-0`
and `XDEL` moves it (7.0.15). The cap bounds the scope because the ceiling
cannot: cap + 10% sits above where `MAXLEN ~` holds the stream, so unbounded,
every trim at the cap would be a finding. A floored cap is read as an upper
bound, so it is never the scope: the LWW streams get none, and the registry's
stays its default ([LWW-CAP.md](LWW-CAP.md), CannObserv/broker#139).

Both baselines are carried between oneshot runs in the same `StateDirectory`
file as the pending counters, under `@`-prefixed keys, and an unreachable broker
passes them through untouched - otherwise the tick after an outage would compare
against nothing and a wipe *during* the outage would go unseen.
