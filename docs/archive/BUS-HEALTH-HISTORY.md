# Bus-health history

The record behind [BUS-HEALTH.md](../BUS-HEALTH.md): how its checks came to be
shaped as they are. Moved out of it in CannObserv/broker#167 to keep it inside
its context budget. History: nothing here is a check the probe runs. Each
passage names where it stood.

## Where the file came from

From the opening, after the links to the other docs:

Moved out of STREAMS.md on 2026-09-11, when the two together ran past the
per-doc context budget.

## The borrowed 110k

From *The bus-health probe*, the `XLEN` bullet, after "naming the longest
streams when it fires.":

Until CannObserv/broker#60 four
of them borrowed the 110k, which archiver's `trim_topics` allowlist
(CannObserv/archiver#239) never applied to them - and the `maxmemory`
derivation on CannObserv/archiver#231 summed those borrowed numbers as
retention.

## Every group, not Archiver's two

From *The bus-health probe*, the `pending` bullet, after "(*Pending age*
below).":

Widened from
Archiver's two by CannObserv/broker#1 Phase 5: the exclusion was inherited
from a probe running on Archiver's own host, where a downstream service's
group lag was plausibly its own alerting problem. On a neutral node it is not
- nobody else watches these, and this is the one place that can;

## The "never `content.blobs`" rule

From *The bus-health probe*, after its list:

`content.blobs` carries a group row and nothing else. The unqualified "never
`content.blobs`" rule was Archiver's *role* boundary and a neutral node has no
role to be out of bounds of, so `watcher.blobs` is probed like any other group.
What survives is the half that was never about roles: this repo owns no
retention cap for that stream, so it states no opinion on its length or its age
- neither the fact cap nor the LWW cap governs it, and inventing a threshold
with no owner is how a probe starts crying wolf.

## Why mirroring was tolerable

From *Mirrored constants*, after its table:

`LWW_PRODUCER_MAXLEN` was already a mirror before the split - there was never an
import to lose - which is why the pattern was tolerable enough to extend to the
other two caps.
