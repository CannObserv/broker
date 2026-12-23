# Stream go-live history

The record behind [STREAMS.md](../STREAMS.md)'s `Producer → consumer` column:
when each end of each stream went live, by which issue, and its design of
record. Moved out of the column's cells in CannObserv/broker#176 to keep the
file inside its context budget. History: the table is the contract, and nothing
here is. Each entry names the stream's producer and consumers, then the
annotation its cell carried at `d54a9cc`, verbatim.

## Go-live, by stream

- `content.revisions`, Watcher → **Archiver**, Provisioner:
  *(producer live since 2026-08-10 - CannObserv/watcher#253; Provisioner consuming since 2026-10-12, CannObserv/broker#78)*
- `content.artifacts`, Replicator → **Archiver**:
  *(consumer live - CannObserv/archiver#170)*
- `content.fetch-policy`, Archiver → Replicator workers:
  *(Archiver's producer live since F1, 2026-10-26, CannObserv/archiver#366 - full set republished every 300 s with `generation` on every frame, CannObserv/cannobserv#566, capped by producer-side `MAXLEN` 500, floored at 10 full sets. Watcher's, CannObserv/watcher#265, CannObserv/watcher#292, stopped at F1; its code went in CannObserv/watcher#374 and its `+xadd` in CannObserv/broker#95)*
- `info.registry`, **Archiver** → Watcher:
  *(consumer live - CannObserv/watcher#254)*
- `content.replicate`, **Archiver** → Replicator:
  *(producer live - CannObserv/archiver#169; consumer shipped for `gcs`, CannObserv/replicator#34)*
- `content.persist`, **Archiver** → Replicator:
  *(producer live 2026-10-01 - issuance switched on by CannObserv/archiver#283; consumer live 2026-09-26 - CannObserv/replicator#114; the contract is CannObserv/cannobserv#493, the design of record replicator's `docs/plans/2026-09-25-content-addressed-persist-and-storage-naming.md`)*
- `info.watch-status`, Watcher → **Archiver**:
  *(consumer live - CannObserv/archiver#151; producer live - CannObserv/watcher#264, republish `*/5 * * * *`, producer-side `maxlen` 500, floored at 10 full sets - CannObserv/watcher#292)*
- `content.process`, Watcher → Processor:
  *(live in shadow since 2026-10-03 - Watcher issues beside its own local extraction, `WATCHER_EXTRACT_MODE=shadow` (CannObserv/watcher#325); Processor consumes since 2026-10-02 (CannObserv/processor#1); the role was Observo's until CannObserv/broker#75; the contract is CannObserv/cannobserv#486, the design of record watcher's `docs/plans/2026-09-24-observo-extraction-and-diff-design.md` and processor's `docs/specs/2026-09-29-processor-service-design.md`)*
- `content.derived`, Processor → Watcher:
  *(live in shadow since 2026-10-03 - producer CannObserv/processor#1, first consumer CannObserv/watcher#325)*
- `info.watch-events`, Watcher → **Archiver**:
  *(producer live since 2026-10-21 - CannObserv/watcher#369; consumer since 2026-11-03 - CannObserv/archiver#369, dispatching since F3, 2026-11-06 (CannObserv/archiver#465); contract CannObserv/cannobserv#563; design of record watcher's `docs/plans/2026-10-14-headless-watcher-and-cohort-boundaries-design.md`)*
- `info.watch-check`, **Archiver** → Watcher:
  *(consumer live first - CannObserv/watcher#371, read back 2026-10-22 (CannObserv/broker#115); issuer since F4, 2026-11-09 - CannObserv/archiver#482; contract CannObserv/cannobserv#564)*
- `content.capture`, **Archiver** → Replicator:
  *(consumer live first - CannObserv/replicator#138, 2026-10-26; issuer since 2026-11-11 - CannObserv/archiver#380, CannObserv/broker#116; contract CannObserv/cannobserv#571)*

## The processing pair leaves shadow

The shadow phase the `content.process` and `content.derived` annotations
record ended before they moved here: Watcher switched to processor-decided
extraction in CannObserv/watcher#326 (closed 2026-10-09), and
CannObserv/watcher#350 (closed 2026-10-10) deleted its local extraction, the
`WATCHER_EXTRACT_MODE` variable and the shadow leg. STREAMS.md kept "in
shadow" until CannObserv/broker#176's review.

## Archiver issues media and processing

Added by CannObserv/broker#222, which took the last two *(target)* markers off
streams that ran. The contract is CannObserv/cannobserv#861.

- `content.media`, **Archiver** → Replicator: consumer live first -
  CannObserv/replicator#362, `replicator.media` created 2026-12-19T09:24:26Z;
  issuer CannObserv/archiver#662, on since 2026-12-20T05:48Z, first command
  2026-12-20T06:17:42Z (CannObserv/cli#1562, Gate C run 2).
- `content.process`, Archiver → Processor, beside Watcher:
  CannObserv/archiver#662 slice C, deployed dark 2026-12-19T16:04Z and on
  since 2026-12-20T05:48Z; first commands in the same Gate C run.
- `content.derived`, Processor → Archiver, beside Watcher: `archiver.derived`
  created at `$` by slice C's deploy, 2026-12-19T16:04Z.
