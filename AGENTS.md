# broker - Agent Guidelines

Be terse. Prefer fragments over full sentences. Skip filler and preamble.
Sacrifice grammar for density. Lead with the answer or action.

## Project Overview

Operational code for the Cannabis Observer **change-bus broker** - the Redis
Streams instance archiver, watcher, replicator, processor and provisioner use.
Redis tuning, a WARN-only health probe, the cluster stream inventory.

**No application logic, no data model, no HTTP surface.** Nothing here is
imported by any service; services reach the broker over the network, by URL.

Every file moved out of CannObserv/archiver under archiver#193 D6
(broker#1 Phase 1). Provenance and the seam it created: [README.md](README.md).

## Development Methodology

TDD required. Red -> Green -> Refactor.

## Environment & Tooling

Python >=3.12, uv, pytest, ruff. **`co-core` resolves from the private co-pypi
index** (cannobserv's Artifact Registry), never PyPI (#144). Any uv command that
downloads or re-locks needs the reader's token: run it through
`scripts/co-pypi.sh`, which mints one from `/etc/broker/co-pypi-reader.json`
and hands it to that uv alone. Once synced, `uv run` needs none:

```bash
bash scripts/co-pypi.sh uv sync --locked --group dev   # again after a pin change
bash scripts/co-pypi.sh uv lock                        # a pin change itself
uv run pytest
uv run ruff check . && uv run ruff format --check .
```

Source env files as `set -a; . <file>; set +a` - `export $(cat ... | xargs)`
silently corrupts values.

**Deploy:** units run `/srv/broker/live`, a release `scripts/deploy.sh` builds
from a CI-green `origin/main` commit. A merge reaches nothing until it runs,
detached, from `~/broker` on a clean `main`:
[deploy/README.md](deploy/README.md), *Deploying*.

**No test targets `co-broker`.** `tests/deploy/` spawns its own throwaway
server on 127.0.0.1: the node's running engine (`valkey-server` since #85),
else whichever is installed; skipped where neither is, as on CI's runner. The
node-only live tests read the broker as `acladmin` and write nothing. The ACL declares no CI identity (#53).

## Rules

- **No retention opinion on the nine `content.*` streams, nor the two
  `info.watch-*` ones (broker#93).** No *retention* length or age row for any
  of them: nothing trims them, this repo owns no cap, and a threshold with no
  owner cries wolf - `maxmemory` is their only bound.
  They are `content.fetch`, `content.revisions`, `content.artifacts`,
  `content.replicate`, `content.blobs`, `content.process`, `content.derived`,
  `content.persist` and `content.capture` (`content.fetch-policy` is LWW and
  capped). How each joined: [README.md](README.md), *Provenance*. All
  but `content.derived` are also **Never XTRIMmed**, as are both watch
  streams: no `+xtrim` selector names them since broker#41, and a trim grant
  returns only as a producer's named request. `docs/STREAMS.md`'s **No
  retention cap** is pinned to the probe's
  unthresholded rows; a cap comes back only with a producer that owns one. Their
  groups *are* probed:
  [docs/UNDELIVERED-CONSUMERS.md](docs/UNDELIVERED-CONSUMERS.md), *Who owns the threshold*.
- **DLQs: the broker detects, captures and escalates; the consumer triages.**
  Splitting the old single "drainer" role is broker#1 Phase 5. Anything
  mechanical and suffix-keyed belongs here; reading a payload to tell residue
  from a real failure, and the `XDEL` after it, belongs to the stream's own
  consumer (`DLQ_DRAINERS`). Do not add payload semantics to this repo to close
  that gap - that is the boundary, not an omission. An unclaimed `*.dlq` is
  reported as unassigned, never skipped.
- **The probe joins no consumer group and holds no database credential.** Both
  are pinned by `tests/deploy/test_bus_health_units.py`. `XINFO GROUPS` is
  read-only introspection; joining a group would silently swallow another
  service's messages.
- **`brokeradmin` is the probe's: exactly what `src/broker/` issues.** The
  operator and the deploy tests are `acladmin` (broker#52), and
  `tests/deploy/test_redis_acl.py` fails a mismatch either way. `acladmin`'s
  `+xtrim` stops at `~*.dlq`, the only thing keeping an operator off a **Never
  XTRIMmed** stream (broker#34); its own `+acl` could lift that. Do not, in an
  incident.
- **No Redis password in plaintext at rest here** (broker#52): digests in the
  passwords file, `acladmin`/`brokeradmin` as `systemd-creds` credentials
  (`cred`/`rcli`, no prompt), `default` an `off` tombstone no window
  re-enables, `requirepass` nobody's. Mint, rotate, limits:
  `docs/NODE-CREDENTIALS.md`.
- **`ACL LOG` is evidence: never reset it, and name every denial you cause.**
  Check a live read against the user's line first. A denial you or a peer
  cause gets a row in `deploy/redis-acl.conf`'s *Denials that are not faults*,
  in the same session - a peer's is backfilled after, from timestamps you name.
  The procedure is in that section; `tests/deploy/test_redis_acl.py` pins it
  (broker#48).
- **Credentials never reach a command line.** Runbooks authenticate with
  `REDISCLI_AUTH` plus `--user`, never a `redis://user:<pw>@host` URL and never
  `-u`, `-a` or `--pass`: `argv` is readable from `ps`, kept in root's shell
  history, and logged by `sudo` whatever the caller does. That last half is what
  application-side redaction could not reach in CannObserv/archiver#251, and
  this repo's exposure was entirely that half (broker#47). A password comes off
  a user by digest, `!<64-hex>`, with the plaintext form as the fallback.
  `tests/deploy/test_runbook_credentials.py` fails on either spelling, over
  `docs/`, `deploy/` and `scripts/`.
- **The backup holds no Redis credential, and its identity cannot delete.**
  `broker-backup.service` reads `dump.rdb` - the server's own atomic snapshot -
  and creates objects under `objectCreator` + `objectViewer`; retention is the
  bucket's lifecycle rule. The service ACL digests ship too (broker#72): a digest
  is not a credential, and a plaintext line fails the run. Do not add a Redis
  URL to that unit or `delete` to that grant for convenience;
  `tests/deploy/test_backup_units.py` and `tests/test_backup.py` pin both. A restored snapshot is **ignored** under
  `appendonly yes` unless staged as the AOF base: `src/broker/restore.py`,
  `docs/RECOVERY.md`.
- **The `OOM` seam spans this repo and archiver.** `deploy/redis.conf.broker`'s cap and
  archiver's `_TRANSIENT_PUBLISH_ERRORS` are one decision. Each names the other.
  Do not change either alone (archiver#193 R5). The cap moved out of
  `deploy/redis-server.dropin.conf` in Phase 5, and archiver's half was
  repointed at the new path by CannObserv/archiver#196.
- **A non-stream key pattern is inventoried before it is written.**
  `docs/NON-STREAM-KEYS.md`. There is exactly one today,
  Replicator's `replicator:cmd:*` dedupe keys, and they are the **only volatile
  keys on the instance** - which is what makes `noeviction` load-bearing beyond
  refusing writes, since any `volatile-*` policy would make that one namespace
  the whole eviction candidate set. Do not change the policy without reading
  `docs/MEMORY-PROTECTION.md`, *`noeviction` is load-bearing beyond refusing writes*;
  tests pin it on the config and on the live keyspace.
- **Mirrored constants.** The retention caps in `src/broker/bus_health.py`
  copy numbers owned elsewhere, each naming its source **and its movers**: an
  env var or gitignored `.env` moves one with no commit (broker#42,
  watcher#319). A full set's size is **read off the stream**, a corpus size
  being the one mover no mirror covers (broker#44, #45, #51, #139). Group names are **derived** via co-core's `group_name()`, never spelled - the point of
  cannobserv#384 and why this repo depends on co-core. See
  `docs/BUS-HEALTH.md`, "Mirrored constants".
- **No em dashes.** ASCII `-`.
- **No inline module imports.** Ruff `PLC0415`. The co-pypi set's minter is the
  one exception, excluded from ruff because it is upstream's, never edited here
  (`pyproject.toml`, `[tool.ruff]`; #190): do not "fix" its import.
- All UTC, ISO 8601.

## Commit Messages

```
#<number> <type>: <description>      # with issue
<type>: <description>                # without issue
```

Types: feat, fix, refactor, docs, test, chore.

## Layout

```
deploy/          the node's artifacts + the probe, backup and drift units;
                 see deploy/README.md
docs/            one reference doc per topic - see Detail Docs below
scripts/         deploy.sh (#106); the co-pypi set, deploying-releases' and never
                 edited here (#190): co-pypi.sh + co_pypi_token.py (the index
                 token, #144), co_pypi_wheels.py + co_pypi_closure_diff.py (pin
                 moves); none imports the project; audit_lock.sh (#86)
src/broker/      bus_health.py (the probe), backup.py, restore.py,
                 revision.py (the build id, #105), drift.py (#110), checkin.py
                 (co-status), logging.py (service-local, not a mirror)
tests/           mirrors src/; tests/deploy/ asserts installed artifacts match deploy/,
                 rehearses the restore against the node's engine, and guards the
                 SocratiCode config (#17), ruff's reach into the docs (#38),
                 credentials out of every runbook's argv (#47), the vendored
                 skills (#63), pytest's conftest reach (#73) and tmp retention
                 (#126), the lock audit (#86), CI pins (#88), Dependabot (#90),
                 runbook loops (#98), the helpers' copies and the rotation's
                 guard (#132), STREAMS.md's target markers (#157) and delivery
                 verdicts (#158), no resolvconf shim (#159), no unit starting
                 python through live (#160), deploy.sh and the live release
```

## Agent Skills

Vendored from `gregoryfoster/skills` into `skills/` (agentskills.io) and
`.claude/skills/` (Claude Code). Symlinks dangle until the submodule is
initialised: `bash .skills/doctor.sh`. Work reaches `main` by PR
(`.skills/merge_mode`, #168), the daily submodule bump and Thursday context
measurement included. Review is the `-python-fastapi` variant, ship the
unified `shipping-work` (#133): [docs/SKILLS.md](docs/SKILLS.md).

## Related

- CannObserv/broker#1 - the relocation epic, closed 2026-09-15. What landed
  after it, grant by grant and stream by stream: [README.md](README.md), *Provenance*.
- CannObserv/watcher#319 - the other end of #44's mirror: [docs/LWW-CAP.md](docs/LWW-CAP.md).

## Detail Docs

- [docs/STREAMS.md](docs/STREAMS.md) - which streams exist; who produces, consumes and drains each
- [docs/NON-STREAM-KEYS.md](docs/NON-STREAM-KEYS.md) - keys that are not streams: Replicator's dedupe keys
- [docs/DLQ-DRAINING.md](docs/DLQ-DRAINING.md) - who writes, triages and backstops each `*.dlq`, the capture, and the `XTRIM MINID` drain
- [docs/NETWORK-PATHS.md](docs/NETWORK-PATHS.md) - where each participant runs, its measured latency and path, the accepted DERP risk, reconnects, the node's public DNS through tailscaled (#159)
- [docs/CONSUMER-REGISTRATIONS.md](docs/CONSUMER-REGISTRATIONS.md) - the one-time reap of orphaned consumer registrations, and why it cannot recur
- [docs/BUS-HEALTH.md](docs/BUS-HEALTH.md) - changing the probe or reading a finding: its stream, memory, DLQ, loss and disk checks, and why
- [docs/LOSS-DETECTION.md](docs/LOSS-DETECTION.md) - a `stream-reset`, `stream-shrank` or `entries-removed` finding: a trim or a wipe
- [docs/LWW-CAP.md](docs/LWW-CAP.md) - full-set length thresholds, read off the stream
- [docs/MEMORY-PROTECTION.md](docs/MEMORY-PROTECTION.md) - the `maxmemory` cap: broker#1 R5's three producers survive it, Processor by reclaim; why `noeviction` is load-bearing beyond refusing writes
- [docs/UNDELIVERED-CONSUMERS.md](docs/UNDELIVERED-CONSUMERS.md) - a consumer that stopped reading: why `pending`, `lag` and `idle` are each blind to it, and what the probe compares instead
- [docs/HOST-DISK.md](docs/HOST-DISK.md) - what else fills `/`, and the disk GC that prunes it
- [docs/RECOVERY.md](docs/RECOVERY.md) - losing the node or its data: the backup and its findings, the restore
- [docs/RESTART-WINDOW.md](docs/RESTART-WINDOW.md) - restarting `valkey-server`: the runbook and its symptom playbook
- [docs/INCIDENT-2026-09-10.md](docs/INCIDENT-2026-09-10.md) - `databases 1` wiping db0, and why `BGREWRITEAOF` comes first
- [docs/NODE-CREDENTIALS.md](docs/NODE-CREDENTIALS.md) - `acladmin`/`brokeradmin` as encrypted credentials: mint, rotate, limits; *Loading the helpers*, the one `cred`/`rcli` recipe (#132)
- [docs/ACL-CUTOVER.md](docs/ACL-CUTOVER.md) - how the cluster moved onto per-service ACL users, and the order a new one repeats; to change a grant, [deploy/README.md](deploy/README.md)
- [docs/CI.md](docs/CI.md) - the shellcheck hook, action pins, Dependabot and how its PRs land; the co-pypi index and who holds its token (#144)
- [docs/SKILLS.md](docs/SKILLS.md) - the vendored agent skills, their refresh hook, the context cadence
- [docs/SOCRATICODE.md](docs/SOCRATICODE.md) - semantic search over this repo and its four siblings: the tool table, the prefetch, graph health, index scope

<!-- BEGIN socraticode-policy -->
## Code Exploration Policy

SocratiCode is the preferred semantic-search tool here once indexed (the
cohort's shared Qdrant on `co-index` + on-disk graph; manifest
`.socraticodecontextartifacts.json`). Its MCP tools are **deferred** - schemas
load only after the `ToolSearch` prefetch that
`.claude/hooks/socraticode-reminder.sh` prints each session.

**Negative rule.** Use SocratiCode MCP tools first for semantic questions
("where is X", "how does Y work", "what depends on Z"). Reach for `grep`/`rg`
only on exact strings (error messages, log lines, known symbols). Reserve the
Explore subagent for path-pattern walks (`*.py` under `src/broker/`), not
semantic search.

| Goal | Tool |
|------|------|
| Where is X defined / how does Y work / what touches Z | `codebase_search` |
| Exact string or regex (errors, log lines, known symbols) | `grep` / `rg` |
| Imports/dependents of a file - blast radius of a change | `codebase_graph_query` / `codebase_impact` |

Full tool table, prefetch query, per-tool guidance: [`docs/SOCRATICODE.md`](docs/SOCRATICODE.md).
<!-- END socraticode-policy -->
