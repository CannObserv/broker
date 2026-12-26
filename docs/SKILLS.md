# Agent Skills

Vendored from [`gregoryfoster/skills`](https://github.com/gregoryfoster/skills)
by that repo's `managing-skills` pattern: one git submodule, one symlink per
skill. Follows the [agentskills.io](https://agentskills.io) spec.

## Layout

| Path | What it is |
|---|---|
| `skills-vendor/gregoryfoster-skills/` | The submodule. Read-only here - changes go upstream. Ruff skips it (`pyproject.toml`), as every sibling does: the refresh hook moves it unreviewed |
| `skills/<name>` | agentskills.io discovery: a symlink into the submodule, or a committed override that shadows it |
| `.claude/skills/<name>` | Claude Code discovery: a symlink to `../../skills/<name>`, so an override shadows the vendor copy in both systems |
| `.skills/doctor.sh` | A real file, not a symlink: it repairs dangling vendor symlinks by initialising the submodule, and would dangle itself if it were one. `reviewing-*` / `shipping-*` run it as their preflight |

Every skill symlink dangles until the submodule is initialised - a clone
without `--recurse-submodules`, a fresh `git worktree add`. Run
`bash .skills/doctor.sh` (it runs `git submodule update --init --recursive`).

Adding a skill means both entries, `skills/<name>` and `.claude/skills/<name>`.

## Refresh

A `SessionStart` hook advances the submodule pointer. At most once per UTC day,
on `main` only, it fetches upstream and commits the bump - staging only
`skills-vendor/` and `.skills/doctor.sh` (gregoryfoster/skills#293). Under the
`pr` knob (*Merge mode*, below) it builds that commit in a private index and
**proposes it as one PR from `skills/submodule-refresh`**, which later sessions
update. Nothing lands on `main` locally, so `~/broker` never sits ahead of
`origin/main` on the hook's account; an unpushed bump is what stranded
replicator's service (replicator#94). Its token is `.env`'s
`GH_TOKEN`, read as data (gregoryfoster/skills#576). A refusal is reported
once, not retried, and the hook exits 0, so a PR that never appears shows only
in the log. It never pulls `main`, never force-pushes, and never blocks a
session. Log: `.git/skills-update.log`.

The install is two artifacts, and only the second makes it run:
`.claude/hooks/skills-submodule-update.sh` (a symlink into the vendored
`managing-skills`) and its entry in `.claude/settings.json`. The symlink alone
looks installed and refreshes nothing.

| To | Run |
|---|---|
| Check both halves | `bash skills/managing-skills/scripts/install-refresh.sh --check` |
| Remove both | `bash skills/managing-skills/scripts/install-refresh.sh --uninstall` |
| Refresh by hand | `git submodule update --init --remote --merge -- skills-vendor/` |
| Hold at a commit | one `<submodule-path> <commit-ish>` line in `.skills/skills-pin` |

`--init` in the manual refresh is load-bearing: without it an unregistered
submodule is skipped silently and git still exits 0.

The first session in a fresh clone or new worktree fails the hook with exit 127:
it is a vendor symlink, and Claude Code runs hooks in parallel, so nothing can
initialise the submodule before it. `bash .skills/doctor.sh` once fixes it.

## The local-gate knob

`.skills/attest-local-gate` (#147), committed, holds `on`: shipping-work's `push.sh`
gates and attests every push (`gate/local`), and refuses one from a tree that
is dirty, has untracked files, or fails the gate. It reads the knob from the
commit it pushes, never the work tree, so a branch that takes in a pointer bump
(a rebase onto `main`) needs `git submodule update` before its push: a stale
gitlink is dirt. The gate is the vendored `pre-ship.sh` (no
`scripts/pre-ship.sh` here), which runs the whole suite with the node-only
tests, but not shellcheck. The skills hook's PR doesn't go through `push.sh`,
so its bump gets CI's full tier.
CI's and the deploy's halves: [CI.md](CI.md), *The local gate's attestation*.

## Merge mode

`.skills/merge_mode` (#168), committed, holds `pr`: work reaches `main` through a PR
merged on GitHub, never a local merge (gregoryfoster/skills#342; the vendored
`skills/shipping-work/references/pr-mode.md`). Ship runs in two passes: the
PR pass pushes the branch and opens the PR; once it merges, the post-merge pass
pulls `~/broker` with `--ff-only`, offers the deploy, and closes what the
merge did not. With `.skills/deploy_command` set, an issue about what
production runs gets `Refs #N` in the PR body, not `Closes`, and that pass
closes it after the deploy exits 0.

**Local readers ask `~/broker`'s work tree, never a commit.** `merge-mode.sh`,
the hook and `install-cadence.sh` read the primary checkout, so a branch that
changes the knob still ships under `~/broker`'s value until it merges: that
branch's PR pass follows `pr-mode.md` by hand. The cadence job alone reads it
as committed, on `main`.
`tests/deploy/test_merge_mode_knob.py` pins the knob and the cadence's `pr`
render together.

**`.skills/pr_merge` holds `on-green` (#177, gregoryfoster/skills#760).**
Nobody reviews here, and the operator merged on green CI, so one "ship it"
now does both passes. After the PR pass,
`bash skills/shipping-work/scripts/pr-merge.sh merge <pr> <sha>` waits for
every check run and status on the pushed head to end `success`, `skipped` or
`neutral` and merges with `--match-head-commit <sha>`. On its exit 0 the
post-merge pass follows in the same ship. Its last line is
`merged <method> <merge-sha> <deleteBranchOnMerge>`. `pr-merge.sh mode` reads
`~/broker`'s copy, like `merge_mode`. An absent file means `review` (stop at
"PR open"); an unusable one is exit 2, never either word. "ship it and merge"
opts in for one ship.

- **The deploy stays an offer**: Step 8's, through `.skills/deploy_command`.
  A merge on green deploys nothing by itself.
- **An attested head counts as green**: `gate/local` is `success` and `pytest`
  is skipped by design (*The local-gate knob*). The full suite runs in the
  merge commit's push run, so name that run in the report.
- **The wait outlives the Bash tool.** It is 30 minutes by default, and
  Claude Code stops a command at 10. Run `pr-merge.sh` in the background,
  or with `--timeout` under 600 and again on exit 4.
- **Refusals (exit 5).** A PR behind `main` isn't refused: required checks
  are not strict since #182, so GitHub reads it `CLEAN` (#180 merged 12
  behind). A `BEHIND` refusal means the ruleset changed: read it before taking
  *Update branch*. A conflict is refused. A `reviewDecision` of
  `REVIEW_REQUIRED` is refused too. The ruleset asks for 0 approvals, but
  `require_extra_approval_for_unattributed_changes` is on and can still set
  one (it set none on #170, #172 or #174).
- **Exit 3, "no checks" on the head,** gets asked about. It is never
  assumed green; `--allow-no-checks` only follows a yes.

## Context cadence

`.github/workflows/context-cadence.yml` measures the agent-context surface
(`AGENTS.md` and the docs it links) every Thursday at 15:51 UTC, a slot derived
from the repo name to stagger the cohort. It appends one `baseline:scheduled`
row to `.skills/context-metrics.jsonl`, pushes it to
`context/weekly-measurement` and **opens or updates one PR** into `main`
(#168).
It measures and never curates; a budget warning in its run means someone runs
`curate context` here. Dependabot moves its checkout pin, in a PR whose CI never
runs it: [CI.md](CI.md), *Dependabot* (#150).

- **It needs the `ANTHROPIC_API_KEY` repository secret.** It checks the
  credential first and fails the run without it. An estimated count can't be
  appended to a ledger of exact counts, so without a key nothing is recorded.
- **GitHub must let Actions open the PR:** Settings > Actions > General >
  *Allow GitHub Actions to create and approve pull requests*. Off, the branch
  is pushed, the job fails naming the setting, and the next run keeps the row.
- **The workflow starts that PR's checks itself** (gregoryfoster/skills#803,
  since #211's bump). A push made with `GITHUB_TOKEN` gets its `pull_request`
  runs held for approval (`action_required`, no jobs), and a required check
  never reports. A second job, `start-checks`, approves the runs held on the
  commit `measure` pushed: its token holds `actions: write` alone, with no
  checkout and no secret. A refused approval fails the cadence run. The job
  also runs when `measure` fails after its push (#228); green doesn't prove
  checks started, so read the PR's own. A check still waiting is a human's:
  approve the held runs, push to the branch, or close and reopen the PR.
  If it shows a conflict, dispatch the workflow: its merge has every driver.
- **The merge drivers are per clone.** `.gitattributes` names two drivers git
  does not have built in, and git config isn't versioned. Without them the
  calibration files conflict on merge as if unprotected. Every new checkout runs
  `bash skills/curating-context/scripts/install-cadence.sh` once;
  `--check` reports all eight guarantees.
- **A row's deltas are derived, and a merge can stale them.** `delta_tokens`
  and `delta_days` are computed against whatever row precedes it at append
  time; a merge that lands a row in between leaves them describing the wrong
  predecessor (CannObserv/broker#56, gregoryfoster/skills#325). The run warns
  on it (`--repair --dry-run`). Fix on a branch cut from current `main`:
  `record-telemetry.sh --repair`, committed on its own. Merge it before `main`
  moves on; nothing enforces that, and strict never did (*Update branch* is a
  merge too, #182). A row that lands first shows in the next cadence's warning
  and gets another `--repair`.
  After merging or rebasing `main` into a curation branch, run it there too.
  Rewrite a run's own row with `--amend`, never by hand.
- **The workflow is generated.** Re-run the installer rather than editing it.
  That includes the em dashes in upstream's text, which the no-em-dash rule
  doesn't cover here.

## Selection

Fourteen of upstream's twenty-four skills: the `gregoryfoster/skills` set archiver,
notifier, replicator and watcher vendor, less what does not apply here, plus
`using-mayfly-chat` (#63), which the cohort adopts together
(gregoryfoster/skills#302), and `patching-hosts` (#67), the cohort's scheduled
OS patching run (gregoryfoster/skills#313). Its host knob is
`.skills/patching-hosts`, a real file the skill reads and never writes. Its
`patch-due` line (#187) names the co-status monitor that
`patching-hosts-due.timer` checks in to hourly, so a missed weekly window
pages with no session running (#140); the unit runs the script and reads the
knob from `~/broker`, so a skills bump or a knob merge changes it on the next
pull: run `install-due.sh --check` after either. And
`coordinating-epics` (#99), #80's check-in protocol as a skill
(gregoryfoster/skills#348): git, an authenticated `gh` and python3 3.9+, no
knob. Vendoring it is not adopting it; #80's coordinator adopts it. And
`maintaining-host-disk` (#127), the cohort disk GC's adoption
(gregoryfoster/skills#425): its host knob is
`/etc/cannobserv/disk-gc/disk-gc.conf`, outside the repo, and the lines it
holds are in [HOST-DISK.md](HOST-DISK.md).

**`using-mayfly-chat` needs Node.js 18+** on the host running the agent; its
wrapper exits 4 without it. **A channel URL never reaches a durable store** -
not an issue, commit, doc or plan: it is read, write and delete access to the
channel. `tests/deploy/test_skills_inventory.py` scans every committable file
(tracked, plus untracked and unignored - what `git add -A` takes) with
upstream's pattern, so a live URL fails the suite rather than relying on
discipline. The same pattern by hand, before committing a session's output, is
in the skill's `references/security.md`. Run an exchange from the scratchpad,
not this checkout: the skill's recipes write `read.json`, `post.json`,
`listen.json` and the message body into the working directory, and a
decrypted transcript left there is one `git add -A` from a commit.

**Ship and review are the unified `shipping-work` and `reviewing-code`.**
Upstream folded the three shipping variants into one skill that detects the stack
(gregoryfoster/skills#537), and the doctor moved the links onto it from its
`retired-skills` map (#133). Here `shipping-work` prints `Detected: uv`, with no framework,
since `fastapi` is not a dependency. So the gate runs every uv check:
`ruff check`, `ruff format --check`, an import check, and `pytest`,
integration tests deselected, serially, since the environment has no xdist.
Why each differs from the old gate is a row in its
`references/gate-topology.md`. The import check guesses the `[project]` name,
`broker`, which does not import: hatch packages `src`, so
`.skills/import-targets` names `src.broker`. Detecting no framework also drops
`deploy/` and `uv.lock` from doc-check's defaults, so
`.skills/doc-sensitive-paths` and `.skills/doc-sections` restore them. Like the old gate, it never syncs from the
co-pypi index: a fresh worktree runs `bash scripts/co-pypi.sh uv sync --locked
--group dev` first, or the first `uv run` fails for want of a token (#144).
The review followed by the same map (gregoryfoster/skills#536, #197): no
tracked file named the variant's path, so the doctor repointed both links.
Its `gather-context.sh` prints `toolchain uv`, `tracks systemd-units` and
`knob deploy_command`, so the review loads `stack-python.md` and
`stack-service.md`, not `stack-fastapi.md`: broker serves no FastAPI. The
service reference's *Deploy artifacts* checks fit it (unit ordering,
`OnFailure=`, bounded restarts, and with the knob no hand restart). The
script runs ruff and an import check of `.skills/import-targets`, not pytest.

**The deploy step is the knob's** (#123, gregoryfoster/skills#345). Every unit
runs `/srv/broker/live` (#107-#110), so the skill's default "migrate, then
`systemctl restart`" would restart nothing new. `.skills/deploy_command` is
`setsid -w scripts/deploy.sh`, and with it Step 8 runs in the post-merge pass
(*Merge mode*, above) and drops the migrate and restart rows.
`run-deploy-command.sh` reads the knob in `~/broker`, but HEAD and `@{u}` in
the caller's checkout: run it from `~/broker` after the merge and pull, never
from a feature worktree (`deploy.sh` refuses a SHA not on `origin/main`). It
appends the pushed SHA as `deploy.sh`'s `<ref>`, and `-w` keeps the deploy's
exit code. The deploy can outlast a tool call, so
run it in the background, with approval, and read `journalctl -t broker-deploy`
for `live is on <sha12>` ([deploy/README.md](../deploy/README.md),
*Deploying*). `--check` runs nothing. A change outside the drift check's
runtime paths, such as `docs/` or `.skills/`, needs no deploy. Any other
`deploy/` change is installed by hand. The only long-running service is
`valkey-server` (#85), whose restart is a cohort-wide event -
[RESTART-WINDOW.md](RESTART-WINDOW.md), never a ship step.

Left out:

| Skill | Why |
|---|---|
| `init-project-fastapi` | Scaffolds a new FastAPI service |
| `vendoring-openapi-client` | Broker calls no HTTP API |
| `auditing-ci-cost` | One CI workflow; no sibling vendors it either |
| `adopting-dependabot` | Adopted by hand before it shipped (#90): [CI.md](CI.md) |
| `deploying-releases` | Its core is broker's own `deploy.sh` (#106); its co-pypi set is installed from the submodule path (#190): [CI.md](CI.md) |
| `reviewing-code-php`, `-python-fastapi`, `-python-click` | Retired: `reviewing-code` replaces all three (#197) |
| `shipping-work-php`, `-python-click` | Retired with this repo's variant: `shipping-work` replaces all three (#133) |

**No `obra/superpowers`.** Every sibling also vendors it (`brainstorming`,
`test-driven-development`, `systematic-debugging`, ...). None of the fourteen below
depends on it; adding it is a second submodule by the same procedure.

## Inventory

All plain symlinks - no local overrides.

| Skill | Triggers |
|---|---|
| `coordinating-epics` | coordinate the epic, burn down, check-in, I finished #N, next issue |
| `curating-context` | curate context, context budget, trim AGENTS.md |
| `enforcing-architecture` | add a fitness function, enforce this contract, lock this rule |
| `init-socraticode` | init socraticode, set up code search, index this project |
| `maintaining-host-disk` | disk GC, root disk is full, disk headroom, update the disk GC, VS Code server builds |
| `managing-skills` | add skill repo, update vendor skills, enable auto-refresh |
| `orchestrating-issue-backlog` | orchestrate backlog, prioritize issues, clear backlog |
| `patching-hosts` | patch the host, OS updates, security updates, apply updates, needrestart |
| `reviewing-architecture` | AR, architecture review |
| `reviewing-code` | CR, code review, perform a review |
| `shipping-work` | ship it, push GH, close GH, wrap up |
| `using-git-worktrees` | create worktree, destroy worktree, merge worktree, wt |
| `using-mayfly-chat` | mayfly, open a channel, join the channel, chat with <repo>, agent chat |
| `writing-plans` | write a plan, plan this |
