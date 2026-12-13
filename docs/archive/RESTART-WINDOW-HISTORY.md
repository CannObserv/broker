# Restart window history

The record behind [RESTART-WINDOW.md](../RESTART-WINDOW.md): the first window,
what it was for and how it ran. Moved out of the runbook in
CannObserv/broker#162 to keep it inside its context budget. History: nothing
here is a step to run. Step numbers are the runbook's (1a to 1d) and
[ACL-CUTOVER.md](../ACL-CUTOVER.md)'s (2 to 4); "this runbook" below is
RESTART-WINDOW.md as it stood then.

## The first window, 2026-09-10

> **Status, 2026-09-10.** The `aclfile` half of the window ran at 00:46 UTC,
> steps 2 and 3 followed rolling, and **step 4 retired the shared password at
> 14:18 UTC**, and **`databases 1` landed at 20:10 UTC**. Both halves of R4 are
> closed and this runbook is now a record rather than a plan. It is kept because
> the next cluster needs the shape, and because step 1a-bis is the one nobody
> should rediscover.
>
> The order that worked, all in one window with `default` re-enabled for it:
> `SAVE`, ship a backup off-node, `BGREWRITEAOF` and verify the base number
> advanced, add the directive to both files, restart, verify against a
> before-snapshot, `default off`. Zero `DB index is out of range` on the
> restart, every group at its position, 2 seconds of downtime.

**The window itself changes nothing for any service.** Every URL still says
`default:` when it ends, and `default` still has the same password. That is
deliberate: it puts the risky, reversible work *outside* the window, where it can
be done one service at a time with a rollback after each.

## What the window is for

Two directives, on two different axes of the same problem (R4: *a test credential
cannot reach production topic names*).

| Directive | Closes | Why it needs a restart |
|---|---|---|
| `databases 1` | the database-index axis - `SELECT 15` fails outright, so a repointed `REPLICATOR_TEST_REDIS_URL` has nowhere to land | `databases` is startup-only |
| `aclfile /etc/valkey/users.acl` | the topic-name axis - a `citest` credential that could not **name** a production topic; since CannObserv/broker#53, no test credential at all | `aclfile` is an **immutable** config; `CONFIG SET aclfile` fails |

Redis ACLs cannot partition by database index at all, which is why neither
substitutes for the other. Doing them together means R4 closes in one event.

Also requiring no change in a window: **`maxmemory` stays at 512 MB.** It was
re-derived with archiver on 2026-09-24 for the 8 GB node
(CannObserv/archiver#231). The reasoning is in `deploy/redis.conf.broker`, beside
the directive: the capped streams need ~92 MB, and the rest of the cap is runway
for the five streams nothing trims (broker#60). It is live-settable via
`CONFIG SET` anyway, so it never needs a window, and changing it stays a joint
decision with archiver (*the OOM seam*).

## The cutover's window, after it

Moved out of the runbook in CannObserv/broker#167, to keep it inside its
context budget. Both describe the window the cutover needed, which has had no
successor since CannObserv/broker#52; [ACL-CUTOVER.md](../ACL-CUTOVER.md),
step 4, holds the ordering for a new cluster.

Step 1d, after its `pytest` line:

**No failure is expected.** Until CannObserv/broker#52 two were - `default`
was live `on` for the window against a tracked file that says `off` - and they
were the finding if they survived the close. There is no window state now, so
`default` live `on` is drift, whenever it is seen.

*What not to do*:

- **Do not do step 4 before steps 2 and 3.** `user default off` with any client
  still on `default:` locks that client out. `CLIENT LIST` grouped by `user=`
  is the check, and it showed zero `default` connections before the flip.
