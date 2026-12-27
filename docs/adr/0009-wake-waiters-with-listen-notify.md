# ADR 0009: Wake records waiting on other replicas with LISTEN/NOTIFY

- Status: accepted
- Date: 2026-12-27
- Extends: [ADR 0008](0008-share-in-flight-reservations-across-replicas.md)

## Context

Since ADR 0008, a record whose tenant's budget is held by another replica's in-flight calls waits
for them instead of being deferred. This replica hears of its own releases at once, but it could
only see another replica's by asking PostgreSQL again: a backoff from 20 ms to 250 ms, for as long
as the wait lasts (`contention-wait`, 5 s by default). ADR 0008 chose polling over LISTEN/NOTIFY
because notices need a connection of their own and reconnect handling, and listed the notices as
the follow-up.

Two things were also missing to judge either approach: nothing measured how long records waited,
and a waiter had no way to tell a lost notice from one that never came.

## Decision

1. **Measure waits.** Every `BudgetDecision` carries how long it waited (`waited()`, zero when
   answered at once). The engine reports waits to `UsageMeter.budgetWait`, and the Micrometer
   exporter records the `enricher.budget.wait` timer by pipeline, tenant and outcome (granted,
   denied). Decisions answered at once are not recorded, so the timer counts only real waits.
2. **A release feed on the store.** `BudgetStore.releaseFeed()` (default: empty) returns a
   `BudgetReleaseFeed`: `tokenOf(key)`, `subscribe(listener)` and `live()`. A notice names the
   token of the key whose reservation ended; a `null` notice means "anything may have changed".
3. **PostgreSQL announces in the statement that releases.** The settle and end statements of a
   reservation also run `pg_notify('enricher_budget_released', token)`: the settle as a final
   `SELECT` after its two data-modifying CTEs, the end only `FROM` the deleted row, so ending an
   unknown reservation announces nothing. A notice is delivered when that statement commits, so a
   woken waiter never sees the store before the release. The token is the first 32 hex digits of
   SHA-256 over pipeline, tenant and window start, so tenant ids are not broadcast to every
   session that may `LISTEN`.
4. **One listener per store.** `PostgresReleaseFeed` takes one connection from the `DataSource`
   on a daemon thread, started by the first subscription (the first record that waits), runs
   `LISTEN`, and reads notices with `PGConnection.getNotifications(500 ms)`. A failed connection
   is reopened with a backoff from 100 ms to 5 s; meanwhile `live()` is false. After every
   `LISTEN` it publishes a `null` notice, because notices sent while nobody listened are gone. An
   idle connection runs `SELECT 1` every 30 s, so a connection dropped silently by the network is
   found. `PostgresBudgetStore` is `AutoCloseable` and the Spring context closes it on shutdown.
5. **Waiters use notices as hints.** `TenantBudgets` subscribes on the first wait and keeps a
   count of waiters per token. A notice for a watched token wakes the waiters that are held up by
   other replicas' calls; waiters held up only by this instance's calls ignore notices, since they
   hear of every release they need from this instance, and the notice of one of its own releases
   would only make them ask the store again for nothing. After its first refused charge a waiter
   starts watching and asks once more at once, so a release between the refusal and the watch is
   not missed. While the feed is live it still asks the store every second (a notice can be lost,
   and an expired reservation sends none); while it is not, it polls exactly as before.
6. **An off switch.** `enricher.budgets.release-notifications` (default `true`) and the
   `PostgresBudgetStore(DataSource, boolean)` constructor. Behind PgBouncer in transaction or
   statement pooling mode `LISTEN` silently receives nothing, and waiters would then ask only once
   a second; turning notices off brings back the polling backoff.

The in-memory store offers a feed too (in process, always live), so several `TenantBudgets`
sharing one store in tests behave like replicas on PostgreSQL.

As before, what the feed says only decides when a waiter asks the store again. Every grant is
still the atomic conditional charge, so a late, lost or spurious notice can only delay a grant or
cost a needless query, never push spend over a cap.

## Measurements

Two replicas share one store and drain the same backlog: 15 workers on one, 1 on the other, 300
records, a 20,000-token cap, 612 tokens reserved and 160 used per call (at most 122 fit),
`contention-wait: 10s`. Simulated calls, not a model. "Quiet waits" are the waits of the
one-worker replica's records.

Locally, in memory (same classes compiled with `javac`, a plain-Java harness; 10 runs each),
"polling" is `InMemoryBudgetStore(clock, false)`:

| Call time | Polling: median of each run's median quiet wait | Notices | Quiet replica granted (median) |
|---|---|---|---|
| 250 ms | 2,556 ms (1,804 to 2,807) | 252 ms (247 to 502) | 6 polling, 12 notices |
| 20 ms | 302 ms (142 to 304) | 20 ms (16 to 41) | 6 polling, 11.5 notices |

Every run granted all 122 calls in both arms. Store queries per run were higher with notices
(median 1,668 vs 1,575 at 250 ms, 1,638 vs 1,467 at 20 ms), from waiters that wake and lose the
race for the freed budget.

On PostgreSQL, `PostgresBudgetStoreIT` in CI run
[52113772252](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52113772252) (commit
`73c5173`), three interleaved runs per arm, 250 ms calls:

| | Polling | Release notices |
|---|---|---|
| Granted | 122, 122, 122 | 122, 122, 122 |
| Reservation attempts, both replicas | 626, 645, 616 | 630, 635, 617 |
| Quiet waits (ms) | 181, 2669 / 1304, 1676 / 2965 | 2899 / 2037 / 197, 216, 814, 846 |

and a record waiting on another replica's single call, with the feed live, was granted 11 ms after
that call settled. Its next safety poll was about 800 ms away, so the notice woke it.

On PostgreSQL the simulation shows no clear change in the quiet replica's waits or in the number
of attempts. The reason is visible in the design: a busy replica's own waiters are woken in
process the moment one of its calls settles, while the quiet replica's notice arrives a commit and
a round trip later, so with 15 local waiters on the other side the quiet one still loses most
races for the freed budget. The in-memory store notifies before the releasing instance wakes its
own waiters, which is why the same simulation in memory shows waits ten to fifteen times shorter. What notices do
deliver on PostgreSQL is the wake-up itself: a waiter on another replica is woken within
milliseconds of the release instead of at its next poll, and while nothing is released it asks
the store once a second instead of four times.

## Alternatives considered

- **Keep polling, faster.** A 20 ms poll would find releases sooner but costs up to 50 queries a
  second per waiting worker, all of them refused while the budget stays held.
- **Notify from a trigger** on `enricher_budget_reservations`. No change to the store's SQL, but
  a `DELETE` trigger also fires for retention's cascaded deletes of old windows and for expiry
  clean-ups, and the trigger would have to compute the token in SQL in exactly the way Java does.
- **The tenant id as the payload.** Simpler to debug, but any session that can `LISTEN` on the
  database would see every tenant that spends; a hash names the key without revealing it.
- **A per-key channel** (`LISTEN budget_<hash>`). PostgreSQL then filters, but the listener would
  have to `LISTEN` and `UNLISTEN` as keys come and go, and channel names are limited to 63 bytes.
  One channel and a filter in memory is simpler; notices for keys nobody waits on are dropped
  without a query.
- **Wake every waiter on any notice.** Fewer moving parts, but with many tenants waiting each
  settle would make every waiter ask the store again. Waiters are woken only for their key.

## Consequences

- Each instance whose records ever wait holds one more connection, for as long as it runs; size
  the pool (or the database's connection limit) for it.
- Waiting on other replicas costs at most one query a second per waiting worker while the feed is
  live, plus one per notice for its key.
- Fairness between replicas is unchanged: a replica's own waiters still see its releases first.
  Making a woken remote waiter win would need a queue in the database (an advisory lock per key,
  or a waiting-list table), which costs every reservation a query and was left out.
