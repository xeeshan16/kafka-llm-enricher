# ADR 0006: Scheduled ledger retention, off by default

- Status: accepted
- Date: 2026-12-08

## Context

Version 0.1.0 stored one ledger row per distinct input (pipeline, prompt version, model and input
hash) and one budget row per pipeline, tenant and window, and never removed any of them.
`ResultLedger.purgeCompletedBefore` and `PostgresBudgetStore.purgeWindowsBefore` existed, but
nothing called them. Three kinds of rows grow without bound in a long-running deployment:

1. **Completed results.** Each holds the canonical enrichment JSON. They are what makes a replay
   free, so deleting one has a price: the same input processed later is paid for again.
2. **Abandoned leases.** An `IN_FLIGHT` row whose worker died, or whose release failed after the
   record went to the dead-letter topic, stays forever unless the same key is claimed again. A
   lapsed lease already lets the next claim through, so it is pure waste.
3. **Budget windows.** Useful for spend reports for a while; dangerous to delete while current,
   because a forgotten window lets a tenant spend its cap a second time.

On PostgreSQL a single `DELETE ... WHERE completed_at < ?` over a large backlog holds row locks
for the whole statement, competes with workers that are reading hits from the same rows, and
produces one large transaction.

## Decision

- A framework-free `LedgerRetention` in the core purges each kind with its own age
  (`completed-results` 30 days, `expired-leases` 1 day, `budget-windows` 400 days; `0` keeps a
  kind forever). Each kind runs on its own, and a failure is reported without stopping the
  others.
- The budget cut-off is the earlier of "now minus the age" and the first of the current month (the
  earliest start of any window that may still be current, daily or monthly), so no configuration
  can remove a current window.
- `ResultLedger.purgeExpiredLeasesBefore` and `BudgetStore.purgeWindowsBefore` are default methods
  returning `0`, so existing custom implementations keep compiling.
- PostgreSQL deletes in batches (`batch-size`, 1,000 rows) of auto-committed statements that pick
  their rows with `FOR UPDATE SKIP LOCKED` and delete them by `ctid`. A row a worker is touching
  right now is left for the next run instead of being waited for, and several instances can purge
  at the same time without blocking each other. Migration V3 adds a partial index on
  `lease_expires_at` for `IN_FLIGHT` rows, so finding abandoned leases does not scan the completed
  results.
- The Spring starter runs it in its own daemon thread (`SmartLifecycle`, fixed delay `interval`,
  first run after `initial-delay`) rather than with `@Scheduled`, so the application does not have
  to enable Spring's scheduler. Micrometer meters (`enricher.ledger.purged`,
  `.purge.failures`, the `enricher.ledger.purge` timer and a last-success gauge) come from a
  listener registered only when a `MeterRegistry` is present.
- Retention is **off by default** (`enricher.ledger.retention.enabled=false`). It deletes data,
  and the right age for completed results depends on how long inputs can be replayed, which only
  the operator knows.

## Consequences

- Operators who turn it on get bounded tables and a metric to alert on when purging stops
  (`enricher_ledger_purge_last_success_seconds`).
- A completed result older than `completed-results` is paid for again if its input comes back.
  The documented rule: keep results at least as long as the input topic's retention plus the
  longest a record can wait on the deferred topic.
- Every instance runs the purge; with N instances the index range is scanned N times per interval.
  That is cheap next to the work itself, and it avoids electing a leader. An advisory lock can be
  added later if it ever matters.
- Building the V3 index blocks writes to the ledger while it reads the table once. On a very large
  ledger, the index can be created `CONCURRENTLY` beforehand; the migration uses `IF NOT EXISTS`
  and then does nothing.
- Deleting by `ctid` relies on the selected rows staying locked by the same statement, which holds
  because the sub-select takes `FOR UPDATE`.
