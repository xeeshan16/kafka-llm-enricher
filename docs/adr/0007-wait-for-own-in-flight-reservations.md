# ADR 0007: Wait for this instance's in-flight reservations before going over budget

- Status: accepted
- Date: 2026-12-15

## Context

ADR 0004 makes every paid call reserve its worst case (prompt estimate plus `max-output-tokens`)
against the tenant's cap, and settle to the real usage when the call returns. That keeps the cap
hard across workers and replicas. It has a side effect that 0.1.0 did not handle.

A consumer runs up to `max-in-flight` records at once (16 by default). Near the end of a tenant's
window, the reservations of calls still in flight can fill the remaining budget, although they
will give most of it back when they settle: with the default 512-token output cap and answers
of about 60 tokens, a call reserves several times what it uses. Every record that asks for budget
meanwhile was denied at once and handled as over budget: deferred until the window resets (a day
or a month), skipped, or downgraded. A denial takes microseconds and a call takes seconds, so a
backlog of that tenant drains into the deferred topic almost immediately.

Measured with `TenantBudgetsTest.inFlightReservationsNoLongerDeferRecordsThatFit` (16 workers,
300 records, a 20,000-token cap, 612 tokens reserved and 160 used per call, 20 ms per call): 79
calls were granted and 221 records deferred, with 12,640 of the 20,000 tokens spent. At most 122
calls can fit (121 x 160 + 612 <= 20,000), so 43 records were deferred while the tenant still had
room for them. `PostgresBudgetStoreIT` repeats it on the PostgreSQL store with 250 ms calls: 117
granted, 5 deferred with room left. Both numbers come from CI run
[49547494179](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/49547494179).

## Decision

`TenantBudgets` keeps, per budget key (pipeline, tenant, window), the reservations it granted and
has not settled or refunded. When the store refuses a charge:

- if the charge would fit once those reservations were gone, and there are some, `reserve` waits
  for one of them to be settled or refunded and asks the store again, for at most
  `contention-wait` in total;
- otherwise, or when the wait runs out, the decision is `Denied` as before.

The store still decides every grant with its atomic conditional charge, so no combination of
waits can push spend over the cap. Only the moment a worker gives up changes.

A generation counter bumped on every settle and refund, read before the refused charge, means a
release that lands between the refusal and the wait is not missed.

The starter exposes it per pipeline as `budget.contention-wait`, 5 s by default. A worker waits
while it holds the record's ledger lease, so the wait is added to every call in the worst-case
lease that startup compares with `enricher.ledger.lease-ttl` (`(115 s + 5 s) x 2 = 240 s` with
the defaults and one repair, equal to the default lease). The six-argument `TenantBudgets`
constructor keeps the old behaviour (no wait) for code that builds budgets by hand.

## Alternatives considered

- **Reserve less than the worst case** (the median or a high percentile of the outputs seen so
  far). Fewer false denials, but concurrent workers could then jointly cross the cap by up to
  `max-in-flight x (output cap - estimate)` per instance. The hard cap is a feature that tenants
  and finance rely on; this would trade it away for throughput.
- **Track reservations in the store** (`reserved_tokens` and `reserved_cost_micros` columns),
  so every replica can tell contention from exhaustion. This is the complete fix across replicas,
  but it changes the store contract and the table, needs a way to expire reservations of workers
  that died, and every custom store would have to implement it. Kept on the roadmap.
- **Retry denied records through the retry topics** instead of waiting. Retry delays are seconds
  to minutes and each pass costs a produce and a consume; waiting in place for a release that is
  usually a fraction of a call away is cheaper and keeps per-key order.
- **Sleep and poll** instead of waiting on releases. Simpler, but either slow (long sleeps) or
  noisy on the store (short ones). Releases are local events, so a condition variable is exact.

## Consequences

- With the in-memory store, or with one instance on PostgreSQL, a record is handled as over budget
  only when the tenant's spend plus the call's worst case really exceeds the cap. In the measured
  scenario all 122 calls that can fit are granted, on both stores, and spend ends at 19,520 of
  20,000 tokens.
- Reservations held by other replicas are invisible to this instance and still count like spend,
  so with several replicas on one tenant some early denials remain. The store-level reservation
  columns above would remove them.
- A record can wait up to `contention-wait` before it is deferred, and holds a worker while it
  waits. Denials that do not depend on in-flight calls are still immediate.
- A reservation whose settle or refund throws is still released locally, so waiters are woken;
  its estimate stays charged in the store, as before.
- Waits are logged at debug level; there is no metric for them yet.
