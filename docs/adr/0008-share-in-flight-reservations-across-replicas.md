# ADR 0008: Share in-flight budget reservations between replicas

- Status: accepted
- Date: 2026-12-22
- Extends: [ADR 0007](0007-wait-for-own-in-flight-reservations.md)

## Context

ADR 0007 lets a record wait when its tenant's budget is held only by worst-case reservations of
calls still in flight, instead of deferring it until the window resets. It only knew about the
calls of its own instance: `TenantBudgets` kept them in memory. With several replicas on one
PostgreSQL store, the reservations of the other replicas looked exactly like spend.

The case that hurts is a replica with little or nothing of its own in flight, for example one
whose partitions carry fewer of the tenant's records. When the busy replica's calls hold the
remaining budget, the quiet replica sees no call of its own to wait for and applies the
over-budget action at once: its records are deferred to the next day or month while the tenant
still has room. ADR 0007 listed store-level reservations as the complete fix and left them out
because they change the store contract and need a way to expire reservations of workers that
died.

Measured locally before the change, with the in-memory store shared by two `TenantBudgets` (two
replicas), 16 workers split 15 and 1, 300 records, a 20,000-token cap, 612 tokens reserved and
160 used per call (at most 122 calls fit), 10 runs each:

| Call time | Granted, reservations not shared | Granted, reservations shared |
|---|---|---|
| 20 ms | 98 to 122, median 117.5 | 122 in every run |
| 250 ms | 88 to 122, median 120.5 | 122 in every run |

## Decision

Every grant is recorded in the store as a reservation with an id and an expiry, and the store can
say what every instance has in flight for a budget key.

- `BudgetStore` gains `tryReserve(key, id, tokens, cost, limit, ttl)`, `settleReservation(key, id,
  tokens, cost, calls)` and `inFlight(key)`. Their defaults track nothing (`tryReserve` only
  charges, `settleReservation` only adjusts, `inFlight` is empty), so a custom store keeps
  compiling and keeps the ADR 0007 behaviour.
- PostgreSQL (migration V4) keeps reservations in `enricher_budget_reservations`, one row per call
  in flight, with a foreign key to the window's counter row (`ON DELETE CASCADE`, so purging a
  window takes its reservations with it). `tryReserve` is one statement: a data-modifying CTE does
  the existing conditional charge and the reservation row is inserted only from the row it
  returns, so a reservation never exists without its charge. `settleReservation` deletes the row
  and applies the settle in one statement. Expiry uses `clock_timestamp()`, so replicas with
  skewed clocks agree.
- The in-memory store tracks reservations too, so several `TenantBudgets` sharing one store in a
  process behave like replicas (and tests can simulate them).
- When the store refuses a charge, `TenantBudgets` asks `inFlight(key)`. If the store tracks
  reservations, the charge is worth waiting for when it would fit once every instance's in-flight
  reservations were gone; otherwise it falls back to its own, as before. Its own releases still
  wake it at once. When calls of other instances stand in the way it cannot be woken by them, so
  it asks the store again after 20 ms, doubling up to 250 ms, until `contention-wait` runs out.
- A reservation expires after `reservationTtl`, which the starter sets to `enricher.ledger.lease-ttl`
  (4 min by default): a worker holds a record's ledger lease for the whole call, so once the lease
  could have been taken over, the reservation stops counting as in flight. Its charge stays and
  counts as spend: the call may have been made and paid for.

What a store reports as in flight only decides whether a worker waits or gives up. Every grant is
still the atomic conditional charge, so a stale, wrong or missing answer can delay a denial or
bring it forward, but never push spend over a cap.

## Alternatives considered

- **Aggregate columns** (`reserved_tokens`, `reserved_cost_micros` on `enricher_budget_usage`), as
  the roadmap first suggested. One row instead of two, but an aggregate cannot expire the
  reservations of one dead worker: they would hold the tenant up forever, or need a heartbeat per
  instance to undo them. One row per reservation makes expiry a `WHERE` clause.
- **LISTEN/NOTIFY** to wake waiters on other replicas instead of polling. Exact and cheap on the
  database, but it needs a dedicated connection per instance outside the pool, reconnect handling,
  and works only on PostgreSQL. Polling happens only while a record is actually waiting on another
  replica's calls, at most 4 times a second per waiting worker after the first few, and ends with
  `contention-wait` (5 s by default).
- **Settling the dead worker's reservation to zero on expiry.** It would give the tenant its money
  back for a call that may well have been paid for, so the cap would no longer be hard. Expired
  reservations stay charged.
- **Separate statements** for the charge and the reservation row. Simpler SQL, and safe (the
  in-flight view only decides waiting), but another instance could briefly see a charge without
  its reservation and deny a record that fits. The CTE costs nothing extra.

## Consequences

- A record is handled as over budget only when the tenant's spend plus the call's worst case
  exceeds the cap, whichever replica the calls in flight belong to. In the simulation above all
  122 calls that fit were granted in every run.
- Each paid call writes and deletes one reservation row on PostgreSQL, in the statements it
  already ran, and a refused charge costs one more indexed query (`inFlight`). The reservation
  table holds one row per call in flight plus those of dead workers until their window is purged.
- Waiting on another replica's calls is bounded by `contention-wait`, like waiting on one's own;
  the record keeps its worker and ledger lease while it waits, and startup already counts the wait
  in the worst-case lease.
- A dead worker's reservations hold other replicas up for at most `reservationTtl`; after that
  they count as spend and denials are immediate again.
- `BudgetDecision.Granted` gains a `reservation` id. The four-argument constructor stays and
  creates a grant without one, which is settled the old way.
