# ADR 0010: Keep unusable answers in the ledger for a while (opt-in)

- Status: accepted
- Date: 2026-12-30
- Extends: [ADR 0002](0002-result-ledger-and-kafka-transactions.md),
  [ADR 0005](0005-mask-before-the-prompt-repair-after-the-answer.md)

## Context

The ledger stored only usable answers. An answer that was not JSON, broke the schema after every
repair prompt, or carried personal data under `output-pii: reject` was paid for, dead-lettered and
forgotten. Redriving a dead-letter topic is a routine operation (after an outage, or to check
whether a fix helped), and every redrive paid the model again for each of those records: the first
call and its repair prompts. With a temperature-0 model and an unchanged prompt the answer is
usually the same, so the redrive buys the same dead letter again.

The ledger key already contains the prompt version and the model, so the fix for a bad prompt or
model (a new prompt version, another model) is a new key and is not affected by anything stored for
the old one.

## Decision

1. **Opt-in, with a TTL.** `enricher.ledger.failed-answer-ttl` (default `0s`: store nothing, the
   previous behaviour). With a positive value, the lease holder replaces its lease with the failure
   through `ResultLedger.fail(key, token, failure, ttl)`; claims return `Claim.Failure` until the
   TTL passes, then the key can be claimed and paid for again like a lapsed lease.
2. **Only the model's last word is stored.** A failure is stored only when every repair the
   pipeline asks for was actually made. When a repair could not be made (no budget left, or the
   provider failed), the lease is released as before, because a later delivery may get the repair.
   Provider errors, timeouts and budget decisions are never stored.
3. **Classification only, never the answer.** `StoredFailure` holds the reason, the detail (the
   same text as the `enricher-failure-detail` header, cut to 1,000 characters), the model that
   answered and the tokens spent, repairs included. The rejected answer text is not stored.
4. **A stored failure is a ledger answer.** The record comes back as `EnrichmentOutcome.Failed`
   with the stored reason and detail and `ResultSource.LEDGER`; the dead letter carries
   `enricher-result-source: ledger` (`provider` when the delivery paid). Like a stored result, it
   is answered before the budget is asked, so a tenant out of budget still gets its dead letter.
   Copies of earlier `enricher-result-source` headers are dropped when a dead letter is redriven.
5. **A usable answer wins.** `complete` replaces a stored failure (a lapsed lease whose worker came
   back with a good answer), and `fail` never overwrites a completed result or another worker's
   lease.
6. **PostgreSQL.** Migration V5 adds the `FAILED` status, `failure_reason`, `failure_detail`,
   `failed_at`, `retry_after` and a partial index on `retry_after` for `FAILED` rows. The claim
   statement also takes over a `FAILED` row whose `retry_after` has passed, using the database
   clock like leases. Retention removes expired failures together with lapsed leases
   (`enricher.ledger.retention.expired-leases`).
7. **Metered separately.** `UsageMeter.storedFailureHit` (default method), the
   `enricher.ledger.failure.hits` counter by reason, and the savings added to
   `enricher.tokens.saved` and `enricher.cost.saved`. `enricher.ledger.hits` keeps counting only
   stored results.

## Consequences

- A redrive of a dead-letter topic is free for records whose failure is still stored: in
  `StoredFailureReplayIT` (real Kafka and PostgreSQL), 16 records with 12 unusable answers cost 28
  calls on the first pass and 0 on the redrive.
- A failure caused by a bug in the schema or the guard, with no prompt-version bump, repeats for up
  to the TTL. Bump `prompt-version` with such a fix, or keep the TTL short.
- A model that answers differently on a retry (temperature above 0) loses its second chance for
  the TTL. That is why the setting is off by default.
- `Claim` gained a variant, so code outside this project that switches exhaustively over `Claim`
  needs a new case. Custom `ResultLedger` implementations keep compiling: the default `fail`
  releases the lease, so they behave as before.
- The ledger now holds failure details, which can quote parts of an answer (a JSON parser message,
  a schema error). The threat model's advice for the ledger table applies to them.
