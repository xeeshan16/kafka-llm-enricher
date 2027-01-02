# Roadmap

What comes after `v0.1.0`. Items marked **good first issue** are small, self-contained and covered
by existing tests to copy from. Open a pull request against `dev` (see
[CONTRIBUTING.md](../CONTRIBUTING.md)); larger items deserve a short design note in the PR first.

## Delivery and the ledger

- **Retention by last use**: keep a completed result for `completed-results` after its last ledger
  hit rather than after it was stored, so inputs that keep coming back stay free. Needs an index on
  `coalesce(last_hit_at, completed_at)` and a look at what it costs every hit.
- **Write-ahead "answer received" marker** to close the last duplicate-call window (a worker that
  dies after the model answered but before the answer was stored).
- **Redis ledger** for teams without PostgreSQL next to the service, behind the existing
  `ResultLedger` interface, with the same Testcontainers contract tests as `PostgresResultLedgerIT`.

## Cost and rate limits

- **Shared rate limits across replicas** (a token bucket in PostgreSQL or Redis) instead of a
  per-instance share of the key's quota.
- **Provider-reported token usage everywhere**: the fake estimates four characters per token; add a
  pluggable `TokenEstimator` (for example a tokenizer per model family). **good first issue** for the
  interface, larger for real tokenizers.
- **Budget reservations closer to reality**: reserve the prompt estimate plus the median output size
  seen so far instead of the full output cap. Waiting for in-flight reservations (ADR 0007) removed
  the worst effect of over-reserving without giving up the hard cap; a smaller reservation would
  still let a tenant use its last few calls, but needs a bound on how far concurrent calls may
  cross the cap.
- **Fair wake-ups across replicas**: a replica's own waiters see its releases in process, before
  the notice reaches other replicas, so on PostgreSQL a quiet replica still loses most races for
  freed budget (ADR 0009). A queue per key in the database (an advisory lock or a waiting-list
  table) would make the order fair at the price of a query per reservation; measure with the
  replica simulation in `PostgresBudgetStoreIT` first.
- **A Grafana panel for budget waits** (`enricher_budget_wait_seconds`, p95 by outcome). The
  series appears only after the first wait, so the dashboard check in CI needs a run that waits.
  **good first issue**

## Quality and safety

- **More PII detectors**: national identifiers (with check digits) and postal addresses, as
  `PiiDetector` implementations with tests in `PiiMaskerTest`. **good first issue** (one detector per
  PR)
- **Eval dataset v2**: more categories, multilingual notes, adversarial injections that target the
  summary field; keep the generator seeded and the labels exact.
- **Gate with a hosted model**: a `workflow_dispatch` job for an OpenAI-compatible hosted model
  (secret-gated, all 240 cases), with its own stored baseline. The gate itself exists (see below);
  only a CPU model runs in CI today.
- **Semantic cache** (opt-in): answer near-duplicate events from the ledger by embedding similarity,
  with the hit threshold reported by the eval harness. `EmbeddingProvider` exists for this.

## Integration

- **Publish the image to GHCR** on tags, with an SBOM and a signature.
- **Avro and Protobuf input** via Schema Registry serdes, with the event rendered as JSON for the
  prompt.
- **More providers**: AWS Bedrock and Google Vertex AI behind `LlmProvider`, tested against a local
  stub server like `HttpProvidersTest`. **good first issue** for one provider.
- **Consumer lag and ledger table size** on the Grafana dashboard. **good first issue**
- **Kotlin DSL example** of a pipeline bean and a `@Bean LlmProvider` override in the README.
  **good first issue**

## Operations

- **`kubectl`-free replay tooling**: a small CLI or actuator endpoint that re-publishes a time range
  of an input topic for a pipeline, relying on the ledger to keep it free.
- **Per-pipeline dashboards** generated from the configured pipelines by
  `scripts/build-dashboard.py`.

## Done since v0.1.0

- **Eval gate** (unreleased): with `EVAL_BASELINE` set, the eval compares its answers with a stored
  run case by case (exact McNemar, Holm-corrected over five fields including injection
  resistance) and fails when quality got worse; CI gates the fake in the build
  job and a local model in the Ollama job ([ADR 0011](adr/0011-paired-eval-gate.md)).

- **Stored dead-lettered answers** (unreleased): with `enricher.ledger.failed-answer-ttl` set, an
  answer still unusable after every repair is kept as a `FAILED` ledger row (reason, detail, model,
  tokens; never the text), so a redriven dead letter is dead-lettered again without a call until
  the TTL passes; a usable answer completed later replaces it
  ([ADR 0010](adr/0010-store-unusable-answers.md)).

- **Release notices instead of polling** (unreleased): the statements that end a budget reservation
  send `NOTIFY` with a hash of the key and each instance listens on one connection, so a record
  waiting on another replica's calls is woken when they settle; a once-a-second safety poll covers
  lost notices, polling comes back while the listener reconnects, and
  `enricher.budgets.release-notifications=false` turns it off for PgBouncer
  ([ADR 0009](adr/0009-wake-waiters-with-listen-notify.md)).
- **A metric for budget waits** (unreleased): `enricher.budget.wait` by pipeline, tenant and
  outcome, recorded only for reservations that waited.

- **Reservations visible across replicas** (unreleased): every paid call is a row in
  `enricher_budget_reservations`, written and deleted in the statements of its charge and settle,
  so a replica waits for the in-flight calls of every replica instead of only its own; expiry with
  the ledger lease makes a dead worker's charge count as spend
  ([ADR 0008](adr/0008-share-in-flight-reservations-across-replicas.md)).
- **Contention is not exhaustion** (unreleased): a record that does not fit only because this
  instance's own in-flight calls hold their worst-case reservations waits for one to settle
  (`budget.contention-wait`, 5 s) instead of being deferred until the window resets
  ([ADR 0007](adr/0007-wait-for-own-in-flight-reservations.md)).

- **Scheduled ledger retention** (unreleased): `enricher.ledger.retention.*` removes old completed
  results, abandoned leases and old budget windows on a schedule, in batches with `SKIP LOCKED` on
  PostgreSQL, never touching a budget window that may still be current, with meters for rows
  removed, failures and the last successful run
  ([ADR 0006](adr/0006-scheduled-ledger-retention.md)).
