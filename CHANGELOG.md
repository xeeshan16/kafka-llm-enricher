# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added
- Eval gate: with `EVAL_BASELINE` set, the eval harness compares this run's answers with a stored
  baseline run case by case (one-sided exact McNemar test per field, Holm-corrected over category,
  urgency, refund flag, all three correct and injection resistance) and fails when they got worse.
  The report lists the regressed cases with both answers. `EVAL_GATE=report`, `EVAL_GATE_ALPHA`,
  and `EVAL_GATE_MAX_NEW_INJECTIONS`, an optional hard cap for deterministic providers. See
  ADR 0011.
- Every eval run writes its answers to `enricher-app/target/eval/baseline.json`; CI also prints
  them as an `EVAL_BASELINE_JSON` log line. Stored baselines for the fake (240 cases),
  `qwen2.5:0.5b` and `qwen2.5:1.5b` (80 cases each) under `enricher-app/src/test/resources/eval/baselines/`.
- `EVAL_PROMPT=deployed` runs the eval with the prompt of `application.yml`, without the labelling
  guideline (prompt version `eval-v1-deployed`).
- CI: the build job gates the fake against its baseline; the informational Ollama job gates
  against a stored baseline too. `workflow_dispatch` inputs `eval-model`, `eval-prompt` and
  `eval-baseline` run the Ollama eval for another model, prompt or baseline.
- Scheduled ledger retention, `enricher.ledger.retention.*` (off by default): removes completed
  results older than `completed-results` (30d), leases that lapsed more than `expired-leases` ago
  without being completed or released (1d), and budget windows older than `budget-windows` (400d),
  every `interval` (1h) in a daemon thread of its own. The budget cut-off never reaches a window
  that may still be current. Each kind is purged on its own; a failure is logged and reported
  without stopping the others. See ADR 0006.
- `ResultLedger.purgeExpiredLeasesBefore` and `BudgetStore.purgeWindowsBefore`, as default methods
  returning `0` so custom implementations keep compiling; implemented by the in-memory and
  PostgreSQL stores.
- PostgreSQL migration V3: a partial index on `lease_expires_at` for `IN_FLIGHT` rows.
- Meters `enricher.ledger.purged`, `enricher.ledger.purge.failures`, the `enricher.ledger.purge`
  timer and the `enricher.ledger.purge.last.success` gauge when Micrometer is present.
- `enricher.pipelines.<name>.budget.contention-wait` (default `5s`) and a `TenantBudgets`
  constructor taking it: a record that does not fit only because this instance's own in-flight
  calls still hold their worst-case reservations waits for one of them to settle or be refunded,
  instead of being deferred, skipped or downgraded at once. The store still decides every grant.
  See ADR 0007.
- `TenantBudgets.inFlight()`: calls reserved by this instance and not yet settled or refunded.
- Budget reservations shared between replicas: `BudgetStore.tryReserve`, `settleReservation` and
  `inFlight`, as default methods that track nothing, so custom stores keep compiling and keep the
  previous behaviour. Implemented by the in-memory store and by PostgreSQL, where migration V4
  adds `enricher_budget_reservations` (one row per call in flight, written with its charge and
  deleted with its settle in the same statements, removed with its window by retention). A record
  now also waits for the in-flight calls of other replicas, polling the store from 20 ms to 250 ms
  while it does. Reservations expire after `enricher.ledger.lease-ttl`; a dead worker's charge then
  counts as spend. See ADR 0008.
- `TenantBudgets` constructor taking a `reservationTtl` (default 4 min) and
  `TenantBudgets.reservationTtl()`; `InMemoryBudgetStore(Clock)`.
- `BudgetDecision.Granted.reservation()`: the reservation id of a grant; the four-argument
  constructor still exists and creates a grant without one.
- `enricher.budget.wait` timer (`enricher_budget_wait_seconds`) by pipeline, tenant and outcome
  (granted, denied): how long a reservation waited for in-flight calls. `BudgetDecision.waited()`
  on both decisions (the existing constructors create decisions that did not wait) and
  `UsageMeter.budgetWait`, a default method.
- Release notices on PostgreSQL: the statements that settle or end a reservation also send
  `NOTIFY enricher_budget_released` with a hash of the budget key, and `PostgresReleaseFeed`
  listens on one connection per store, started by the first record that waits, reconnecting with a
  backoff. A record waiting on another replica's calls is woken when they settle and asks the store
  once a second as a safety net, instead of polling from 20 ms to 250 ms. `BudgetStore.releaseFeed()`
  (default: none), `BudgetReleaseFeed` and `ReleaseListeners` for custom stores; the in-memory store
  has an in-process feed (`InMemoryBudgetStore(Clock, boolean)` turns it off). See ADR 0009.
- `enricher.budgets.release-notifications` (default `true`) and
  `PostgresBudgetStore(DataSource, boolean)`: turn the notices off behind PgBouncer in transaction
  or statement pooling mode, where `LISTEN` receives nothing.
- `enricher.ledger.failed-answer-ttl` (default `0s`, off): an answer still unusable after every
  repair is kept in the ledger for that long (reason, detail, model and tokens, never the text), so
  a redriven dead letter is dead-lettered again with the same reason and no provider call. Not
  stored: provider errors, and failures where a repair could not be made. A usable answer completed
  later replaces a stored failure. See ADR 0010. Measured in `StoredFailureReplayIT`: redriving 12
  dead letters (6 prose, 6 schema violations after a repair) made 0 provider calls, against 24 for
  the first pass of the same records.
- `ResultLedger.fail(key, token, failure, ttl)`, a default method that releases the lease, so
  custom ledgers keep compiling and keep the old behaviour; `StoredFailure`; `Claim.Failure`.
  Implemented by the in-memory and PostgreSQL ledgers. PostgreSQL migration V5 adds the `FAILED`
  status, the failure columns and a partial index on `retry_after`.
- `LedgeredEnricher.Settings.failedAnswerTtl()` and `withFailedAnswerTtl(Duration)`; the
  three-argument constructor still exists and stores no failures.
- `UsageMeter.storedFailureHit` (default method), `UsageAccounting.storedFailureHits(pipeline)` and
  the `enricher.ledger.failure.hits` counter by reason; the savings of a stored failure are added
  to `enricher.tokens.saved` and `enricher.cost.saved`.
- Dead letters of unusable answers carry `enricher-result-source` (`provider` or `ledger`).

### Changed
- `Claim` has a fourth variant, `Claim.Failure`, returned only by ledgers that store failures. Code
  that switches exhaustively over `Claim` needs a case for it.
- Retry, deferred and dead-letter records no longer copy an `enricher-result-source` header from
  the record they were made from, so a redriven dead letter carries only the current one.
- `ResultLedger.purgeExpiredLeasesBefore` also removes stored failures that expired before the
  cut-off.
- Pipelines with a budget now wait up to 5 s for their own in-flight calls before applying the
  over-budget action. In a 16-worker simulation with a 20,000-token cap where 122 calls fit, 79
  were granted before the rest of the backlog was deferred (117 on PostgreSQL); now all 122 are.
  Set `budget.contention-wait=0` for the old behaviour.
  Startup counts the wait in the worst-case ledger lease.
- With several replicas on PostgreSQL, a replica with nothing of its own in flight no longer
  defers a record that fits while other replicas' calls hold the budget. In a two-replica
  simulation (15 and 1 workers, 122 calls fit), 98 to 122 calls were granted before (median 117.5
  over 10 local runs); now all 122 are. Each paid call writes and deletes one reservation row, and a
  refused charge costs one more indexed query.
- `enricher-ledger-postgres` depends on the PostgreSQL JDBC driver at compile scope (it was a test
  dependency), for `LISTEN`. `PostgresBudgetStore` is `AutoCloseable`; the Spring context closes it
  on shutdown, which stops the listener.
- `PostgresResultLedger.purgeCompletedBefore` deletes in batches (`batch-size`, default 1,000) with
  `FOR UPDATE SKIP LOCKED` instead of one statement, so a large backlog never holds locks for long
  and does not wait on rows that workers are using.

## [0.1.0] - 2026-10-27

First release. Tag `v0.1.0`; usable from JitPack as
`com.github.xeeshan16.kafka-llm-enricher:enricher-spring-boot-starter:v0.1.0`.

### Added
- Eval harness `DisputeEvalIT`: a seeded generator (`scripts/generate-eval-dataset.py`) and 240
  labelled synthetic disputes (`eval/disputes-v1.jsonl`); the dataset goes through the real
  pipeline on Kafka and PostgreSQL, then is replayed with reordered fields. It reports category,
  urgency and refund-flag accuracy (with explicit/implicit and declined-refund slices), injection
  outcomes, personal data in prompts and summaries, paid and duplicate calls, ledger hits and cost
  saved on replay, throughput and end-to-end latency, to `target/eval/report.{md,json}`, and
  asserts the pipeline guarantees for any provider. `scripts/eval.sh` runs it; the provider is
  chosen with the service's `ENRICHER_*` variables. See docs/EVALUATION.md.
- CI: the eval report in the build job summary, an informational eval job against a small local
  model (Ollama, `qwen2.5:0.5b`), and a job that runs the README quick start from a fresh clone.
- docs/ROADMAP.md and docs/EVALUATION.md; JitPack coordinates in the README.
- Observability. `ObservedLlmProvider` records each provider exchange as a
  `gen_ai.client.operation` observation (OpenTelemetry GenAI names and tags, `CLIENT` span, custom
  `LlmObservationConvention` supported); `ObservedRecordProcessor` records each input record as
  `enricher.record.process` (continuing the producer's trace from the record headers) and each
  output as `enricher.record.publish` (writing the trace context into its headers). The retry
  layer carries the record's observation onto its attempt threads.
- Micrometer metrics in the starter when a `MeterRegistry` is present: `MicrometerUsageMeter`
  (token histogram, calls, tokens, cost and ledger savings per tenant with bounded tenant tags,
  skips, deferrals, downgrades, repairs, masked values) and `EnricherMeterBinder` (engine and
  rate-limiter counters and gauges). `enricher.metrics.tenant-tag` and `max-tenants`.
- `enricher` health component (`PipelinesHealthIndicator`), `DOWN` when a consumer loop has died.
- Standalone app: Actuator, Prometheus endpoint, OpenTelemetry tracing over OTLP, structured
  logging, graceful shutdown, and the `demo` profile with `DisputeGenerator`, a reproducible
  synthetic dispute stream.
- `enricher.providers.fake.latency` / `latency-jitter`: deterministic simulated latency.
- Multi-stage `Dockerfile` (layered jar, non-root), `docker-compose.yml` demo with Prometheus,
  Grafana (provisioned dashboard) and Jaeger, a Helm chart, `jitpack.yml`, and CI jobs that build
  the image, smoke-test the compose stack and lint the chart.
- [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md) and threat T10 (telemetry exposure).

- Every `UsageMeter` bean now receives spend events (`UsageMeter.composite`); previously only a
  single meter was used.
- PII masking before the prompt (`mask-pii`, `mask-fields`): `PiiMasker` with checked detectors for
  card numbers (issuer range and Luhn), IBANs (mod 97), emails and phone numbers, whole-field
  redaction by path, stable per-record placeholders (`[PAN_1]`), and `PiiDetector` as the extension
  point for custom identifiers. The record key is masked too.
- Injection guard (`prompt-guard`, on by default) prepended to the system prompt, and `output-pii`
  (`mask`, `reject`, `allow`) for personal data found in answers. New failure reason
  `PII_IN_OUTPUT`.
- Schema repair prompts (`repair-attempts`, 0 to 2, default 1 in the starter) for `INVALID_JSON`
  and `SCHEMA_VIOLATION`, budgeted and metered like any call; envelope and ledger usage include
  every call. `UsageMeter.repairAttempt` / `piiMasked` and `UsageAccounting.quality`.
- Real providers in `enricher-core` on the JDK HTTP client: `OpenAiCompatibleProvider` (OpenAI,
  Ollama, vLLM, gateways; `json_schema`, JSON mode or prompt-only schema), `AnthropicProvider`
  (Messages API, 529 treated as throttling) and `AzureOpenAiProvider` (deployment URL,
  `api-version`, `api-key`), all mapping 429 to `LlmThrottledException` with `Retry-After`.
  Configured with `enricher.provider` and `enricher.providers.*`.
- [Threat model](docs/THREAT-MODEL.md) and ADR 0005.
- Provider rate limiting (`enricher.rate-limit.*`): requests-per-minute and tokens-per-minute token
  buckets plus an AIMD concurrency limit that halves on 429s and honours `Retry-After`.
  `ProviderRateLimiter`, `RateLimitedLlmProvider` and `LlmThrottledException` for provider adapters.
- Per-tenant budgets (`enricher.pipelines.<name>.budget.*`): daily or monthly token and USD caps,
  per-tenant overrides, and `on-exceeded` = `defer` (to `<input>.enricher-deferred` until the
  window resets), `skip` or `downgrade` (to `fallback-model`, then `after-downgrade`). Worst-case
  reservations settled to real usage; ledger hits are never charged. See ADR 0004.
- `PostgresBudgetStore` and migration `V2__tenant_budget_usage.sql`: one cap across instances via a
  conditional upsert. `enricher.budgets.store` selects PostgreSQL or memory.
- Skip rules (`skip.<rule>`) and a `tenant` expression per pipeline, in SpEL with a restricted
  `SimpleEvaluationContext`; skipped records produce a skipped envelope unless `emit-skipped` is
  off.
- Cost accounting: `enricher.pricing.<model>.*`, `PriceTable` (micro-USD), and `UsageAccounting`
  with calls, tokens, cost, ledger hits and cost saved per pipeline, tenant and model.
- Headers `enricher-tenant` and `enricher-skip-reason`; failure reason `BUDGET_EXCEEDED`;
  `ResultSource.NONE`.
- `CostControlIT` and `PostgresBudgetStoreIT`; their measured lines appear in the CI summary.
- `enricher-kafka` module: `ConsumerLoop`, a poll loop that never blocks on model calls. Records run
  in parallel by lane (per key within a partition by default, `partition` or `unordered`), finished
  prefixes commit together in one Kafka transaction per `commit-interval`, and full partitions are
  paused and resumed. See ADR 0003.
- Retry topics `<input>.enricher-retry-N` with per-stage delays (`retry-delays`) and an
  `enricher-retry-not-before` header; dead-lettered records carry `enricher-attempts` and the
  original topic, partition and offset. New reason `RETRIES_EXHAUSTED`.
- `ResilientLlmProvider`: per-call timeout and full-jitter retries honouring `Retry-After`,
  configured under `enricher.resilience.*`.
- `ConcurrencyAndRetryIT`: per-key order under a slow call, retry topic delays, dead-letter reasons
  and poison records against real Kafka and PostgreSQL.
- Exactly-once delivery: with `spring.kafka.producer.transaction-id-prefix` set, each record is
  processed read-process-write in one Kafka transaction, and dead-lettering commits its offset in a
  transaction too. `enricher.delivery` (`auto`, `exactly-once`, `at-least-once`) fails startup when
  the Kafka setup contradicts it.
- Result ledger: `ResultLedger` contract with leases, `LedgeredEnricher`, in-memory and no-op
  ledgers in the core, and the new `enricher-ledger-postgres` module (`PostgresResultLedger`, own
  Flyway history table). Configured under `enricher.ledger.*`. Keys leased by another worker are
  retried on a back-off spanning one lease and dead-lettered as `LEDGER_BUSY` only after that.
- `enricher-result-source` header (`provider` or `ledger`) on enriched records.
- `ExactlyOnceChaosIT`: two instances, aborted transactions and a zombie worker expelled from the
  group; asserts one committed envelope and one paid call per input.
- ADR 0002 on the ledger versus Kafka-only idempotency.
- `enricher-core`: `LlmProvider` / `EmbeddingProvider` interfaces, deterministic fakes
  (`FakeLlmProvider` with a schema-aware responder, `FakeEmbeddingProvider`), `PromptTemplate` with
  untrusted-event framing, JSON Schema output validation, canonical JSON hashing, and `Enricher`,
  which builds a deterministic output envelope.
- `enricher-spring-boot-starter`: `enricher.*` configuration, one listener container per pipeline,
  dead-letter routing with `enricher-failure-reason` headers, optional topic creation.
- `enricher-app`: standalone service with a `dispute-triage` example pipeline.
- Build and CI: Maven wrapper, Error Prone, Spotless (google-java-format 1.35.0), JaCoCo,
  Testcontainers Kafka integration test.

### Changed during development (before the first release)
- The default `enricher.ledger.lease-ttl` is 4 minutes (was 2), and the lease warning covers the
  first call plus every repair call.
- The demo `dispute-triage` pipeline uses prompt version `v2`: its prompt is now masked and guarded.
- `enricher.provider` accepts `openai`, `anthropic` and `azure-openai`; hosted providers fail
  startup without credentials.
- `EnrichmentOutcome` gains `Skipped` and `Deferred`; `LedgeredEnricher.Result` carries the tenant.
- The enricher calls the provider through `ResilientLlmProvider(RateLimitedLlmProvider(provider))`.
- The ledger lease warning includes rate-limiter waits.
- The starter runs pipelines on `ConsumerLoop` instead of Spring Kafka listener containers.
  `EnrichedRecordSink`, `EnrichingListener` and the after-rollback wiring are removed; Kafka client
  settings still come from `spring.kafka.*`.
- `EnrichedRecordSink.publish` takes the `ResultSource`; `PipelineRunner` takes a
  `LedgeredEnricher`, a busy back-off and an optional transaction manager.
- The enrichment in the envelope is written in canonical (sorted) key order.
- The standalone app now needs PostgreSQL (`ENRICHER_DB_URL`, `ENRICHER_DB_USER`,
  `ENRICHER_DB_PASSWORD`) and reads only committed records.

[Unreleased]: https://github.com/xeeshan16/kafka-llm-enricher/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/xeeshan16/kafka-llm-enricher/tree/v0.1.0
