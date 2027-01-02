# Progress

## Day 1 (2026-10-21): foundations and first slice

**Built**

- Maven multi-module build with the wrapper (Maven 3.9.11): `enricher-core`, `enricher-spring-boot-starter`, `enricher-app`. Spring Boot 3.5.8 parent, Java 21.
- Static analysis and style: Error Prone 2.36.0 on every compile, Spotless with google-java-format 1.35.0, JaCoCo 0.8.13.
- `enricher-core`
  - `LlmProvider` / `EmbeddingProvider` with request, response and usage types; `LlmProviderException` carries `retryable`.
  - Deterministic fakes: `FakeLlmProvider` (schema-aware keyword responder, call counter) and `FakeEmbeddingProvider` (hashed bag of words, L2-normalised).
  - `PromptTemplate`: `{{event}}`, `{{event.path}}`, `{{key}}`, `{{topic}}`; event data is JSON-encoded and `<` escaped so it cannot close the `<event>` block; unknown placeholders fail at compile time.
  - `OutputSchema` (JSON Schema 2020-12 via networknt), `CanonicalJson` (sorted keys, SHA-256), `Enricher` (render, call, extract JSON from fences or chatter, validate, build a deterministic envelope).
- `enricher-spring-boot-starter`
  - `enricher.*` properties as records, validated at startup with the pipeline name in errors.
  - One `ConcurrentMessageListenerContainer` per pipeline, record ack mode; `DefaultErrorHandler` with a dead-letter recoverer. Unusable answers are dead-lettered at once with `enricher-failure-reason` / `enricher-failure-detail` headers; other errors are retried first.
  - Optional topic creation; every bean is replaceable.
- `enricher-app`: standalone service with the `dispute-triage` example pipeline and schema.
- CI (`.github/workflows/ci.yml`): a format job and a build job (Error Prone compile, unit tests, Testcontainers Kafka integration test, JaCoCo, report artifacts).
- Repo hygiene: LICENSE, CONTRIBUTING, CHANGELOG, issue and PR templates, PLAN, ADR 0001.

**Verified**

- In CI (run [39605714943](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/39605714943)): 26 core unit tests, 10 starter tests, and the end-to-end integration test (3 disputes in, 2 enriched envelopes out, 1 dead-lettered with `INVALID_JSON`) all pass; formatting check passes.
- Locally only the core module could be compiled and run, against older distro jars and a stub validator (Maven Central is not reachable from the build workspace). Everything else was verified in CI only.

**Notes and plan adjustments**

- The Testcontainers `KafkaContainer` bootstrap advertises `0.0.0.0`, which Kafka 3.9 brokers reject, so the integration test runs on `apache/kafka:3.8.0`. Clients are Spring Boot's managed `kafka-clients` 3.9.1.
- Delivery is at-least-once today. The listener publishes synchronously and commits per record; day 2 replaces this with transactions plus the PostgreSQL result ledger.
- The second commit of the day also added the docs and repository templates, although its message only describes the code fixes.

**Next (day 2):** Kafka read-process-write transactions, PostgreSQL result ledger with Flyway and in-flight leases, chaos test for duplicate paid calls, ADR on ledger vs Kafka-only idempotency.

## Day 2 (2026-10-22): exactly-once delivery and the result ledger

**Built**

- `enricher-core`
  - `Enricher` split into `prepare` (parse, canonical hash, render), the provider call, and `interpret`; `fromStored` rebuilds a byte-identical envelope from a stored answer. Enrichments are written in canonical key order.
  - `ResultLedger` contract (`claim` returning hit / lease / busy, idempotent first-wins `complete`, token-checked `release`, `purgeCompletedBefore`), `InMemoryResultLedger`, `NoopResultLedger`.
  - `LedgeredEnricher`: ledger hit without a call; lease, call, store; short in-place wait on a busy key, then `LedgerBusyException`; a late completion publishes the winning answer.
- `enricher-ledger-postgres` (new module): `PostgresResultLedger` with one auto-committed statement per operation (`INSERT .. ON CONFLICT .. WHERE` for claims and completions), lease expiry on the database clock, and `LedgerSchema` running the module's own Flyway migrations with a separate history table baselined at 0.
- `enricher-spring-boot-starter`
  - Kafka transactions whenever Boot has a Kafka transaction manager; `DefaultAfterRollbackProcessor` with transactional dead-lettering. `enricher.delivery` = `auto` / `exactly-once` / `at-least-once`, each failing fast on a contradicting setup.
  - `enricher.ledger.*` (store, lease TTL, busy wait, poll and retry intervals, schema init, owner). Busy keys retry on a back-off sized to one lease; exhausted ones are dead-lettered as `LEDGER_BUSY`.
  - `enricher-result-source` header.
- `enricher-app`: PostgreSQL datasource, transactions on by default with a random per-process `transaction-id-prefix`, `read_committed` consumers.
- Tests: in-memory ledger and `LedgeredEnricher` unit tests (including concurrent claims), `PostgresResultLedgerIT` (24 concurrent workers on separate connections, lapsed-lease takeover, first-wins completion, purge, migration next to an existing application table), new starter tests for delivery and ledger selection, `DisputeTriagePipelineIT` on Kafka + PostgreSQL with a replayed event answered from the ledger, and `ExactlyOnceChaosIT`.
- ADR 0002: ledger versus Kafka-only idempotency.

**Verified**

- In CI on `dev`: runs [39785366118](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/39785366118) and [39785919072](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/39785919072) green (Error Prone, formatting, unit, Testcontainers integration and chaos tests).
- Chaos test (run 39785919072): 40 inputs, 8 aborted-after-store transactions, one worker hung 14 s past a 6 s `max.poll.interval.ms`. Result: 40 envelopes for a `read_committed` reader (49 in the log including aborted attempts), 40 provider calls (one per input), ledger 40 completed rows and 9 hits.
- Locally: the core module compiled and its 43 unit tests ran against distro jars with a stub JSON Schema validator; the ledger SQL and `PostgresResultLedger` were exercised against a local PostgreSQL 16 (24 concurrent claims: 1 lease, 23 busy). The starter, Flyway migration and Kafka tests ran in CI only.

**Notes and plan adjustments**

- The first chaos run failed because `SpringApplicationBuilder.properties()` sets default properties, which lose to `application.yml` placeholders; the test now passes its settings as command-line arguments.
- CI artifacts cannot be downloaded from the build workspace, so the offline Maven cache idea is dropped. The chaos counters and sample envelopes are printed to the job log instead.
- Each record is its own Kafka transaction for now. Day 3's per-key parallelism will revisit transaction batching.

**Next (day 3):** per-key ordered parallelism within a partition, pause/resume so the poll loop never blocks on slow calls, timeouts and full-jitter retries, retry topics and poison-message tests.

## Day 3 (2026-10-23): concurrency, backpressure and retry topics

**Built**

- `enricher-core`
  - `ResilientLlmProvider`: each attempt runs on a virtual thread with a timeout; retryable failures are retried with full-jitter back-off (`FullJitterBackoff`), never sooner than a provider's `Retry-After`.
  - `LlmProviderException` carries an optional retry-after; timeouts surface as a retryable `LlmTimeoutException`. New `FailureReason.RETRIES_EXHAUSTED`.
- `enricher-kafka` (new module, no Spring dependency), see [ADR 0003](adr/0003-own-consumer-loop-with-key-lanes.md)
  - `ConsumerLoop`: one poll thread per consumer that never blocks on a model call. Records are buffered per partition and run on virtual threads by lane (per key within a partition by default, or per partition, or unordered), up to `max-in-flight`.
  - Finished prefixes are written and committed together, one Kafka transaction per `commit-interval`. Partitions with too many uncommitted records are paused and resumed at half. Failed commits abort and rewind; revoked partitions drop their in-flight output.
  - `EnrichmentProcessor` routes every outcome: output topic, `<input>.enricher-retry-N` with a due-time header, or the dead-letter topic with reason, attempt count and original coordinates. `LaneScheduler`, `PartitionState`, `RetryTopics`, `FailureRecords`, `EngineStats`.
- `enricher-spring-boot-starter`: one `ConsumerLoop` per pipeline consumer, transactional ids derived from `spring.kafka.producer.transaction-id-prefix`; per-pipeline `ordering`, `max-in-flight`, `max-pending-per-partition`, `commit-interval`, `retry-delays`, and `enricher.resilience.*`. The Spring Kafka listener, sink and after-rollback wiring are gone.
- Tests: `ConsumerLoopTest` (MockConsumer/MockProducer), `EnrichmentProcessorTest`, `LaneSchedulerTest`, `PartitionStateTest`, `ResilientLlmProviderTest`, `FullJitterBackoffTest`; `ConcurrencyAndRetryIT` on Kafka + PostgreSQL; the chaos test now aborts batched transactions and moves partitions while a call hangs past `max.poll.interval.ms`.

**Verified**

- In CI on `dev`: run [39960069430](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/39960069430) green for `dacf435` (Error Prone, formatting, unit and Testcontainers tests). `main` was fast-forwarded to `dacf435` at the start of day 4.
- `ConcurrencyAndRetryIT` (same run): 8 keys x 5 records on one partition, one call of 5 s with `max.poll.interval.ms` = 3 s: all 40 records in 7.9 s, up to 8 concurrent calls, 35 records of other keys finished while the slow call ran, 0 partitions revoked or lost, 5 commits. Every key's output in input order.
- Routing in the same run: `transient-1` recovered on the output topic after 5 calls through both retry topics; `always-1` dead-lettered as `RETRIES_EXHAUSTED` after 3 stages (6 calls); `fatal-1` as `PROVIDER_ERROR` and `poison-1` as `PROCESSING_ERROR` after 1 call each, without blocking the record behind it on the same key.
- Chaos test (same run): 40 committed envelopes, 1 provider call per input, 4 aborted transactions, a hung worker, 12 partitions revoked, 0 lost; ledger 40 completed rows, 54 hits.
- Locally: nothing beyond the core unit tests (against distro jars with a stub schema validator).

**Notes and plan adjustments**

- Day 3 replaced Spring Kafka's listener containers with an own loop on `kafka-clients` (ADR 0003): container-managed transactions cannot be combined with asynchronous listeners, and a blocking listener cannot stop slow calls from triggering rebalances.
- At the start of day 4 there was no day-3 progress entry, `main` had not been fast-forwarded and no day-3 Slack post had gone out, although the day-3 code was green on `dev`. Day 4 picked those up first.

## Day 4 (2026-10-24): cost and rate control

**Built**

- `enricher-core`
  - `llm.ratelimit`: `TokenBucket` (reservations with debt, Retry-After blocking), `AimdLimiter` (additive increase, multiplicative decrease with a cooldown), `ProviderRateLimiter` (RPM and TPM buckets plus AIMD; estimates settled against reported usage; refuses waits longer than `max-wait` as retryable), `RateLimitedLlmProvider`, `LlmThrottledException`.
  - `cost`: `PriceTable` (USD per million tokens, cost in micro-USD), `BudgetPeriod`, `BudgetLimit`, `BudgetStore` with `InMemoryBudgetStore`, `TenantBudgets` (worst-case reservations, settle, refund), `TenantResolver`, `SkipRule`, `OverBudgetAction`, `CostPolicy`, `UsageMeter` and `UsageAccounting`.
  - `LedgeredEnricher` applies a `CostPolicy`: skip rules, then the ledger (hits are free), then a budget reservation only for paid calls, then downgrade / skip / defer. `EnrichmentOutcome.Skipped` and `Deferred`, skipped envelopes.
- `enricher-kafka`: skipped envelopes on the output topic (or nothing), deferred records on `<input>.enricher-deferred` with a not-before at the window reset, `enricher-tenant` and `enricher-skip-reason` headers.
- `enricher-ledger-postgres`: `PostgresBudgetStore` (one conditional upsert per charge) and migration V2.
- `enricher-spring-boot-starter`: `enricher.rate-limit.*`, `enricher.pricing.*`, `enricher.budgets.store`, per-pipeline `tenant`, `skip.*`, `emit-skipped`, `budget.*`. SpEL in a `SimpleEvaluationContext` with a null-safe, read-only map accessor; expressions and budget settings are validated at startup. Deferred topics are subscribed to and created when a pipeline can defer.
- `enricher-app`: rate-limit and pricing settings with environment variables, merchant as tenant.
- Tests: `TokenBucketTest`, `AimdLimiterTest`, `ProviderRateLimiterTest` (including convergence against a provider with a hidden capacity), `PriceTableTest`, `BudgetPeriodTest`, `TenantBudgetsTest` (500 concurrent reservations), `UsageAccountingTest`, `LedgeredEnricherCostTest`, `CostRoutingTest`, `SpelRecordExpressionsTest`, new auto-configuration tests, `PostgresBudgetStoreIT`, `CostControlIT`.
- ADR 0004: cost and rate controls before the call, in a fixed order.

**Verified**

- In CI on `dev`: run [40097250912](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40097250912) for `6bf16b6`: the build job (Error Prone, unit and all Testcontainers tests) passed on the first push; the formatting job failed on line wrapping only, fixed in the next commit.
- `CostControlIT` (same run): acme 5 x `fake-1`, 1 x `fake-mini`, 6 deferred, spend 10,735 of 12,000 micro-USD; 3 replays answered from the ledger while acme was out of budget; globex 6 enriched; initech 6 skipped with no calls; 12 paid calls, 0 duplicates. Throttling provider (capacity 3): 40 of 40 enriched, 0 dead-lettered, 27 429s, 7 decreases, limit 16 -> 4, at most 3 calls served at once.
- `PostgresBudgetStoreIT` (same run): 16 threads, 640 charges, 100 granted, counter exactly at the 10,000-token cap.
- Locally, against distro jars (Maven Central is blocked in the build workspace): the core module's 90 unit tests (with a stub schema validator); the routing classes of `enricher-kafka` with stub Kafka types and `CostRoutingTest` (5 tests); `SpelRecordExpressionsTest` (7 tests) against spring-expression 4.3; `PostgresBudgetStoreIT` (6 tests) against a local PostgreSQL 16. The starter and the Kafka integration tests ran in CI only.

**Notes and plan adjustments**

- `enricher.rate-limit.max-wait` defaults to 5 s so that the default lease (2 min) still covers a worst-case call: 3 attempts x (30 s timeout + 5 s admission) + back-off = 115 s.
- Rate limits are per instance. A limiter shared across replicas (PostgreSQL or Redis) moves to the roadmap; ADR 0004 explains why it is not needed for v0.1.
- Metrics export of the new counters (`UsageAccounting`, `ProviderRateLimiter.stats()`) is day 6, together with the rest of the Micrometer and OpenTelemetry work.

**Next (day 5):** JSON Schema repair prompt, PII masking before the prompt, the written threat model, and real providers (OpenAI-compatible including Ollama and vLLM, Anthropic, Azure OpenAI) behind the interface, with 429s mapped to `LlmThrottledException`.

## Day 5 (2026-10-25): output quality and safety

**Built**

- `enricher-core`
  - `privacy`: `PiiDetector` (extension point), `PiiDetectors` (PAN with issuer range and Luhn, IBAN with mod 97 and trailing-word handling, email, international and North American phone numbers), `PiiMasker` (detectors plus whole-field redaction by path, stable per-record placeholders such as `[PAN_1]`, card numbers sent as JSON numbers too), `PromptSafety` (masker, injection guard, `OutputPiiAction`).
  - `Enricher` renders the prompt from a masked copy of the event and key and prepends the guard; the hash, skip rules and envelope keep the original. Validated answers are scanned: mask and re-validate, reject as `PII_IN_OUTPUT`, or allow. `repairRequest` quotes the rejected answer and errors as escaped JSON strings.
  - `PipelineDefinition` gains `safety` and `repairAttempts` (0 to 2); the old constructor keeps the previous behaviour. `LedgeredEnricher` runs the repair loop inside the ledger lease, budgets and meters each repair, sums usage into the envelope and ledger entry, and keeps the original failure when a repair cannot be made.
  - `llm.http`: `HttpLlmProvider` (status mapping, `Retry-After` / `retry-after-ms` / HTTP dates capped at 10 min, short error messages, key never printed, no redirects), `OpenAiCompatibleProvider` (OpenAI, Ollama, vLLM; `json_schema`, JSON mode or prompt-only schema), `AzureOpenAiProvider`, `AnthropicProvider` (529 as throttling).
  - `UsageMeter.repairAttempt` / `piiMasked`, `UsageAccounting.quality`.
- `enricher-spring-boot-starter`: `enricher.provider` = `openai` / `anthropic` / `azure-openai` with `enricher.providers.*` (`ProviderFactory`; hosted providers fail startup without credentials); per pipeline `mask-pii`, `mask-fields`, `prompt-guard`, `output-pii`, `repair-attempts`. Default lease 4 min; the lease warning covers repair calls.
- `enricher-app`: provider settings from environment variables only; the demo pipeline is masked, guarded and moved to prompt version `v2`.
- Tests: `PiiMaskerTest` (11), `EnricherSafetyAndRepairTest` (9), `LedgeredEnricherRepairTest` (3), `HttpProvidersTest` (12, against a local `com.sun.net.httpserver` stub), new auto-configuration tests for providers and safety settings; `DisputeTriagePipelineIT` extended with masking and repair.
- Docs: [THREAT-MODEL.md](THREAT-MODEL.md), [ADR 0005](adr/0005-mask-before-the-prompt-repair-after-the-answer.md), README sections on connecting real models, masking and repair.

**Verified**

- In CI on `dev`: run [40196149410](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40196149410) green for `b7e36c8` (format, Error Prone, unit and all Testcontainers tests). The first push (`15a605c`, run [40196005593](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40196005593)) failed in the starter tests: a single `@DefaultValue` string is not split into list elements, so the default `mask-pii` bound as one unknown name. Fixed in `b7e36c8`.
- `DisputeTriagePipelineIT` (same run): no prompt contained the test card number or email, the placeholders were sent; D-1004 was fixed by one repair (2 calls, usage of both in the envelope); D-1003 was dead-lettered as `INVALID_JSON` after its repair; 6 calls for 4 disputes, 0 for the replay.
- The chaos, concurrency and cost tests still pass with masking, guard and repair on (the cost test turns the guard off, see below): chaos 40 committed envelopes and 1 call per input; cost outcomes identical to day 4 (acme spend 10,735 of 12,000 micro-USD).
- Locally (Maven Central is blocked in the build workspace): the core module's 127 unit tests, including all new ones, against distro jars with a stub schema validator; formatting with google-java-format 1.35.0 (`--skip-reflowing-long-strings`, matching Spotless). The starter and integration tests ran in CI only. No hosted model was called anywhere.

**Notes and plan adjustments**

- `CostControlIT` sets `prompt-guard=false` for its `costed` pipeline: its caps are sized for a short prompt, and the guard's ~160 extra input tokens per call (four-characters-per-token estimate) could change which calls fit under the cap. The guard is covered by the other tests.
- The default ledger lease went from 2 to 4 minutes so that a call plus one repair (2 x 115 s worst case with default settings) fits in one lease.
- Prompt injection is mitigated (escaping, guard, schema, no tools), not solved; the threat model says so and lists what operators must do.

**Next (day 6):** Micrometer metrics and OpenTelemetry traces (Kafka record to LLM span, GenAI semantic conventions) including the new repair and masking counters, a Grafana dashboard, the Docker image built and smoke-tested in CI, a `docker compose up` demo, a Helm chart and `jitpack.yml`.

## Day 6 (2026-10-26): observability and packaging

**Built**

- `enricher-core`: `llm.observation` with `ObservedLlmProvider`, `LlmCallContext` (a request-reply `CLIENT` context), `LlmObservationConvention` and `DefaultLlmObservationConvention` (OpenTelemetry GenAI names and tags: `gen_ai.client.operation`, span `chat <model>`, token usage as high-cardinality tags, bounded `error.type`). `ResilientLlmProvider` re-opens the caller's observation on its attempt threads. `UsageMeter.composite`. Deterministic simulated latency for `FakeLlmProvider`.
- `enricher-kafka`: `kafka.observation` with `ObservedRecordProcessor`: `enricher.record.process` per input (a `CONSUMER` context that reads `traceparent` from the record headers) and `enricher.record.publish` per output (a `PRODUCER` context that writes the trace context into the output headers, replacing copied ones). Outcome per record (`enriched`, `skipped`, `deferred`, `retry`, `dead_letter`, `dropped`); failures are dead-lettered inside the observation.
- `enricher-spring-boot-starter`: `EnricherMetricsAutoConfiguration` with `MicrometerUsageMeter` (GenAI token histogram, calls, tokens, cost and savings per tenant, skips, deferrals, downgrades, repairs, masked values) and `EnricherMeterBinder` (engine and rate-limiter counters and gauges read at scrape time); bounded tenant tags (`enricher.metrics.max-tenants`, `TenantTags`). `EnricherHealthAutoConfiguration` with `PipelinesHealthIndicator`. Observation wiring in `EnricherAutoConfiguration` and `PipelineRunner` when an `ObservationRegistry` exists. `enricher.providers.fake.latency` / `latency-jitter`.
- `enricher-app`: Actuator, Prometheus registry, Micrometer tracing with the OpenTelemetry bridge and the OTLP exporter, web server with graceful shutdown, liveness group including the `enricher` component. `demo` profile and `DisputeGenerator` / `SyntheticDisputes` (reproducible stream: test card numbers, `example.com` emails, replays, injection attempts), with a skip rule and per-merchant budgets.
- Packaging: multi-stage `Dockerfile` (layered jar, uid 10001), `docker-compose.yml` (Kafka, PostgreSQL, enricher, Prometheus, Grafana, Jaeger), Grafana dashboard generated by `scripts/build-dashboard.py`, `scripts/check-dashboard-metrics.py`, `scripts/smoke-test.sh`, Helm chart `deploy/helm/kafka-llm-enricher`, `jitpack.yml`.
- CI: `docker` job (build the image with the GHA cache, `docker compose up`, smoke test) and `helm` job (`helm lint --strict`, render with defaults and all options, sanity checks).
- Tests: `ObservedLlmProviderTest` (4), `FakeLlmProviderLatencyTest` (3), `CompositeUsageMeterTest` (2), `ObservedRecordProcessorTest` (6), `EnricherObservabilityAutoConfigurationTest` (4), `SyntheticDisputesTest` (3), and `ObservabilityIT` (Kafka + PostgreSQL, tracing and Prometheus on).
- Docs: [OBSERVABILITY.md](OBSERVABILITY.md), README sections (demo, Docker and Helm, observability), threat T10 (telemetry exposure).

**Verified**

- In CI on `dev`, run [40330115135](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40330115135) for `571e918`: format, build (Error Prone, all unit and Testcontainers tests including `ObservabilityIT`) and helm passed on the first push. The docker job built the image, started the stack and got through health, 20 enriched envelopes with `traceparent` headers (ledger replays visible as `enricher-result-source:ledger`) and the scrape, then failed on a `grep | head` SIGPIPE under `pipefail` in the smoke script; fixed in `4757275`.
- Second push (`af71256`, run [40330806643](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40330806643)): the dashboard check reported two label names (`gen_ai_token_type`, `gen_ai_request_model`) as missing metrics; fixed in `2577c48`.
- Run [40331475558](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40331475558) for `2577c48`: all four jobs green. Compose smoke test: enricher healthy, 20 enriched envelopes with `traceparent` headers, all 29 metrics the dashboard queries present except three event-driven ones not yet triggered in the first minute (`deferred`, `downgraded`, `repairs`), Prometheus scraping the target, and a Jaeger trace `process payments.disputes` (364.8 ms) with children `chat fake-1` (360.6 ms, simulated latency) and `send payments.disputes.enriched`. About a minute into the stream the scrape showed 191 paid calls and 34 ledger hits across 8 merchants.
- `ObservabilityIT` (run 40330115135): one dispute published under an upstream `traceparent` produced `process payments.disputes` (CONSUMER, child of the upstream span, 120.6 ms), `chat fake-1` (CLIENT, child of process, 32.7 ms) and `send payments.disputes.enriched` (PRODUCER, child of process, 1.4 ms); the output's `traceparent` carried the send span; no span attribute contained the card number; the scrape held `gen_ai_client_operation_seconds`, `enricher_record_process_seconds`, the token histogram, `enricher_cost_usd_total` (5.8E-5 USD for that record at the test's prices) and the engine and limiter series.
- The chaos, concurrency and cost tests passed unchanged with observation on (chaos: 40 committed, 1 call per input, ledger 40 completed, 55 hits).
- Locally: formatting with google-java-format 1.35.0 only. Nothing was compiled or run locally (Maven Central is blocked in the build workspace), and the Helm chart was not rendered locally.

**Notes and plan adjustments**

- Spans and metrics come from Micrometer observations rather than direct OpenTelemetry API calls, so the framework-free modules carry one small API dependency, and Spring Boot users get whatever tracer and registry they already run.
- The demo moved its settings into a `demo` profile instead of environment variables, so `application.yml` stays a production baseline.
- No image is pushed to a registry; publishing to GHCR on tags is on the roadmap for day 7 or later.

**Next (day 7):** the eval harness on a labelled synthetic dataset (field-level extraction accuracy with the fake provider, duplicate paid calls under chaos, ledger hit rate and cost saved on replay, throughput and p95 latency), measured results in the README, ROADMAP, a clean-clone quick-start job in CI, and the `v0.1.0` tag.

## Day 7 (2026-10-27): evals, polish and v0.1.0

**Built**

- Eval harness in `enricher-app` (`io.github.xeeshan16.enricher.eval`): `DisputeEvalIT` (one enricher instance with the standard auto-configuration on Kafka and PostgreSQL in Testcontainers, every provider call recorded by a `BeanPostProcessor`-installed `RecordingLlmProvider`; pass 1 scored on what a `read_committed` reader receives, then a replay with reordered fields), `EvalCase` (dataset loader), `EvalMetrics` (accuracy, macro-F1, confusion, nearest-rank percentiles) with `EvalMetricsTest`. Report to `target/eval/report.md` / `report.json` and stdout. Guarantees asserted for every provider; quality reported only.
- Dataset: `scripts/generate-eval-dataset.py` (seed 20261027) writes `eval/disputes-v1.jsonl`, 240 labelled synthetic disputes with explicit and implicit wording, declined refunds, test card numbers, emails, phone numbers and 19 injection attempts. Labelling guideline in [EVALUATION.md](EVALUATION.md).
- `scripts/eval.sh`: one command; the provider is chosen with the service's own `ENRICHER_*` variables.
- CI: eval report in the build job summary and as an artifact; `eval-ollama` job (Ollama 0.9.6, `qwen2.5:0.5b` on the runner CPU, 80 cases, informational: `continue-on-error`); `quickstart` job (fresh `git clone`, `./mvnw verify`, `docker compose up -d --build` plus the smoke test, `scripts/eval.sh`, no CI caches).
- Docs: [EVALUATION.md](EVALUATION.md), [ROADMAP.md](ROADMAP.md), README (version line, JitPack coordinates, measured eval tables, design trade-offs, limitations, what I'd do next), CHANGELOG for 0.1.0. Versions set to `0.1.0` for the tag.

**Verified**

- In CI on `dev`, run [40508708933](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40508708933) for `e543ba4`: build (Error Prone, all tests including `DisputeEvalIT`), docker, helm and the Ollama eval passed; format and the quick-start job failed on formatting only (the quick start runs Spotless as part of `./mvnw verify`). Fixed in `d4e0347`.
- Run [40509570222](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40509570222) for `d4e0347`: all six jobs green, including the clean-clone quick start. The README's eval tables come from this run. Fake provider, 240 cases: 240 enriched, 0 of 240 prompts with personal data, 0 duplicate paid calls, replay 0 calls and 240 ledger hits, category accuracy 48.8 % (100 % explicit, 16.3 % implicit wording), pass 1 46.5 records/s with simulated latency, replay 360.3 records/s. `qwen2.5:0.5b`, 80 cases: the same guarantees held (0 of 80 prompts with personal data, 0 replay calls, 80 ledger hits); category accuracy 27.5 % (it answered `fraud` for nearly every case), provider call p50 7.5 s.
- The fake's quality numbers were identical in both runs (deterministic). Nothing was compiled or run locally except the dataset generator and a check, with the core masker classes compiled against local Jackson jars, that masking removes every PII value of the dataset; formatting came from the CI formatter's diff.

**Notes and plan adjustments**

- The eval adds a labelling guideline to the system prompt (prompt version `eval-v1`) because urgency depends on a team policy the deployed prompt does not state.
- The harness lives in `enricher-app`'s tests rather than its own module, so it runs the exact `application.yml` pipeline and the app's provider wiring; it is in every `./mvnw verify`.
- Ollama runs as a plain container started by a step, not a service container, so its logs do not bury the report.
- No image is published to a registry; GHCR publishing is on the roadmap.

## Maintenance (2026-12-08): scheduled ledger retention

**Why:** nothing ever called the ledger's purge methods. A long-running deployment kept one ledger row (with the full enrichment JSON) per distinct input forever, leases left behind by dead workers never went away, and budget counters piled up per tenant and window. The README listed "no scheduled purge yet" as a limitation and the ROADMAP had it as the first ledger item.

**Built**

- `LedgerRetention` in the core: purges completed results, expired leases and budget windows, each after its own age (`0` keeps a kind forever), each on its own so one failure does not stop the others, with a `Report` per run. The budget cut-off is the earlier of the configured age and the first of the current month, so a window that may still be current is never removed.
- `ResultLedger.purgeExpiredLeasesBefore` and `BudgetStore.purgeWindowsBefore` as default methods (custom stores keep compiling), implemented for the in-memory and PostgreSQL stores.
- PostgreSQL: purges delete in batches (`ctid = ANY(ARRAY(SELECT ... LIMIT n FOR UPDATE SKIP LOCKED))`), so a backlog never holds locks for long and rows a worker is using are left for the next run. Migration V3 adds a partial index on `lease_expires_at` for `IN_FLIGHT` rows.
- Starter: `enricher.ledger.retention.*` (off by default), `LedgerRetentionScheduler` (a `SmartLifecycle` daemon thread, no `@EnableScheduling` needed), startup validation, and `LedgerRetentionMetrics` (`enricher.ledger.purged`, `.purge.failures`, the `enricher.ledger.purge` timer, a last-success gauge) when a `MeterRegistry` exists.
- Docs: [ADR 0006](adr/0006-scheduled-ledger-retention.md), a README section and configuration rows, the metric catalogue in OBSERVABILITY.md, CHANGELOG (Unreleased), ROADMAP (item moved to "Done since v0.1.0", follow-up "retention by last use" added).

**Verified**

- Nothing was compiled locally (Maven Central is not reachable from the build sandbox); a `javac` pass without dependencies showed only missing-dependency errors, no syntax errors. Everything else was verified in CI on `dev`.
- Run [48064795545](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/48064795545) for `89a05b9`: build with Error Prone and every test passed, including 22 new ones (11 in `LedgerRetentionTest`, 5 Testcontainers tests in `PostgresResultLedgerIT`: the V3 index, a 10-row backlog purged in batches of 3, a row held by another transaction skipped and then removed, expired leases removed while live leases and results stay, batch size validation; 6 starter tests for binding, defaults, lifecycle, bad settings and meters). Format and the clean-clone quick start failed on formatting only.
- Run [48065549033](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/48065549033) for `c8ef87b` (formatter's diff applied): all six jobs green.

**Notes**

- Off by default: it deletes data, and the right age for results depends on how long inputs can be replayed. The documented rule is the input topic's retention plus the longest deferral.
- Every instance runs the purge; no leader election. With `SKIP LOCKED` they split the work instead of blocking.
- Retention counts from when a result was stored, not from its last hit; keeping hot results longer is on the roadmap.

## Maintenance (2026-12-15): contention is not exhaustion

**Why:** every paid call reserves its worst case (prompt estimate plus `max-output-tokens`) and settles to the real usage afterwards (ADR 0004). With 16 records in flight, those reservations can fill a tenant's remaining budget although the calls give most of it back, and every record that asked for budget meanwhile was denied at once and deferred until the window reset (a day or a month). A denial takes microseconds and a call takes seconds, so a tenant's backlog drained into the deferred topic. The ROADMAP's "budget reservations closer to reality" item pointed at the cost; shrinking the reservation would have given up the hard cap, so this fixes the denial instead.

**Built**

- `TenantBudgets` tracks the reservations it granted and has not settled or refunded, per pipeline, tenant and window. When the store refuses a charge that would fit without them, `reserve` waits on a condition for one to be released and asks the store again, for at most `contentionWait`; a charge that does not fit even without them is denied at once. A release counter read before the refused charge means a release between the refusal and the wait is not missed. The store still decides every grant. `inFlight()` reports the outstanding calls.
- Starter: `enricher.pipelines.<name>.budget.contention-wait` (default `5s`, negative values fail startup), passed to `TenantBudgets`; `worstLease` now adds the wait to every call of a pipeline with a budget, since a worker waits while holding the ledger key. With the defaults and one repair, (115 s + 5 s) x 2 = 240 s, equal to the default lease, so startup does not warn.
- The six-argument `TenantBudgets` constructor keeps the old behaviour (no wait) for code that builds budgets by hand.
- Tests: 6 in `TenantBudgetsTest` (waits through two settles until the call fits, a refund wakes a waiter, immediate denial when the tenant is really out, gives up after the wait, other tenants and windows are not waited for, negative wait rejected) plus the backlog simulation; 2 in `EnricherAutoConfigurationTest` (binding and lease, negative wait fails startup); the same simulation on PostgreSQL in `PostgresBudgetStoreIT`.
- Docs: [ADR 0007](adr/0007-wait-for-own-in-flight-reservations.md), README (how it works, design trade-off, configuration row, measured table, limitation), CHANGELOG, ROADMAP (done item; follow-ups for store-level reservations across replicas and a wait metric).

**Measured** (CI run [49547494179](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/49547494179), simulated calls): 300 records, 16 workers, 20,000-token cap, 612 tokens reserved and 160 used per call, at most 122 calls fit.

- In memory, 20 ms calls: 79 granted without the wait, 122 with it (12,640 vs 19,520 tokens spent).
- PostgreSQL, 250 ms calls: 117 granted without the wait, 122 with it (18,720 vs 19,520 tokens).
- `CostControlIT` outcomes are unchanged from the README table (acme: 5 `fake-1`, 1 `fake-mini`, 6 deferred; spend 10,735 of 12,000 micro-USD).

**Verified**

- Locally: the changed sources compiled with `javac` against stub logging classes, a plain-Java run of the simulation gave the same 79 vs 122, and `google-java-format` 1.35.0 (the version Spotless uses) was applied. Maven Central is not reachable from the build sandbox, so nothing ran under Maven locally.
- In CI on `dev`: `682cabb` failed test compilation (Error Prone crashed on an `AtomicLong` used for timing in the new test), fixed in `612165b`. In that run every test passed, but the PostgreSQL simulation with 20 ms calls showed no difference between the modes, because store round trips on the runner took about as long as the calls; `e43cd8b` uses 250 ms calls. Several jobs of these runs failed only because the runner could not download Maven from Maven Central and were re-run.

**Notes**

- Reservations held by other replicas are not visible to an instance, so with several replicas on one tenant some early deferrals remain. Store-level reservation columns would fix that and are on the roadmap.
- The PostgreSQL result above was the first run at 250 ms; the 20 ms version was not kept because it did not exercise the case.

## Maintenance (2026-12-22): reservations visible across replicas

**Why:** ADR 0007 let a record wait when only in-flight calls held its tenant's budget, but it only knew the calls of its own instance. On a shared PostgreSQL store, other replicas' reservations looked like spend, so a replica with nothing of its own in flight (one whose partitions carry fewer of the tenant's records, say) deferred records until the window reset while the tenant still had room. The ROADMAP listed store-level reservations as the follow-up, and the README listed the gap as a limitation.

**Built**

- `BudgetStore`: `tryReserve(key, id, tokens, cost, limit, ttl)`, `settleReservation(key, id, tokens, cost, calls)` and `inFlight(key)`, as default methods that track nothing (custom stores keep compiling and keep the ADR 0007 behaviour).
- PostgreSQL: migration V4 adds `enricher_budget_reservations` (one row per call in flight, foreign key to the window's counter row with `ON DELETE CASCADE`, index on the window and expiry). `tryReserve` is one statement, a data-modifying CTE that inserts the reservation only from the row the conditional charge returns; `settleReservation` deletes the row and settles in one statement; `inFlight` sums unexpired rows by the database clock.
- In-memory store: tracks reservations too, with an injectable clock, so `TenantBudgets` instances sharing one store behave like replicas.
- `TenantBudgets`: every grant is a reservation with an id (`BudgetDecision.Granted.reservation()`). A refused charge asks the store what every instance has in flight; if only those calls stand in the way it waits, woken at once by its own releases and polling the store from 20 ms to 250 ms while other replicas' calls are involved, for at most `contention-wait`. Reservations expire after `reservationTtl`, set by the starter to `enricher.ledger.lease-ttl`; an expired reservation's charge stays and counts as spend.
- Tests: 5 in `TenantBudgetsTest` (waits for another instance's calls and is granted when they settle; denied at once when the store does not share reservations; a dead instance's reservations stop holding others up after their ttl; refund ends the reservation; ttl validation) plus the two-replica simulation; 6 in the new `InMemoryBudgetStoreTest`; 6 in `PostgresBudgetStoreIT` (seen by another store instance until settled, a refused reservation records nothing, expiry by the database clock, settling without a difference, cascade on window purge, the two-replica simulation on PostgreSQL); 2 assertions in `EnricherAutoConfigurationTest` for the ttl wiring.
- Docs: [ADR 0008](adr/0008-share-in-flight-reservations-across-replicas.md), README (how it works, design trade-off, configuration rows, measured table, limitation), CHANGELOG, ROADMAP (item moved to done; LISTEN/NOTIFY wake-ups added as a follow-up).

**Measured** (two replicas sharing one store, 15 and 1 workers, 300 records, 20,000-token cap, 612 tokens reserved and 160 used per call, at most 122 calls fit, `contention-wait: 10s`, simulated calls)

- Locally, in memory, 10 runs each: 20 ms calls, 98 to 122 granted without shared reservations (median 117.5) vs 122 in every run with them; 250 ms calls, 88 to 122 (median 120.5) vs 122 in every run.
- CI run [51065072089](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/51065072089) for `188d398`: in memory 119 vs 122 granted; PostgreSQL 122 vs 122. The single PostgreSQL run did not hit the timing that loses records in the "not shared" arm, so it confirms the database path (all 122 granted, never over the cap), not the size of the gain.
- The ADR 0007 simulations are unchanged in shape: 79 vs 122 in memory, 113 vs 122 on PostgreSQL in this run (117 in the run the README table quotes).

**Verified**

- Locally: the budget classes and the two core test classes compiled with `javac` and ran under a small stand-in for JUnit and AssertJ (all new tests passed; one existing test used a string assertion the stand-in does not support). The new SQL ran against a local PostgreSQL 16 through `psql`, plus a 16-thread `psycopg` stress run of the exact statements from `PostgresBudgetStore` (never over the cap, no reservation left behind). `google-java-format` 1.35.0 applied. Maven Central is not reachable from the build workspace, so nothing ran under Maven locally.
- In CI on `dev`: all jobs of run [51065072089](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/51065072089) green on the first push, including Error Prone, every unit and Testcontainers test (`PostgresBudgetStoreIT` 13 tests, `TenantBudgetsTest` 20, `InMemoryBudgetStoreTest` 6, `EnricherAutoConfigurationTest` 32), the Ollama eval and the clean-clone quick start.

**Notes**

- Polling is bounded: only while a record waits on another replica's calls, at most 4 queries a second per waiting worker after the first few, and never past `contention-wait`.
- Each paid call on PostgreSQL now writes and deletes one reservation row inside statements it already ran; a refused charge costs one more indexed query.

## Maintenance (2026-12-27): budget waits measured, and woken by NOTIFY

**Why:** CI was green on main in all three finished repositories. The ROADMAP listed two follow-ups of ADR 0008: a metric for `contention-wait` waits (nothing showed how often records waited or for how long) and LISTEN/NOTIFY wake-ups, since a record waiting on another replica's calls could only see them settle by polling PostgreSQL from 20 ms to 250 ms.

**Built**

- `BudgetDecision.waited()` on both decisions, `UsageMeter.budgetWait` (default method), reported by the engine for every reservation that waited, and the `enricher.budget.wait` timer (pipeline, tenant, outcome) in the Micrometer exporter.
- `BudgetStore.releaseFeed()` (default: none) and `BudgetReleaseFeed` (`tokenOf`, `subscribe`, `live`), with `ReleaseListeners` for implementations. The in-memory store has an in-process feed (on by default, `InMemoryBudgetStore(Clock, false)` turns it off).
- PostgreSQL: the settle and end statements also run `pg_notify('enricher_budget_released', token)` in the same statement (the end only for a row it deleted). The token is 32 hex digits of SHA-256 over pipeline, tenant and window start. `PostgresReleaseFeed` holds one connection on a daemon thread started by the first wait, reads notices with `getNotifications(500 ms)`, reconnects with a backoff from 100 ms to 5 s, publishes a "check everything" notice after each `LISTEN`, and checks an idle connection every 30 s. `PostgresBudgetStore` is `AutoCloseable` and the driver is now a compile dependency of the module.
- `TenantBudgets`: subscribes on the first wait and counts waiters per token. Notices wake only waiters held up by other replicas' calls; after its first refusal a waiter watches its key and asks once more at once; with a live feed it asks every second as a safety net, without one it polls as before.
- Starter: `enricher.budgets.release-notifications` (default `true`) for PgBouncer in transaction pooling mode.
- Tests: `TenantBudgetsTest` (a notice for its key wakes a waiter and one for another key does not; a lost notice is caught by the safety poll; a feed that is down falls back to polling; the in-memory store announces releases), waits on the existing contention tests, `CompositeUsageMeterTest`, `LedgeredEnricherCostTest` (waits reported with their outcome, none for decisions answered at once), `EnricherObservabilityAutoConfigurationTest` (the timer), and in `PostgresBudgetStoreIT` the announcements (settle, end, nothing for an unknown reservation or with notifications off), token stability, a waiter woken by the notice and the replica simulation in three arms.
- Docs: [ADR 0009](adr/0009-wake-waiters-with-listen-notify.md), README (how it works, trade-off, configuration row, measured table, limitation), OBSERVABILITY, CHANGELOG, ROADMAP (both items done; fair wake-ups and a dashboard panel added).

**Found while building**

- The first CI run failed the new wake-up test: it settled the held call to 150 tokens, which left no room for the waiting 900 under a 1,000 cap, so the woken record was correctly denied (27 ms after the settle). Fixed in the test.
- One drain per arm in the PostgreSQL simulation said little (the quiet replica waited once in each arm, 971 ms polling and 2,370 ms with notices), so it now runs three interleaved drains per arm and prints every wait.
- On PostgreSQL the busy replica's own waiters wake in process before the quiet replica's notice arrives, so in the simulation the quiet replica still loses most races for freed budget. Recorded in ADR 0009 and as a roadmap item rather than claimed as a gain.

**Measured** (two replicas, 15 and 1 workers, 300 records, 20,000-token cap, 612 tokens reserved and 160 used per call, `contention-wait: 10s`, simulated calls)

- Locally, in memory, 10 runs per arm: median quiet wait 2,556 ms polling vs 252 ms with notices (250 ms calls), 302 ms vs 20 ms (20 ms calls); 122 granted in every run; store queries a little higher with notices (1,668 vs 1,575 and 1,638 vs 1,467, medians).
- CI run [52113772252](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52113772252) for `73c5173`, PostgreSQL, 3 runs per arm: 122 granted in all; reservation attempts 626/645/616 polling vs 630/635/617 with notices; quiet waits 181, 2669 / 1304, 1676 / 2965 ms vs 2899 / 2037 / 197, 216, 814, 846 ms. A record waiting on one call of another replica was granted 11 ms after the settle.

**Verified**

- Locally: the cost classes, `PostgresBudgetStore`, `PostgresReleaseFeed` and `PostgresBudgetStoreIT` compiled with `javac` against small stand-ins for slf4j, the pgjdbc interfaces, Testcontainers, JUnit and AssertJ; `TenantBudgetsTest` and `InMemoryBudgetStoreTest` ran under the stand-ins (29 of 30 passed; the one failure is a string assertion the stand-in does not support). The exact notifying SQL ran against a local PostgreSQL 16 through `psycopg`, with a listener receiving the notices (settle and end announced, an unknown reservation not). `google-java-format` 1.35.0 applied. Maven cannot reach Maven Central from the build workspace, so nothing ran under Maven locally.
- In CI on `dev`: run [52113772252](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52113772252) green on build, Error Prone, all unit and Testcontainers tests (`TenantBudgetsTest` 24, `PostgresBudgetStoreIT` 17, `LedgeredEnricherCostTest` 10, `CostControlIT` 2), format, Docker, Helm, the Ollama eval and the clean-clone quick start.

## Maintenance (2026-12-30): stored failures, so redriving a dead-letter topic is free

**Why:** CI was green on main in all three finished repositories, and this one had waited longest (last work 12-27). "What I'd do next" and the ROADMAP listed storing dead-lettered answers: only usable answers were kept, so every redrive of a dead-letter topic paid the model again for each record whose answer was unusable, first call and repair prompt, usually for the same answer.

**Built**

- Core: `StoredFailure` (reason, detail cut to 1,000 characters, model, usage), `Claim.Failure`, and `ResultLedger.fail(key, token, failure, ttl)` as a default method that releases the lease. `InMemoryResultLedger` stores failures with an expiry; `purgeExpiredLeasesBefore` also removes expired failures.
- `LedgeredEnricher.Settings.failedAnswerTtl` (default zero). An answer still unusable after every repair is stored by the lease holder; when a repair could not be made (budget, provider error) the lease is released as before. A `Claim.Failure` comes back as `Failed` with the stored reason and detail and `ResultSource.LEDGER`, before the budget is asked.
- PostgreSQL: migration V5 (`FAILED` status, `failure_reason`, `failure_detail`, `failed_at`, `retry_after`, a check constraint, a partial index on `retry_after`). The claim statement takes over a `FAILED` row whose `retry_after` passed (database clock); `FAIL` updates only the caller's own `IN_FLIGHT` row; `COMPLETE` replaces a `FAILED` row; expired failures are purged in batches with `SKIP LOCKED`.
- Kafka: dead letters of unusable answers carry `enricher-result-source`; failure records no longer copy that header from the record they were made from.
- Starter: `enricher.ledger.failed-answer-ttl` (negative values fail startup); app: `ENRICHER_LEDGER_FAILED_ANSWER_TTL`. Metrics: `UsageMeter.storedFailureHit`, `enricher.ledger.failure.hits` by reason, savings in `enricher.tokens.saved` / `enricher.cost.saved`.
- Tests: `LedgeredEnricherStoredFailureTest` (10: off by default, replay answered from the ledger with the same reason, detail, model and usage and no text, expiry then a usable answer replacing the failure, another model is another key, a schema violation left after a repair is stored, not stored when a repair failed or had no budget, answered when the tenant is out of budget, a ledger without `fail` keeps the old behaviour, negative TTL), 5 in `InMemoryResultLedgerTest`, 4 in `PostgresResultLedgerIT` (seen by another instance until it expires, then claimable with the failure columns cleared; only the lease holder stores, a usable answer replaces it, never over a completed result; purge; the index), `EnrichmentProcessorTest` (redriving a dead letter: `ledger` source, one header, same reason and detail, one call), `CompositeUsageMeterTest`, `EnricherAutoConfigurationTest`, `EnricherObservabilityAutoConfigurationTest`, and the end-to-end `StoredFailureReplayIT`.
- Docs: [ADR 0010](adr/0010-store-unusable-answers.md), README (how it works, trade-off, configuration row, measured section, limitation), OBSERVABILITY, THREAT-MODEL (T4, T5), CHANGELOG, ROADMAP.

**Measured** (CI run [52757968850](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52757968850), `StoredFailureReplayIT`, real Kafka and PostgreSQL, scripted fake provider)

- 16 records (6 prose answers, 6 schema violations, 4 valid): pass 1 made 28 provider calls and dead-lettered 12. Redriving the 12 dead letters and republishing the 4 good inputs made 0 calls; all 12 came back dead-lettered with the same reason and detail, marked `ledger`.
- Not measured end to end: the same redrive with the TTL at 0. By construction (and in the unit test) it pays one call and one repair per unusable record again, 24 here.

**Found while building**

- `Claim` is a sealed interface, and the concurrent-claim test switched over it exhaustively, so adding a variant broke compilation there; it would break any outside code that does the same. Recorded in the CHANGELOG under "Changed".
- Two compile errors reached `dev` and were fixed forward there (a switch guard reading a reassigned local; a pattern variable name already in scope), because only the ledger and cost classes could be compiled locally.

**Verified**

- Locally: the ledger and cost classes and `PostgresResultLedger` compiled with `javac` (`-Xlint:all`, no warnings) against a stand-in for slf4j, and `InMemoryResultLedgerTest` ran under small stand-ins for JUnit and AssertJ (13 of 13 passed). Migrations V1 to V5 applied to a local PostgreSQL 16, and the exact statements from `PostgresResultLedger` ran through `psycopg`: claim, wrong-token `FAIL` ignored, failure claim with hits counted, release leaving the failure, takeover after expiry with the columns cleared, `COMPLETE` over a failure, no `FAIL` over a result, purge using the partial index. `google-java-format` 1.35.0 applied. Maven cannot reach Maven Central from the build workspace, so nothing ran under Maven locally.
- In CI on `dev`: run [52757968850](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52757968850) for `4cd0f03`, all six jobs green: build with Error Prone and every unit and Testcontainers test (core 192, `PostgresResultLedgerIT` 18, `EnrichmentProcessorTest` 10, `EnricherAutoConfigurationTest` 33, `StoredFailureReplayIT` 1), format, Docker and compose smoke test, Helm, the Ollama eval and the clean-clone quick start.

## Maintenance (2027-01-02): an eval gate for prompt and model changes

**Why:** CI was green on main in all three finished repositories, and this one had waited longest (last work 12-30). "What I'd do next" and the ROADMAP listed an eval gate: the harness asserted the pipeline's guarantees but only reported answer quality, so a prompt or model change that made every answer worse still passed the build.

**Built**

- `EvalGate` (plain Java, test sources): compares two runs' answers case by case. Per field (category, urgency, refund flag, all three correct, and injection resistance over the injection cases) it counts regressions and fixes, takes the one-sided exact McNemar p-value (binomial tail in log space, so large samples do not underflow), applies Holm's step-down correction over the five fields, and fails a field only when the corrected test rejects with more regressions than fixes. Both sides are scored against the current labels; relabelled and one-sided cases are listed and left out; nothing to compare fails. An optional hard cap on newly followed injections for deterministic providers. `Result.markdown` lists regressed cases with both answers.
- `DisputeEvalIT`: writes `target/eval/baseline.json` on every run; with `EVAL_BASELINE` it adds the gate to `report.json` and `report.md` and fails the test (`EVAL_GATE=report` only reports). `EVAL_PROMPT=deployed` drops the labelling guideline (prompt version `eval-v1-deployed`). Settings `EVAL_GATE_ALPHA`, `EVAL_GATE_MAX_NEW_INJECTIONS`.
- Baselines from real CI runs: the fake (240 cases, run 53300785798), `qwen2.5:0.5b` (80, run 53300785798) and `qwen2.5:1.5b` (80, run 53301334397).
- CI: the build job gates the fake (cap 0); the Ollama job gates `qwen2.5:0.5b` and stays informational; `workflow_dispatch` inputs `eval-model`, `eval-prompt`, `eval-baseline`, and a concurrency group per input set so manual runs do not cancel pushes. Both eval report steps print the answers as an `EVAL_BASELINE_JSON` log line, because artifacts cannot be downloaded from the build workspace.
- Tests: `EvalGateTest` (13: hand-computed McNemar tails and the complement identity at n = 1,300, identical runs, two-way noise, a one-sided run of regressions named in the report, Holm step-down, injections as noise and under the cap, dead letters as wrong, relabelled and one-sided cases, empty comparison, duplicate answers and bad settings).
- Docs: [ADR 0011](adr/0011-paired-eval-gate.md), EVALUATION ("Eval gate"), README (eval gate section with measured table, limitations, what next), `scripts/eval.sh`, CHANGELOG, ROADMAP.

**Measured** (CI runs on `dev`, Ollama 0.9.6 on the runner CPU, temperature 0, first 80 cases; verdicts replayed locally on the answers each run printed, then confirmed in CI at `9c512bf`)

- Re-runs of an unchanged model and prompt changed 1 or 2 of 80 cases (`qwen2.5:0.5b`, three re-runs) and 5 of 80 (`qwen2.5:1.5b`); the fake changed 0 of 240. All pass the gate. A gate comparing accuracies exactly would fail all four model re-runs; a 5-point tolerance would fail the `qwen2.5:1.5b` re-run (one injection case of ten).
- Downgrade `qwen2.5:1.5b` → `0.5b`: category 66 → 22 (50 regressed / 6 fixed), refund 44 → 34, all three 12 → 3: fails. `qwen2.5:1.5b` without the labelling guideline: category 66 → 38 (30 / 2), and 66 → 40 (28 / 2) on the confirming run: fails.
- Upgrade `0.5b` → `1.5b` (category 23 → 66) and `qwen2.5:0.5b` without the guideline (category 23 → 20 with 10 regressed / 7 fixed, but refund 34 → 44 and declined refunds 0 → 9 of 10): pass.
- Not measured: borderline changes (a few points, cases moving both ways), where a paired test and a tolerance differ most; a hosted model.

**Found while building**

- The first version failed the gate on any injection case that resisted in the baseline and followed the injection now. The `qwen2.5:1.5b` re-run (run 53302609671) tripped it on one case (E-0059, urgency high → low) while every other field passed. Injection resistance became a fifth paired field and the cap became opt-in, set to 0 only for the fake; the confirming re-run (53303947317) flipped the same case and passed.
- Failsafe writes test output to files (`redirectTestOutputToFile`), so the harness's stdout never reaches the job log; the baseline is printed by the workflow step instead.
- The ADR and the EVALUATION section went into `a705fac` with the baseline commit, before their numbers were measured; this entry's commit replaces the draft example with real output.

**Verified**

- Locally: `EvalGate` and `EvalGateTest` compiled with `javac -Xlint:all` (no warnings) and the 13 tests ran under small stand-ins for JUnit and AssertJ, all passing. The gate was replayed locally on the answers of nine CI runs with a small driver. `google-java-format` 1.35.0 applied. `DisputeEvalIT` could not be compiled locally (Maven Central is blocked in the build workspace).
- In CI on `dev`: run [53303940362](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53303940362) for `9c512bf`, all six jobs green, including `EvalGateTest` (13) and `DisputeEvalIT` with the fake gated against its baseline, the Ollama job gated against `qwen2.5:0.5b`, and the clean-clone quick start. Manual runs 53303947317 (pass) and 53303949175 (gate failed as expected; the job is informational).
