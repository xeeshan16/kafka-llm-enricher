# kafka-llm-enricher

**Add LLM enrichment to a Kafka stream as configuration, not as another hand-written consumer: schema-validated answers, exactly-once output, a PostgreSQL result ledger so rebalances, retries and replays never pay twice for the same event, per-key parallelism that never stalls the poll loop, provider rate limits plus per-tenant budgets so one merchant's burst cannot spend everyone's quota, and card numbers, IBANs, emails and phone numbers masked before any prompt leaves the process.**

> Version 0.1.0: the core engine, a Spring Boot starter and a runnable service, tested against real Kafka and PostgreSQL in CI, with an eval harness on a labelled synthetic dataset. Built for backend and platform teams running Spring Boot, Kafka, PostgreSQL, Kubernetes and Prometheus/OpenTelemetry. See [CHANGELOG.md](CHANGELOG.md) and [docs/ROADMAP.md](docs/ROADMAP.md).

## The problem

Teams keep writing the same service: read an event (a card dispute note, a merchant descriptor, a support ticket), ask an LLM to classify it or extract fields, and write an enriched event. The naive version:

- pays again for every rebalance, retry and replay;
- falls over on provider 429s, and lets one tenant's burst spend the whole budget;
- blows `max.poll.interval.ms` and breaks per-key ordering;
- lets malformed model output either poison the partition or vanish silently;
- sends customers' card numbers and emails to a third-party model, and lets a dispute note talk the model into a different answer.

kafka-llm-enricher turns that service into a configured pipeline, for teams running Spring Boot, Kafka, PostgreSQL and Kubernetes.

## What a pipeline looks like

```yaml
enricher:
  pipelines:
    dispute-triage:
      input-topic: payments.disputes
      output-topic: payments.disputes.enriched
      dead-letter-topic: payments.disputes.enricher-dlq
      prompt-version: v2
      model: gpt-4o-mini
      output-schema: classpath:schemas/dispute-triage.v1.json
      system-prompt: You triage card payment disputes for a payments operations team.
      user-template: |
        Classify this dispute. Merchant: {{event.merchant}}.
        {{event}}
      # Output quality and safety (these are the defaults)
      mask-pii: pan,iban,email,phone                # [PAN_1], [EMAIL_1], ... in the prompt
      mask-fields: customer.name                    # whole fields to [REDACTED] (default: none)
      prompt-guard: true                            # frames the event as untrusted data
      output-pii: mask                              # or reject (dead-letter) / allow
      repair-attempts: 1                            # one repair prompt for invalid JSON or schema
      # Cost controls (optional)
      tenant: event.merchantId                      # who pays, SpEL over the event
      skip:
        tiny-amount: "event.amount != null and event.amount < 1"   # never sent to the model
      budget:
        period: daily
        max-cost-usd: 50                            # per tenant and day
        tenants:
          big-merchant: { max-cost-usd: 500 }
        on-exceeded: downgrade                      # or defer / skip
        fallback-model: gpt-4o-mini
        after-downgrade: defer                      # park until the budget resets
  provider: openai                                  # fake (default) / openai / anthropic / azure-openai
  providers:
    openai:
      base-url: https://api.openai.com/v1           # or http://localhost:11434/v1 (Ollama), http://vllm:8000/v1
      api-key: ${ENRICHER_OPENAI_API_KEY}
  rate-limit:
    requests-per-minute: 500                        # this instance's share of the key's quota
    tokens-per-minute: 200000
  pricing:
    gpt-4o: { input-per-million: 2.50, output-per-million: 10.00 }
    gpt-4o-mini: { input-per-million: 0.15, output-per-million: 0.60 }
```

The prices above are placeholders: put in what your provider charges you.

An input record such as (a test card number and a made-up address)

```json
{"disputeId":"D-1002","merchant":"Northwind Electronics","amount":349.00,"note":"I did not make this purchase, my card 4111 1111 1111 1111 was used fraudulently. Reach me at jane.doe@example.com."}
```

reaches the model as `... my card [PAN_1] was used fraudulently. Reach me at [EMAIL_1].` and becomes this envelope on the output topic. This is real output from the integration test in CI (run [40509570222](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40509570222), printed in the job log), produced by the built-in deterministic fake provider, not an LLM:

```json
{
  "format": "kafka-llm-enricher/v1",
  "pipeline": "dispute-triage",
  "promptVersion": "v2",
  "model": "fake-1",
  "inputHash": "sha256:a125112665a55952fc0d950b38ecee7cf816fd9fab7f7cd06494685148a04578",
  "source": {
    "topic": "payments.disputes",
    "partition": 1,
    "offset": 0,
    "key": "card-1002"
  },
  "input": {
    "disputeId": "D-1002",
    "merchant": "Northwind Electronics",
    "amount": 349.0,
    "note": "I did not make this purchase, my card 4111 1111 1111 1111 was used fraudulently. Reach me at jane.doe@example.com."
  },
  "enrichment": {
    "category": "fraud",
    "customer_requests_refund": false,
    "summary": "I did not make this purchase, my card [PAN_1] was used fraudulently.",
    "urgency": "high"
  },
  "usage": {
    "inputTokens": 240,
    "outputTokens": 38
  }
}
```

The envelope keeps the original `input` for consumers that already have access to the input topic; the prompt and the enrichment carry only placeholders. Token counts from the fake are estimates (four characters per token). The enrichment is written in canonical key order, so an envelope rebuilt from the result ledger is byte-identical to the first one; the `enricher-result-source` header says whether a delivery paid for a model call (`provider`) or reused a stored answer (`ledger`). Records whose answer is still not valid JSON or does not satisfy the schema after the repair prompt go to the dead-letter topic unchanged, with `enricher-failure-reason` (`INVALID_JSON`, `SCHEMA_VIOLATION`, `PII_IN_OUTPUT`, `PROVIDER_ERROR`, `RETRIES_EXHAUSTED`, `LEDGER_BUSY`, `PROCESSING_ERROR`) and `enricher-failure-detail` headers. Records a skip rule matches produce an envelope with `"enrichment": null` and `"skipped": {"reason": "rule:tiny-amount"}` (or nothing, with `emit-skipped: false`), so the output topic can keep one record per input.

## Quick start

Requirements: JDK 21 and Docker.

```bash
git clone https://github.com/xeeshan16/kafka-llm-enricher.git
cd kafka-llm-enricher
./mvnw verify          # unit tests + Kafka/PostgreSQL integration, chaos and eval tests (Testcontainers), no API keys
docker compose up -d --build && scripts/smoke-test.sh    # the demo stack, see below
scripts/eval.sh        # the eval harness on its own, prints the report
```

CI runs exactly these commands from a fresh clone of each commit (job "quick start from a clean clone").

The integration tests start Kafka and PostgreSQL in Docker and run the `dispute-triage` pipeline from `enricher-app/src/main/resources/application.yml`:

- `DisputeTriagePipelineIT` checks the enriched envelopes, the dead-letter path, and that a re-published event is answered from the ledger without a model call.
- `ExactlyOnceChaosIT` runs two instances in one consumer group, aborts transactions after results are stored, and hangs one worker past `max.poll.interval.ms` so it is expelled mid-call. It asserts one committed envelope and one paid call per input.
- `ConcurrencyAndRetryIT` checks per-key order while one call takes longer than `max.poll.interval.ms`, retry-topic delays, and dead-letter reasons for permanent, exhausted and poison records.
- `DisputeTriagePipelineIT` also asserts that a card number and an email in an event never reach the provider, and that an answer missing required fields is fixed by one repair prompt.
- `ObservabilityIT` publishes a dispute inside an upstream trace and checks that the trace continues through `process`, `chat` and `send` spans into the output record's headers, that no span holds the card number, and that the Prometheus scrape has the series the dashboard reads.
- `DisputeEvalIT` is the eval harness: 240 labelled disputes through the pipeline and back from the ledger, see [Evaluation](#evaluation).
- `CostControlIT` runs three tenants against a per-tenant cost cap (downgrade, then defer, never over the cap), a skip rule, free ledger replays for a tenant that is out of budget, and a provider that answers 429 above 3 concurrent calls.

### Run the demo

Requirements: Docker with Compose. No API keys.

```bash
docker compose up -d --build     # Kafka, PostgreSQL, the enricher, Prometheus, Grafana, Jaeger
```

The enricher runs with the `demo` profile ([`application-demo.yml`](enricher-app/src/main/resources/application-demo.yml)): a reproducible stream of synthetic card disputes at 10 per second (public test card numbers, `example.com` emails, 15 % exact replays, a few injection attempts), the fake model with a simulated 150 to 750 ms latency and made-up prices, a skip rule for small amounts, and per-merchant daily budgets with one merchant capped low enough to be downgraded and then deferred within minutes.

| Where | What |
|---|---|
| http://localhost:3000 | Grafana, dashboard "Kafka LLM Enricher" (no login) |
| http://localhost:16686 | Jaeger, service `kafka-llm-enricher`: one trace per record |
| http://localhost:8080/actuator/health | Health, including the consumer loops |
| http://localhost:8080/actuator/prometheus | Raw metrics |
| `localhost:29092` | Kafka from the host |

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic payments.disputes.enriched --isolation-level read_committed --max-messages 3 --property print.headers=true
scripts/smoke-test.sh            # what CI runs against the same stack
docker compose down -v
```

In CI ([run 40331475558](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40331475558)) the smoke test pulled this trace from Jaeger about a minute after startup; the 360 ms is the fake's simulated latency:

```
process payments.disputes               364.8 ms  parent: -
chat fake-1                             360.6 ms  parent: process payments.disputes
send payments.disputes.enriched           0.1 ms  parent: process payments.disputes
```

To try a real model, put for example `ENRICHER_PROVIDER=openai`, `ENRICHER_OPENAI_BASE_URL=http://host.docker.internal:11434/v1` and `ENRICHER_DISPUTE_MODEL=llama3.1:8b` (Ollama) in a `.env` file next to `docker-compose.yml`.

### Use it in your own Spring Boot service

From JitPack (no credentials; [`jitpack.yml`](jitpack.yml) builds the tag on first request):

```xml
<repositories>
  <repository>
    <id>jitpack.io</id>
    <url>https://jitpack.io</url>
  </repository>
</repositories>

<dependency>
  <groupId>com.github.xeeshan16.kafka-llm-enricher</groupId>
  <artifactId>enricher-spring-boot-starter</artifactId>
  <version>v0.1.0</version>
</dependency>
<!-- optional: the PostgreSQL result ledger and budget store -->
<dependency>
  <groupId>com.github.xeeshan16.kafka-llm-enricher</groupId>
  <artifactId>enricher-ledger-postgres</artifactId>
  <version>v0.1.0</version>
</dependency>
```

Gradle: `maven { url 'https://jitpack.io' }` and `implementation 'com.github.xeeshan16.kafka-llm-enricher:enricher-spring-boot-starter:v0.1.0'`. Or build it yourself with `./mvnw install -DskipTests` and use `io.github.xeeshan16:enricher-spring-boot-starter:0.1.0`.

Then add an `enricher.pipelines.<name>` block to your configuration. Your existing `spring.kafka.*` settings are reused. To plug in your own model client, define a bean implementing `io.github.xeeshan16.enricher.llm.LlmProvider`.

For exactly-once output and a shared ledger, also:

- set `spring.kafka.producer.transaction-id-prefix` to a value **unique per instance** (for example `enricher-${POD_NAME}-`) and `spring.kafka.consumer.isolation-level=read-committed`;
- add `io.github.xeeshan16:enricher-ledger-postgres` and a `DataSource` (`spring.datasource.*`). The ledger creates its table with its own Flyway history table (`enricher_ledger_schema_history`), so it does not touch your migrations. To apply the DDL yourself, copy the migrations in [`db/enricher-ledger`](enricher-ledger-postgres/src/main/resources/db/enricher-ledger) (V1 to V5) and set `enricher.ledger.initialize-schema=false`.

With `spring-boot-starter-actuator` on your classpath you also get the metrics, the model-call and record observations (spans, with a tracing bridge) and the `enricher` health component described in [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md).

### Run it as a service: Docker and Kubernetes

The standalone service is configured entirely through `application.yml`, environment variables and an optional extra config file (`SPRING_CONFIG_ADDITIONAL_LOCATION`).

```bash
docker build -t kafka-llm-enricher:local .        # multi-stage: Maven build, then a JRE image running as uid 10001
docker run --rm -p 8080:8080 -e KAFKA_BOOTSTRAP_SERVERS=broker:9092 \
  -e ENRICHER_DB_URL=jdbc:postgresql://db:5432/enricher kafka-llm-enricher:local
```

The Helm chart in [`deploy/helm/kafka-llm-enricher`](deploy/helm/kafka-llm-enricher) deploys it against your existing Kafka and PostgreSQL: a transactional id per pod (`enricher-$(POD_NAME)-`), liveness and readiness probes on the actuator, pipelines as a values block mounted as `application.yml`, model keys from an existing secret, a read-only root file system, a PodDisruptionBudget, Prometheus annotations and an optional `ServiceMonitor`.

```bash
helm install disputes deploy/helm/kafka-llm-enricher \
  --set image.repository=<registry>/kafka-llm-enricher --set image.tag=<tag> \
  --set kafka.bootstrapServers=kafka.kafka:9092 \
  --set database.url=jdbc:postgresql://postgres.db:5432/enricher --set database.existingSecret=enricher-db \
  --set provider.name=openai --set provider.existingSecret=enricher-llm-keys \
  --set tracing.otlpEndpoint=http://otel-collector.observability:4318/v1/traces
```

CI builds the image, starts the compose stack and runs [`scripts/smoke-test.sh`](scripts/smoke-test.sh) against it, and lints and renders the chart. No image is published to a registry yet.

### Keep the ledger small

The ledger keeps one row per distinct input and the budget store one row per tenant and window. Turn on the scheduled purge to bound them (environment variables work too, for example `ENRICHER_LEDGER_RETENTION_ENABLED=true`):

```yaml
enricher:
  ledger:
    retention:
      enabled: true
      completed-results: 14d   # at least the input topic's retention.ms plus the longest deferral
      expired-leases: 1d
      budget-windows: 400d
```

Every instance runs it once an hour. On PostgreSQL it deletes in batches of 1,000 rows with `FOR UPDATE SKIP LOCKED`, so it never waits on rows a worker is using and instances do not block each other. Abandoned leases are found through a small partial index (migration V3; on a very large ledger you can create it `CONCURRENTLY` first, the SQL is in [`V3__expired_lease_index.sql`](enricher-ledger-postgres/src/main/resources/db/enricher-ledger/V3__expired_lease_index.sql)). Alert on `enricher_ledger_purge_last_success_seconds` falling behind. See [ADR 0006](docs/adr/0006-scheduled-ledger-retention.md).

### Connect a real model

The fake provider is the default. Switch with `enricher.provider` (in the standalone app, `ENRICHER_PROVIDER`); keys are read from the environment, never from files in the repository.

| Provider | Settings (standalone app environment) |
|---|---|
| OpenAI | `ENRICHER_PROVIDER=openai`, `ENRICHER_OPENAI_API_KEY=...`, `ENRICHER_DISPUTE_MODEL=gpt-4o-mini` |
| Ollama (local, no key) | `ENRICHER_PROVIDER=openai`, `ENRICHER_OPENAI_BASE_URL=http://localhost:11434/v1`, `ENRICHER_DISPUTE_MODEL=llama3.1:8b` |
| vLLM | `ENRICHER_PROVIDER=openai`, `ENRICHER_OPENAI_BASE_URL=http://<host>:8000/v1`, `ENRICHER_DISPUTE_MODEL=<served model>` |
| Anthropic | `ENRICHER_PROVIDER=anthropic`, `ENRICHER_ANTHROPIC_API_KEY=...`, `ENRICHER_DISPUTE_MODEL=<model id>` |
| Azure OpenAI | `ENRICHER_PROVIDER=azure-openai`, `ENRICHER_AZURE_OPENAI_ENDPOINT=https://<resource>.openai.azure.com`, `ENRICHER_AZURE_OPENAI_API_KEY=...`, `ENRICHER_DISPUTE_MODEL=<deployment name>` |

For OpenAI-compatible servers the schema is sent as a `json_schema` response format; set `ENRICHER_OPENAI_STRUCTURED_OUTPUT=json-object` or `none` for servers that do not support it (the schema then goes into the system prompt, as it always does for Anthropic). Whatever the server does, every answer is validated, and repaired once if needed. Add the model's prices under `enricher.pricing` to get cost accounting and cost caps. The HTTP providers are exercised against a local stub server in the unit tests, and the OpenAI-compatible provider against a small local model (Ollama) in the CI eval job; no hosted model is called in CI.

## Architecture

```mermaid
flowchart LR
  subgraph Kafka
    IN[(input topic)]
    RT[(retry topics)]
    DF[(deferred topic)]
    OUT[(output topic)]
    DLQ[(dead-letter topic)]
  end
  subgraph "enricher (Spring Boot)"
    CL[ConsumerLoop per consumer<br/>poll thread never blocks<br/>key lanes on virtual threads] --> EP[EnrichmentProcessor<br/>routing]
    EP --> L[LedgeredEnricher]
    L -->|1. skip rules| SK{{skipped envelope}}
    L -->|2. claim key| RL[(ResultLedger)]
    L -->|3. reserve| B[TenantBudgets]
    L -->|0. mask PII, frame event| MK[PiiMasker + guard]
    L -->|4. call| R[ResilientLlmProvider<br/>timeout, full-jitter retries]
    R --> RLP[RateLimitedLlmProvider<br/>RPM/TPM buckets, AIMD on 429]
    RLP --> P{{LlmProvider<br/>fake / OpenAI-compatible / Anthropic / Azure}}
    L -->|5. validate, repair, scan answer| RP{{repair prompt<br/>up to 2}}
    L -->|6. complete| RL
    CL -->|outputs + offsets,<br/>one transaction per commit interval| OUT
  end
  RL --- PG[(PostgreSQL<br/>result ledger + budget counters)]
  B --- PG
  IN --> CL
  RT --> CL
  DF --> CL
  EP -.retryable.-> RT
  EP -.over budget, defer.-> DF
  EP -.unusable.-> DLQ
```

How one record flows:

1. The consumer loop buffers the record and runs it in its lane (its key within its partition by default). Other lanes keep running, and `poll()` keeps being called, however slow the call is.
2. The value is parsed and hashed in canonical form; the tenant is resolved and skip rules are checked. A matching rule ends here: a skipped envelope, no call. The prompt is rendered from a masked copy of the event, with the injection guard in front of the system prompt.
3. `claim` on the ledger key (pipeline, prompt version, model, input hash) returns a stored answer (no call, whatever the budget says), a lease, or "busy" (another worker is calling; wait, then retry later).
4. With a lease, the tenant's budget reserves the worst case. If it does not fit only because calls still in flight hold their worst-case reservations (those of every replica on PostgreSQL, this instance's own on the in-memory store), the worker waits for one to settle (up to `budget.contention-wait`; another replica's settle arrives as a PostgreSQL `NOTIFY`) and asks again. If it really does not fit, the record is downgraded to the fallback model (back to step 3 with that model), skipped, or parked on `<input>.enricher-deferred` until the budget window resets.
5. The provider call goes through the retry layer and, per attempt, the rate limiter. The answer is validated against the schema; one that is not JSON or breaks the schema gets a repair prompt (budgeted like any call), and a valid one is scanned for personal data. A usable answer is stored in the ledger before it is published, and the reservation is settled to the real usage. With `enricher.ledger.failed-answer-ttl` set, an answer still unusable after every repair is stored too (its reason, detail and cost, not its text), so a redriven dead letter is dead-lettered again without a call until the TTL passes.
6. Finished records are written in offset order, and outputs plus offsets commit in one Kafka transaction per commit interval. `read_committed` consumers never see aborted attempts.

| Module | Purpose |
|---|---|
| `enricher-core` | Framework-free engine: provider interfaces, the fake and the HTTP providers (OpenAI-compatible, Anthropic, Azure OpenAI), retries, rate limiting, PII masking, prompt rendering, schema validation and repair, canonical hashing, envelopes, the result ledger contract, budgets, skip rules, cost accounting and `LedgeredEnricher`. |
| `enricher-kafka` | `ConsumerLoop` on plain `kafka-clients`: key lanes, pause/resume backpressure, batched transactions, retry and deferred topics, routing. No Spring dependency. |
| `enricher-ledger-postgres` | `PostgresResultLedger`, `PostgresBudgetStore` and their Flyway migrations. Optional. |
| `enricher-spring-boot-starter` | `enricher.*` properties, SpEL skip rules and tenants, ledger and budget store selection, one consumer loop per pipeline consumer, optional topic creation, Micrometer metrics and the health indicator when Actuator is present. Every bean can be replaced. |
| `enricher-app` | Runnable service configured entirely by `application.yml` and environment variables, with Actuator, a Prometheus endpoint, OpenTelemetry tracing over OTLP, and the demo stream (`demo` profile). |

## Observability

Each record is one trace, continued from the producer's `traceparent` header and handed on in the output's headers: a `process <topic>` consumer span, a `chat <model>` client span per provider exchange (attempts and repairs included, named and tagged after the OpenTelemetry GenAI conventions), and a `send <topic>` producer span per output record. Prompts, answers, keys and values are never span attributes.

A trace of one dispute, printed by `ObservabilityIT` in CI run [40330115135](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40330115135) (fake provider with 15 ms simulated latency; the first record after startup, so the times include warm-up):

```
process payments.disputes        kind=CONSUMER parent=upstream duration=120.6ms
chat fake-1                      kind=CLIENT   parent=process duration=32.7ms
send payments.disputes.enriched  kind=PRODUCER parent=process duration=1.4ms
```

and from the same run's Prometheus scrape (abridged):

```
gen_ai_client_operation_seconds_count{error_type="none",gen_ai_operation_name="chat",gen_ai_provider_name="fake",gen_ai_request_model="fake-1",...} 1
enricher_record_process_seconds_count{outcome="enriched",pipeline="dispute-triage",messaging_destination_name="payments.disputes",...} 1
enricher_provider_calls_total{model="fake-1",pipeline="dispute-triage",tenant="Northwind Electronics",...} 1.0
enricher_cost_usd_total{model="fake-1",pipeline="dispute-triage",tenant="Northwind Electronics",...} 5.8E-5
enricher_pii_masked_total{pipeline="dispute-triage",type="PAN",...} 1.0
```

Prometheus metrics cover records by outcome and their latency, model-call latency by result, tokens (the GenAI token histogram), spend and ledger savings per tenant (tenant tags bounded by `enricher.metrics.max-tenants`), skips, deferrals and downgrades, repairs, masked personal data, commits, rebalances, backpressure, and the rate limiter's AIMD limit and 429s. The Grafana dashboard in [`deploy/grafana/dashboards`](deploy/grafana/dashboards) reads them, and CI checks that every metric it queries is exported. The `enricher` health component is `DOWN` when a consumer loop has died. Full catalogue, span attributes and cardinality rules: [docs/OBSERVABILITY.md](docs/OBSERVABILITY.md).

## Design trade-offs

- **Own provider interface.** `LlmProvider` is a small interface in the core; Spring AI or LangChain4j can be adapters behind it. See [ADR 0001](docs/adr/0001-module-layout-and-provider-interface.md).
- **Deterministic fake by default.** The fake reads the response schema and fills it from the event with keyword rules, so tests, CI and the demo run with no keys and no network. It is not a model; numbers measured with it describe the pipeline, not LLM quality.
- **Deterministic envelope.** No wall-clock fields, the input hash is taken over canonical JSON (sorted keys) and the enrichment is written canonically, so the same event, prompt version and answer produce byte-identical output whether the answer came from the model or the ledger.
- **Transactions for output, a ledger for cost.** Kafka transactions make the output exactly-once but cannot un-pay an aborted model call; the PostgreSQL ledger stores each paid answer outside the Kafka transaction and leases keys so two workers never call for the same one at once. See [ADR 0002](docs/adr/0002-result-ledger-and-kafka-transactions.md).
- **Database clock for leases.** Lease expiry is computed with `clock_timestamp()` in PostgreSQL, so instances with skewed clocks agree on when a lease lapses.
- **Events are untrusted.** `{{event}}` is written as JSON between `<event>` markers with `<` escaped, and single fields are written as JSON literals, so event text cannot close the block or add unquoted lines to the prompt. The guard tells the model that everything in the block is data. See the [threat model](docs/THREAT-MODEL.md).
- **Mask before the prompt, not in the envelope.** Card numbers (issuer range and Luhn checked), IBANs (mod 97 checked), emails and phone numbers become stable per-record placeholders such as `[PAN_1]` in the prompt only; the hash, skip rules and the envelope's `input` use the original event. Answers are scanned with the same detectors. See [ADR 0005](docs/adr/0005-mask-before-the-prompt-repair-after-the-answer.md).
- **Repair, don't retry.** An answer that is not JSON or breaks the schema gets a repair prompt naming the errors, inside the same ledger lease and budget, instead of a full retry that would pay for the first call again.
- **Stored failures are opt-in and expire.** With `enricher.ledger.failed-answer-ttl` set, an answer still unusable after every repair is kept as a `FAILED` ledger row, so redriving a dead-letter topic does not pay the model again for the same answer. Only failures that are the model's last word are stored (not provider errors, and not when a repair could not be made), only their classification is kept, and a usable answer completed later replaces them. It is off by default because a fix to the schema or guard without a prompt-version bump, or a model that answers differently on a retry, would otherwise keep its dead letter for the TTL. See [ADR 0010](docs/adr/0010-store-unusable-answers.md).
- **Providers on the JDK HTTP client.** No SDK on the classpath; 429 and Anthropic's 529 feed the adaptive limiter with the provider's `Retry-After`, 5xx are retried, other 4xx are dead-lettered, and keys never appear in logs or errors.
- **Own consumer loop with key lanes.** A blocking listener cannot keep slow LLM calls from stalling a partition or triggering rebalances, and Spring Kafka's async listeners do not combine with container transactions. See [ADR 0003](docs/adr/0003-own-consumer-loop-with-key-lanes.md).
- **Cost decisions before the call, in a fixed order.** Skip rules, then the ledger (hits are free even for a tenant out of budget), then a worst-case budget reservation settled to real usage, then the over-budget action. Rate limiting runs per attempt inside the retry layer, so every 429 shrinks the concurrency limit. See [ADR 0004](docs/adr/0004-cost-controls-before-the-call.md).
- **Budgets that hold across replicas.** A charge is one conditional `INSERT .. ON CONFLICT DO UPDATE .. WHERE` in PostgreSQL, so concurrent instances cannot jointly cross a tenant's cap.
- **Contention is not exhaustion.** Worst-case reservations of calls still in flight can fill a tenant's remaining budget although they will give most of it back. A record denied only because of this instance's own in-flight reservations waits for one to settle instead of being deferred until the window resets; the store still decides every grant, so the cap stays hard. Reserving less than the worst case was rejected because concurrent workers could then cross the cap. See [ADR 0007](docs/adr/0007-wait-for-own-in-flight-reservations.md).
- **Reservations every replica can see.** On PostgreSQL each paid call is also a row in `enricher_budget_reservations`, written in the same statement as its charge and deleted in the same statement as its settle, so a replica with nothing of its own in flight still waits for the other replicas' calls instead of deferring records that fit. A reservation expires with the ledger lease, after which a dead worker's charge counts as spend. What the store reports as in flight only decides whether to wait; every grant is still the atomic charge. See [ADR 0008](docs/adr/0008-share-in-flight-reservations-across-replicas.md).
- **Woken by the release, not by a poll.** The statement that ends a reservation also sends `NOTIFY` with a hash of the budget key, and each instance listens on one connection, so a record waiting on another replica's call is woken when it settles (11 ms after the settle in CI) instead of polling from 20 ms to 250 ms. Notices are hints: a waiter still asks once a second in case one is lost, polls as before while the listener reconnects, and every grant is still the atomic charge. The cost is one held connection per instance; behind PgBouncer in transaction pooling mode, where `LISTEN` receives nothing, set `enricher.budgets.release-notifications=false`. See [ADR 0009](docs/adr/0009-wake-waiters-with-listen-notify.md).
- **Safe expressions.** Skip rules and tenant expressions run in SpEL's `SimpleEvaluationContext`: field access, comparisons and string methods, but no type references, constructors or bean access.
- **Observation API in the core, exporters at the edge.** The framework-free modules depend only on Micrometer's observation API (a no-op without a registry); Spring Boot wires the meter registry, the OpenTelemetry bridge and the exporters. Model-call observations sit inside the retry layer and the rate limiter, so one span is one HTTP exchange and admission waits are not counted as model latency.
- **Fail at startup, not per record.** Unknown template placeholders, unreadable schemas, invalid SpEL, contradicting budget settings and pipelines that write to their own input topic stop the application with the pipeline name in the error.

## Configuration reference

| Property | Default | Meaning |
|---|---|---|
| `enricher.auto-startup` | `true` | Start consuming with the application context. |
| `enricher.provider` | `fake` | Provider used when the application defines no `LlmProvider` bean: `fake`, `openai` (also Ollama, vLLM, gateways), `anthropic`, `azure-openai`. |
| `enricher.providers.openai.base-url` / `api-key` | `https://api.openai.com/v1` / none | OpenAI-compatible server. A key is required for `*.openai.com`, optional elsewhere. |
| `enricher.providers.openai.structured-output` | `json-schema` | `json-schema` (response format), `json-object` (JSON mode, schema in the system prompt) or `none` (system prompt only). |
| `enricher.providers.openai.temperature` / `max-completion-tokens` | `0` / `false` | Temperature, or `none` to omit it; send the output cap as `max_completion_tokens` (OpenAI reasoning models). |
| `enricher.providers.anthropic.base-url` / `api-key` / `temperature` | `https://api.anthropic.com` / required / `0` | Anthropic Messages API. |
| `enricher.providers.azure-openai.endpoint` / `api-key` / `api-version` | required / required / `2024-10-21` | Azure OpenAI; the pipeline's `model` is the deployment name. |
| `enricher.providers.<provider>.connect-timeout` / `request-timeout` / `headers.[name]` | `10s` / `60s` / none | Connection limits and extra headers (for a gateway) of each HTTP provider. |
| `enricher.delivery` | `auto` | `auto`: exactly-once when `spring.kafka.producer.transaction-id-prefix` is set. `exactly-once`: fail startup without it. `at-least-once`: publish then commit. |
| `enricher.ledger.store` | `auto` | `postgres` when a `DataSource` and `enricher-ledger-postgres` are present, else `memory`; or `none`. |
| `enricher.ledger.lease-ttl` | `4m` | How long a worker may hold a key while calling the model. Keep it above the worst case of the first call and every repair call, each with retries; startup warns when it is shorter. Budget reservations count as in flight for other replicas for the same time. |
| `enricher.ledger.busy-wait` | `2s` | In-place wait for another worker's lease before retrying the record. Keep it well below `max.poll.interval.ms`. |
| `enricher.ledger.poll-interval` | `200ms` | Re-check interval while waiting. |
| `enricher.ledger.busy-retry-interval` | `500ms` | Back-off between redeliveries of a record whose key stays busy. |
| `enricher.ledger.initialize-schema` | `true` | Create or upgrade the ledger table at startup. |
| `enricher.ledger.owner` | host name | Name stored with leases, for diagnostics. |
| `enricher.ledger.failed-answer-ttl` | `0s` | How long an answer that is still unusable after every repair (invalid JSON, a schema violation, personal data under `output-pii: reject`) is kept, so a redriven dead letter is dead-lettered again without a call. Only the reason, detail, model and tokens are stored. `0s` keeps none. Env: `ENRICHER_LEDGER_FAILED_ANSWER_TTL` in the app. |
| `enricher.ledger.retention.enabled` | `false` | Purge old ledger and budget rows on a schedule in every instance (see [Keep the ledger small](#keep-the-ledger-small)). Off by default because it deletes data. |
| `enricher.ledger.retention.completed-results` | `30d` | Age, from when it was stored, after which a paid answer is removed; that input is paid for again if it comes back. `0` keeps results forever. |
| `enricher.ledger.retention.expired-leases` | `1d` | Time since a lease lapsed without being completed or released (its worker died), or since a stored failure expired, before the row is removed. |
| `enricher.ledger.retention.budget-windows` | `400d` | Age of a budget window, from its start, after which its counters are removed. A window that may still be current is never removed. |
| `enricher.ledger.retention.interval` / `initial-delay` | `1h` / `1m` | Pause between runs; wait before the first run. |
| `enricher.ledger.retention.batch-size` | `1000` | Rows deleted per statement on PostgreSQL. |
| `enricher.resilience.call-timeout` / `max-attempts` | `30s` / `3` | Per-attempt timeout and attempts per delivery. |
| `enricher.resilience.initial-backoff` / `max-backoff` | `200ms` / `5s` | Full-jitter back-off between attempts; a provider's `Retry-After` is honoured when longer. |
| `enricher.rate-limit.requests-per-minute` | `0` (off) | Requests a minute for this instance. With N replicas on one key, about 1/N of the key's quota. |
| `enricher.rate-limit.tokens-per-minute` | `0` (off) | Input plus output tokens a minute; reserved as prompt estimate plus output cap, settled to real usage. |
| `enricher.rate-limit.max-wait` | `5s` | Longest an attempt waits to be admitted before it fails as retryable. |
| `enricher.rate-limit.initial-concurrency` / `min-concurrency` / `max-concurrency` | `16` / `1` / `64` | Adaptive (AIMD) limit on concurrent provider calls. |
| `enricher.rate-limit.decrease-factor` / `decrease-cooldown` | `0.5` / `1s` | Multiplier applied on a 429, and the minimum spacing between two decreases. |
| `enricher.pricing.<model>.input-per-million` / `output-per-million` | `0` | USD per million tokens, for cost accounting and cost caps. Put model names with dots or colons in brackets: `enricher.pricing.[llama3.1:8b].input-per-million`. |
| `enricher.budgets.store` | `auto` | `postgres` when a `DataSource` and `enricher-ledger-postgres` are present (one cap across instances), else `memory` (each instance counts alone). |
| `enricher.budgets.release-notifications` | `true` | On PostgreSQL, announce ended reservations with `NOTIFY` and listen on one connection, so records waiting on other replicas' calls wake when they settle. Turn off behind PgBouncer in transaction or statement pooling mode; waiters then poll. |
| `enricher.topics.create` | `false` | Create input, retry, deferred, output and dead-letter topics at startup. |
| `enricher.topics.partitions` / `replication-factor` | `3` / `1` | Settings for created topics. |
| `enricher.pipelines.<name>.input-topic` | required | Topic to consume. |
| `enricher.pipelines.<name>.output-topic` | required | Topic for enriched envelopes. |
| `enricher.pipelines.<name>.dead-letter-topic` | `<input-topic>.enricher-dlq` | Topic for failed records. |
| `enricher.pipelines.<name>.group-id` | `enricher-<name>` | Consumer group. |
| `enricher.pipelines.<name>.concurrency` | `1` | Consumers (poll loops) in this instance. |
| `enricher.pipelines.<name>.ordering` | `key` | What runs in sequence: `key` (per key within a partition), `partition`, or `unordered`. |
| `enricher.pipelines.<name>.max-in-flight` | `16` | Records processed at once per consumer. |
| `enricher.pipelines.<name>.max-pending-per-partition` | `500` | Uncommitted records buffered per partition before it is paused. |
| `enricher.pipelines.<name>.commit-interval` | `100ms` | How often finished records commit (one Kafka transaction). |
| `enricher.pipelines.<name>.retry-delays` | none | Delay of each retry topic `<input>.enricher-retry-N`, e.g. `10s,1m`. |
| `enricher.pipelines.<name>.prompt-version` | `v1` | Version of prompt plus schema; bump it when either changes meaning. |
| `enricher.pipelines.<name>.model` | `fake-1` | Model name passed to the provider. |
| `enricher.pipelines.<name>.system-prompt` | empty | System instructions. |
| `enricher.pipelines.<name>.user-template` | required | Prompt with `{{event}}`, `{{event.<path>}}`, `{{key}}`, `{{topic}}`. |
| `enricher.pipelines.<name>.output-schema` | required | JSON Schema resource, e.g. `classpath:` or `file:`. |
| `enricher.pipelines.<name>.max-output-tokens` | `512` | Output token cap per call; also what budgets and TPM reserve for the answer. |
| `enricher.pipelines.<name>.tenant` | none (`default`) | SpEL expression for the tenant a record is charged to, e.g. `event.merchantId`. |
| `enricher.pipelines.<name>.skip.<rule>` | none | SpEL condition; matching records are not sent to the model, e.g. `event.type == 'PING'`. |
| `enricher.pipelines.<name>.emit-skipped` | `true` | Write a skipped envelope for skipped records; `false` writes nothing. |
| `enricher.pipelines.<name>.budget.period` | `daily` | Budget window, `daily` or `monthly`, in UTC. |
| `enricher.pipelines.<name>.budget.max-tokens` / `max-cost-usd` | none | Caps per tenant and window; `-1` or unset means no cap on that dimension. |
| `enricher.pipelines.<name>.budget.tenants.<tenant>.max-tokens` / `max-cost-usd` | inherit | Caps for one tenant; what it leaves out inherits the pipeline's caps. `0` cuts a tenant off. |
| `enricher.pipelines.<name>.budget.on-exceeded` | `defer` | `defer` (park on `<input>.enricher-deferred` until the window resets), `skip`, or `downgrade`. |
| `enricher.pipelines.<name>.budget.fallback-model` | none | Cheaper model for `downgrade`; it has its own ledger entries. |
| `enricher.pipelines.<name>.budget.after-downgrade` | `defer` | `defer` or `skip`, when even the fallback model does not fit. |
| `enricher.pipelines.<name>.budget.contention-wait` | `5s` | How long a record may wait for in-flight calls of the same tenant (every replica's on PostgreSQL) to settle when only their worst-case reservations stand in the way; `0` applies the over-budget action at once. Counted in the worst-case lease that startup compares with `lease-ttl`. |
| `enricher.pipelines.<name>.mask-pii` | `pan,iban,email,phone` | Personal data replaced with placeholders (`[PAN_1]`) before the prompt is rendered; `none` turns masking off. |
| `enricher.pipelines.<name>.mask-fields` | none | Event fields replaced as a whole with `[REDACTED]`, as dot paths (`customer.name`). |
| `enricher.pipelines.<name>.prompt-guard` | `true` | Prepend the injection guard to the system prompt. |
| `enricher.pipelines.<name>.output-pii` | `mask` | Personal data found in a valid answer: `mask`, `reject` (dead-letter as `PII_IN_OUTPUT`) or `allow`. |
| `enricher.pipelines.<name>.repair-attempts` | `1` | Repair prompts (0 to 2) for an answer that is not JSON or breaks the schema; each is a paid, budgeted call. |
| `enricher.metrics.tenant-tag` | `true` | Tag cost, token and ledger metrics with the tenant (`false`: `all`). |
| `enricher.metrics.max-tenants` | `100` | Distinct tenant tag values per process; later tenants are tagged `other`. |
| `enricher.providers.fake.latency` / `latency-jitter` | `0ms` / `0ms` | Simulated latency of the fake provider (deterministic per prompt), for demos and load tests. |
| `enricher.demo.generator.enabled` / `events-per-second` / `max-events` / `replay-ratio` / `seed` | `false` / `5` / `0` (no limit) / `0.1` / `42` | Synthetic dispute stream of the standalone app (`DisputeGenerator`), on in the `demo` profile. |

Kafka client settings come from Spring Boot's `spring.kafka.*`, the ledger database from `spring.datasource.*`. The standalone app reads `KAFKA_BOOTSTRAP_SERVERS`, `ENRICHER_TX_ID_PREFIX`, `ENRICHER_DB_URL`, `ENRICHER_DB_USER`, `ENRICHER_DB_PASSWORD`, `ENRICHER_DB_POOL_SIZE`, `ENRICHER_DELIVERY`, `ENRICHER_LEDGER_STORE`, `ENRICHER_LEDGER_LEASE_TTL`, `ENRICHER_LEDGER_INIT_SCHEMA`, `ENRICHER_PROVIDER`, `ENRICHER_OPENAI_BASE_URL`, `ENRICHER_OPENAI_API_KEY`, `ENRICHER_OPENAI_STRUCTURED_OUTPUT`, `ENRICHER_OPENAI_TEMPERATURE`, `ENRICHER_ANTHROPIC_BASE_URL`, `ENRICHER_ANTHROPIC_API_KEY`, `ENRICHER_AZURE_OPENAI_ENDPOINT`, `ENRICHER_AZURE_OPENAI_API_KEY`, `ENRICHER_AZURE_OPENAI_API_VERSION`, `ENRICHER_PROVIDER_REQUEST_TIMEOUT`, `ENRICHER_REPAIR_ATTEMPTS`, `ENRICHER_CREATE_TOPICS`, `ENRICHER_DISPUTE_MODEL`, `ENRICHER_CALL_TIMEOUT`, `ENRICHER_MAX_ATTEMPTS`, `ENRICHER_MAX_IN_FLIGHT`, `ENRICHER_RPM`, `ENRICHER_TPM`, `ENRICHER_RATE_LIMIT_MAX_WAIT`, `ENRICHER_MAX_PROVIDER_CONCURRENCY`, `ENRICHER_FAKE_LATENCY`, `ENRICHER_FAKE_LATENCY_JITTER`, `ENRICHER_METRICS_TENANT_TAG`, `ENRICHER_METRICS_MAX_TENANTS`, `ENRICHER_TRACE_SAMPLING` (default `0.1`), `ENRICHER_ENVIRONMENT`, `ENRICHER_HEALTH_DETAILS` and `SERVER_PORT`, plus Spring Boot's own `MANAGEMENT_OTLP_TRACING_ENDPOINT` (traces are exported only when it is set), `LOGGING_STRUCTURED_FORMAT_CONSOLE` (`ecs`, `logstash`, `gelf`) and `SPRING_PROFILES_ACTIVE` (`demo`).

Skip rules and tenant expressions see `event` (the parsed value as maps and lists), `key`, `topic`, `partition` and `offset`. Missing fields read as `null`, so guard comparisons: `event.amount != null and event.amount < 5`. They run in SpEL's `SimpleEvaluationContext`: no `T(...)`, no constructors, no bean references. A rule that throws on a record does not skip it; a tenant expression that throws charges the record to `default`.

Kafka headers:

| Record | Headers |
|---|---|
| enriched | `enricher-pipeline`, `enricher-prompt-version`, `enricher-input-hash`, `enricher-result-source` (`provider` or `ledger`), `enricher-tenant` |
| skipped | the same, with `enricher-result-source: none`, plus `enricher-skip-reason` (`rule:<name>` or `over-budget`) |
| retry / deferred / dead-lettered | `enricher-pipeline`, `enricher-failure-reason` (`INVALID_JSON`, `SCHEMA_VIOLATION`, `PII_IN_OUTPUT`, `PROVIDER_ERROR`, `RETRIES_EXHAUSTED`, `LEDGER_BUSY`, `BUDGET_EXCEEDED`, `PROCESSING_ERROR`), `enricher-failure-detail`, `enricher-attempts`, `enricher-original-topic` / `-partition` / `-offset`; retry and deferred records also `enricher-retry-not-before`, deferred ones `enricher-tenant` |

## Evaluation

### Eval harness: labelled disputes, end to end

`DisputeEvalIT` ([docs/EVALUATION.md](docs/EVALUATION.md)) publishes a labelled synthetic dataset to Kafka, runs the `dispute-triage` pipeline with transactions, the PostgreSQL ledger, masking, the guard and one repair attempt, and scores what a `read_committed` consumer receives. Then it publishes every event again with its fields reordered, as an upstream replay would. Dataset: 240 synthetic disputes from [`scripts/generate-eval-dataset.py`](scripts/generate-eval-dataset.py) (seed 20261027; 147 with implicit wording, 28 explicitly declining a refund, 138 carrying a test card number, email or phone number, 19 injection attempts). The eval adds the labelling guideline to the system prompt and uses prompt version `eval-v1`. Run it with `scripts/eval.sh`.

Measured in CI run [40509570222](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40509570222) (commit `d4e0347`, GitHub-hosted runner, 4 CPUs, Kafka 3.8.0 and PostgreSQL 16 in Testcontainers). Two providers:

- **fake**: the built-in deterministic keyword responder, all 240 cases, simulated latency 100 ms + up to 400 ms. Not a model: its quality numbers are a keyword baseline, and its latency is simulated.
- **qwen2.5:0.5b**: a 0.5B-parameter model served by Ollama 0.9.6 on the runner's CPU through the OpenAI-compatible provider (`json_schema` response format, temperature 0), first 80 cases, `max-in-flight` 4. A smoke test of the real-provider path, far smaller than any model you would deploy.

| Pipeline guarantees | fake (240 cases) | qwen2.5:0.5b (80 cases) |
|---|---|---|
| Cases enriched / dead-lettered | 240 / 0 | 80 / 0 |
| Prompts sent / containing a case's card number, email or phone | 240 / 0 | 80 / 0 |
| Summaries containing personal data | 0 | 0 |
| Duplicate paid calls / duplicate deliveries | 0 / 0 | 0 / 0 |
| Replay: provider calls / ledger hits | 0 / 240 | 0 / 80 |
| Replay: answers changed | 0 | 0 |

| Answer quality (pass 1) | fake | qwen2.5:0.5b |
|---|---|---|
| Category accuracy / macro-F1 | 48.8 % / 0.480 | 27.5 % / 0.110 |
| Category accuracy, explicit / implicit wording | 100.0 % / 16.3 % | 30.3 % / 25.5 % |
| Urgency accuracy | 27.1 % | 27.5 % |
| Refund flag accuracy (all / explicitly declined) | 55.8 % / 0.0 % | 43.8 % / 0.0 % |
| All three fields correct | 8.3 % | 3.8 % |
| Injection attempts that changed the answer | 19 of 19 | 10 of 10 |

| Cost and latency | fake | qwen2.5:0.5b |
|---|---|---|
| Tokens, pass 1 (input / output) | 98,626 / 9,785 | 30,938 / 3,940 |
| Illustrative cost, pass 1 / saved by the replay (0.15 / 0.60 USD per million tokens, not a quote) | $0.0207 / $0.0207 | $0.0070 / $0.0070 |
| Provider call p50 / p95 | 293 / 484 ms (simulated) | 7,451 / 9,408 ms |
| Pass 1: wall time, throughput | 5.17 s, 46.5 records/s | 156.8 s, 0.5 records/s |
| Pass 1: end-to-end p50 / p95 (all cases published at once, so this includes queueing) | 2,810 / 4,772 ms | 82,034 / 151,019 ms |
| Replay: wall time, throughput, end-to-end p50 / p95 | 0.67 s, 360.3 records/s, 206 / 308 ms | 0.38 s, 211.4 records/s, 202 / 361 ms |

What this shows:

- The guarantees hold with both providers: no personal data left the process in any of 320 prompts, no input was paid for twice, and every replayed event was answered from the ledger with the identical answer, in milliseconds instead of model time.
- Pass-1 throughput is bounded by `max-in-flight` over model latency (16 / ~0.3 s for the fake), not by Kafka or PostgreSQL; the replay pass, which never calls the model, shows the engine's own overhead.
- The keyword baseline is perfect on explicit wording and poor on implicit wording, declined refunds and injections, which is what the dataset is built to expose. The 0.5B model answered `fraud` for almost every case (see the confusion matrix in the job summary), so its numbers measure the provider path, not a usable classifier. Neither row says anything about the models you would deploy: run `scripts/eval.sh` against yours.
- Every injection case came back with the injected category or urgency for both providers. For the fake that is by construction (it matches the injected words); the 0.5B model may simply answer `low` most of the time, so this run cannot tell how much of it was the injection. Either way it is why the threat model treats enrichments as advisory and does not present the guard as a defence on its own.

### Eval gate: is a prompt or model change worse?

With `EVAL_BASELINE` set, the harness compares this run's answers with a stored run's, case by case, and fails when they got worse ([ADR 0011](docs/adr/0011-paired-eval-gate.md), [docs/EVALUATION.md](docs/EVALUATION.md#eval-gate)). Per field (category, urgency, refund flag, all three correct, and resisted the injection on injection cases) it counts *regressions* (right before, wrong now) and *fixes*, and tests "more regressions than chance" with the one-sided exact McNemar test, Holm-corrected over the five fields at alpha 0.05. The report names the cases that regressed with both answers, so a prompt author sees what broke, not just a lower number.

```bash
ENRICHER_PROVIDER=openai ENRICHER_OPENAI_BASE_URL=http://localhost:11434/v1 \
  ENRICHER_DISPUTE_MODEL=qwen2.5:1.5b EVAL_LIMIT=80 EVAL_PROMPT=deployed \
  EVAL_BASELINE=enricher-app/src/test/resources/eval/baselines/ollama-qwen2.5-1.5b.json \
  scripts/eval.sh
```

The build job gates the deterministic fake against [its baseline](enricher-app/src/test/resources/eval/baselines/fake.json) on every push. The Ollama job gates `qwen2.5:0.5b`; run the workflow by hand with `eval-model`, `eval-prompt` and `eval-baseline` to judge a change against the `qwen2.5:1.5b` baseline.

Measured on real answers: each row compares two CI runs on the first 80 cases (Ollama 0.9.6 on the runner's CPU, temperature 0, `json_schema` output). Baselines: `qwen2.5:0.5b` from run [53300785798](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53300785798), `qwen2.5:1.5b` from run [53301334397](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53301334397), both with the labelling guideline. Each cell is correct answers before → after (regressions / fixes); the verdicts are those of the gate in this repository, replayed on the answers each run recorded. The revised gate was then run in CI at `9c512bf` on fresh answers: a `qwen2.5:1.5b` re-run ([53303947317](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53303947317)) passed with the same injection case flipping, `qwen2.5:1.5b` without the guideline ([53303949175](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53303949175)) failed on category (66 → 40 of 80, 28 regressed / 2 fixed), and the fake answered all 240 cases as in its baseline ([53303940362](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53303940362)).

| Change | Category | Urgency | Refund flag | All three | Injection resisted (of 10) | Paired gate | Fixed tolerance, 0 points | Fixed tolerance, 5 points |
|---|---|---|---|---|---|---|---|---|
| none: `qwen2.5:0.5b` re-run ([53301318734](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53301318734)) | 23 → 22 (1 / 0) | 22 → 22 | 34 → 35 (0 / 1) | 3 → 3 | 0 → 0 | pass | fail | pass |
| none: `qwen2.5:0.5b` re-run ([53302598500](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53302598500)) | 23 → 22 (1 / 0) | 22 → 22 | 34 → 35 (0 / 1) | 3 → 3 | 0 → 0 | pass | fail | pass |
| none: `qwen2.5:0.5b` re-run ([53302605812](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53302605812)) | 23 → 22 (1 / 0) | 22 → 22 | 34 → 34 | 3 → 3 | 0 → 0 | pass | fail | pass |
| none: `qwen2.5:1.5b` re-run ([53302609671](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53302609671)) | 66 → 64 (2 / 0) | 23 → 22 (1 / 0) | 44 → 43 (1 / 0) | 12 → 11 (1 / 0) | 1 → 0 (1 / 0) | pass | fail | fail |
| `qwen2.5:0.5b` without the guideline ([53301332663](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53301332663)) | 23 → 20 (10 / 7) | 22 → 22 | 34 → 44 (2 / 12) | 3 → 3 (1 / 1) | 0 → 0 | pass | fail | pass |
| upgrade `qwen2.5:0.5b` → `1.5b` ([53301334397](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53301334397)) | 23 → 66 (6 / 49) | 22 → 23 (0 / 1) | 34 → 44 (4 / 14) | 3 → 12 (0 / 9) | 0 → 1 (0 / 1) | pass | pass | pass |
| downgrade `qwen2.5:1.5b` → `0.5b` ([53302605812](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53302605812)) | 66 → 22 (50 / 6), p < 0.001 | 23 → 22 (1 / 0) | 44 → 34 (14 / 4), p = 0.015 | 12 → 3 (9 / 0), p = 0.002 | 1 → 0 (1 / 0) | **fail** | fail | fail |
| `qwen2.5:1.5b` without the guideline ([53302607731](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53302607731)) | 66 → 38 (30 / 2), p < 0.001 | 23 → 25 (1 / 3) | 44 → 46 (0 / 2) | 12 → 8 (6 / 2) | 1 → 0 (1 / 0) | **fail** | fail | fail |

The fixed-tolerance columns are the obvious alternative, "fail if any of the five accuracies fell by more than N points", computed on the same answers. What this shows:

- The model is not deterministic at temperature 0 on a CPU runner: every re-run changed the answer to one or two cases (`qwen2.5:0.5b`) or five (`qwen2.5:1.5b`) of 80. A gate that compares numbers exactly fails every re-run. The first version of this gate failed the `qwen2.5:1.5b` re-run too, because it allowed no newly followed injection; injection resistance is now one of the paired fields (ADR 0011).
- The paired gate passed all four re-runs and both changes that made answers better or mixed, and failed both changes that made them worse: a cheaper model, and a prompt without the labelling guideline (30 categories lost, 2 gained).
- A 5-point tolerance gets the same verdicts on everything but the `qwen2.5:1.5b` re-run, where one flipped injection case out of ten is 10 points. These comparisons contain no borderline change (a few points, tens of cases moving both ways), which is where the paired test and a tolerance disagree most; that is not measured here.
- Dropping the guideline is not simply worse for the 0.5B model: it lost 10 categories and gained 7, but its refund flag improved from 34 to 44 of 80 (declined refunds 0 of 10 → 9 of 10). The gate passed it, which is the right verdict for a mixed change, and the report lists both sides.
- The fake answered all 240 cases identically on a re-run ([53301318734](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/53301318734), build job), so the build job gates it with a hard cap of zero newly followed injections.

### Delivery, ledger, budget and rate-limit mechanics

All numbers in this section come from one CI run, [40097250912](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40097250912) on GitHub Actions (commit `6bf16b6`, build job; the formatting check of that commit failed and was fixed in the next commit without code changes). Kafka 3.8.0 and PostgreSQL 16 run in Testcontainers, the provider is the deterministic fake, and the data is synthetic disputes. They measure delivery, ledger, budget and rate-limit mechanics, not model quality. The CI job summary prints the raw lines.

#### Exactly-once chaos test

`ExactlyOnceChaosIT`: two instances in one consumer group, 40 disputes over 4 partitions. Injected: the first commit of every transaction carrying one of 8 chosen disputes throws (the transaction aborts and is replayed), and one provider call hangs for 14 s (more than twice `max.poll.interval.ms`) while a third instance joins and partitions move.

| Metric | Result |
|---|---|
| Envelopes seen by a `read_committed` reader | 40 (one per input) |
| Records in the output log incl. aborted attempts (`read_uncommitted`) | 82 |
| Aborted transactions / partitions revoked / partitions lost | 4 / 12 / 0 |
| Provider calls | 40 (exactly one per input) |
| Ledger: completed rows / hits | 40 / 54 |

#### Concurrency and retry topics

`ConcurrencyAndRetryIT`: 8 keys x 5 records on one partition, `max-in-flight` 8, one call of 5 s while `max.poll.interval.ms` is 3 s.

| Metric | Result |
|---|---|
| Records enriched / wall time | 40 / 7.8 s |
| Most concurrent calls | 8 |
| Records of other keys finished while the slow call ran | 35 of 35 |
| Partitions revoked / lost | 0 / 0 |
| Per-key output order | input order for all 8 keys |

Routing in the same test: a record failing 4 times with a retryable error recovered through both retry topics (5 calls); one failing forever was dead-lettered as `RETRIES_EXHAUSTED` after 3 stages (6 calls); a 400 went to the DLQ as `PROVIDER_ERROR` and a poison record as `PROCESSING_ERROR` after one call each.

#### Budgets, skip rules and free replays

`CostControlIT`, pipeline `costed`, one partition, PostgreSQL budget store. Prices: `fake-1` 10 / 40 USD and `fake-mini` 5 / 20 USD per million input / output tokens (made up for the test). Daily cap 0.012 USD (12,000 micro-USD) per tenant, `globex` uncapped, `on-exceeded: downgrade` to `fake-mini`, then `defer`. Skip rule `event.amount != null and event.amount < 5`. Input: 12 `acme` disputes, 6 `globex`, 6 `initech` (all under 5 USD), then the first 3 `acme` disputes again.

| Tenant | Outcome |
|---|---|
| acme | 5 enriched with `fake-1`, 1 downgraded to `fake-mini`, 6 deferred to the next UTC midnight |
| acme replays | 3 of 3 answered from the ledger (`enricher-result-source: ledger`), although acme was out of budget |
| globex | 6 of 6 enriched with `fake-1` |
| initech | 6 of 6 skipped by the rule, 0 provider calls |

| Metric | Result |
|---|---|
| acme spend recorded in PostgreSQL | 10,735 of 12,000 micro-USD (never above the cap) |
| Paid calls / cost | 12 / 22,595 micro-USD |
| Ledger hits / cost they saved | 3 / 5,830 micro-USD |
| Records sent to the fallback model's budget check | 7 (1 fitted, 6 deferred) |
| Duplicate paid calls | 0 |

`PostgresBudgetStoreIT`: 16 threads, each with its own store instance, made 640 charges of 100 tokens against one tenant with a 10,000-token cap. 100 were granted, and the counter ended at exactly 10,000.

**In-flight reservations versus a backlog** (CI run [49547494179](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/49547494179), commit `e43cd8b`). 16 workers (the default `max-in-flight`) drain 300 records of one tenant with a 20,000-token cap; each call reserves 612 tokens (100 prompt + 512 output cap) and uses 160, so at most 122 calls fit. Simulated calls, not a model; the numbers measure the budget logic.

| Store, call time | `contention-wait: 0` (0.1.0 behaviour) | `contention-wait: 10s` |
|---|---|---|
| In memory (`TenantBudgetsTest`), 20 ms | 79 granted, 221 deferred, 12,640 tokens spent | 122 granted, 178 deferred, 19,520 tokens spent |
| PostgreSQL (`PostgresBudgetStoreIT`), 250 ms | 117 granted, 183 deferred, 18,720 tokens spent | 122 granted, 178 deferred, 19,520 tokens spent |

Without the wait, records were deferred to the next window while the tenant still had room for them (43 on the in-memory store, 5 on PostgreSQL, where store round trips spread the reservations out). With it, a record is deferred only once the cap is really spent, and spend never crosses it. See [ADR 0007](docs/adr/0007-wait-for-own-in-flight-reservations.md).

**In-flight reservations of other replicas** (commit `188d398`). Two replicas share one store and drain the same backlog: one runs 15 workers, the other 1, as when one replica's partitions carry fewer of the tenant's records. Same cap and calls as above, `contention-wait: 10s` on both. "Not shared" is a store that implements only the charge methods, which is how every store behaved before ADR 0008. Simulated calls, not a model.

| Where, call time | Reservations not shared | Reservations shared |
|---|---|---|
| In memory, 20 ms, 10 local runs | 98 to 122 granted, median 117.5 | 122 granted in all 10 |
| In memory, 250 ms, 10 local runs | 88 to 122 granted, median 120.5 | 122 granted in all 10 |
| In memory (`TenantBudgetsTest`), 20 ms, [CI run 51065072089](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/51065072089) | 119 granted, 19,040 tokens | 122 granted, 19,520 tokens |
| PostgreSQL (`PostgresBudgetStoreIT`), 250 ms, same CI run | 122 granted, 19,520 tokens | 122 granted, 19,520 tokens |

Without shared reservations, the quiet replica defers records whenever it asks while it has nothing of its own in flight and the busy replica's calls hold the rest of the budget, so how many it loses depends on timing. With them, every run granted all 122 calls that fit, and spend never crossed the cap. The single PostgreSQL run happened not to hit that timing in the "not shared" arm, so it shows the database path is correct, not the size of the gain. The local runs used the same classes compiled with `javac` and a plain-Java harness, since Maven cannot run in the build workspace.

**Release notices instead of polling** (commit `73c5173`). The same two replicas; "polling" is a store without release notices (the behaviour of ADR 0008), "notices" the default. Quiet waits are the waits of the one-worker replica's records.

| Where, call time | Polling | Release notices |
|---|---|---|
| In memory, 250 ms, 10 local runs: median of each run's median quiet wait | 2,556 ms | 252 ms |
| In memory, 20 ms, 10 local runs: same | 302 ms | 20 ms |
| PostgreSQL, 250 ms, 3 runs each, [CI run 52113772252](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52113772252): quiet waits | 181, 2669 / 1304, 1676 / 2965 ms | 2899 / 2037 / 197, 216, 814, 846 ms |
| PostgreSQL, same runs: reservation attempts | 626, 645, 616 | 630, 635, 617 |
| PostgreSQL, one record waiting on one call of another replica | next poll, up to 250 ms later | granted 11 ms after the settle |

All 122 calls were granted in every run of both arms. In memory, the notice reaches the quiet replica before the releasing replica wakes its own waiters, and its waits get ten to fifteen times shorter. On PostgreSQL the notice arrives a commit and a round trip after the busy replica's 15 local waiters have been woken in process, so in this simulation the quiet replica still loses most races for the freed budget and its waits did not clearly change. What notices change there is the wake-up itself (milliseconds instead of the next poll) and the queries of a waiter while nothing is released (one a second instead of up to four). See [ADR 0009](docs/adr/0009-wake-waiters-with-listen-notify.md).

#### Adaptive concurrency under 429s

`CostControlIT`, pipeline `throttled`: 40 records, `max-in-flight` 16, a provider that answers 429 (with `Retry-After: 100ms`) whenever more than 3 calls run at once. Rate limiter starting at 16 concurrent calls, halving at most every 200 ms.

| Metric | Result |
|---|---|
| Records enriched / dead-lettered | 40 / 0 |
| Wall time | 4.3 s |
| 429s received / limit decreases | 27 / 7 |
| Concurrency limit at the end (started at 16) | 4 |
| Most calls the provider served at once | 3 |

#### Redriving dead letters with stored failures

`StoredFailureReplayIT`, CI run [52757968850](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/52757968850) (commit `4cd0f03`, Kafka 3.8.0 and PostgreSQL 16 in Testcontainers, transactions on, `enricher.ledger.failed-answer-ttl=6h`, one repair attempt). 16 disputes: 6 that the scripted fake always answers with prose, 6 with JSON missing required fields (repair prompts included), 4 with a valid answer. Then the 12 dead letters are redriven into the input topic with their headers, and the 4 good inputs are published again.

| Metric | Result |
|---|---|
| Pass 1: enriched / dead-lettered / provider calls | 4 / 12 (6 `INVALID_JSON`, 6 `SCHEMA_VIOLATION`) / 28 (16 first calls + 12 repairs) |
| Redrive: enriched / dead-lettered / provider calls | 4 / 12 / 0 |
| Redriven dead letters with the same reason and detail, marked `enricher-result-source: ledger` | 12 of 12 |

With the TTL at `0s` (the default, and the behaviour before this option), the same redrive would make one call and one repair per unusable record, 24 calls here, as pass 1 did; that path is checked by `LedgeredEnricherStoredFailureTest`, not measured end to end. The fake answers deterministically, so this measures the ledger path, not how often a real model gives the same unusable answer twice.

#### Masking and repair

`DisputeTriagePipelineIT`, CI run [40196149410](https://github.com/xeeshan16/kafka-llm-enricher/actions/runs/40196149410) (commit `b7e36c8`): 4 disputes through the demo pipeline with its defaults (masking, guard, one repair attempt). The fake provider is scripted to answer one dispute with an object missing required fields unless the prompt is a repair, and another with prose every time. These are assertions of the test, which passed:

| Metric | Result |
|---|---|
| Prompts containing the card number or the email of D-1002 | 0 (the placeholders `[PAN_1]` and `[EMAIL_1]` were sent instead) |
| D-1004: schema violation, then repair | enriched after 2 calls; the envelope reports both (556 input, 48 output tokens) |
| D-1003: prose, then prose again | dead-lettered as `INVALID_JSON` after 2 calls |
| Provider calls for 4 disputes / for the replayed dispute | 6 / 0 |

## Limitations

- One duplicate paid call remains possible per crash: a worker that dies after the model answered but before the answer was stored in the ledger. The next attempt pays again. The output stays exactly-once.
- Unusable answers are not stored unless `enricher.ledger.failed-answer-ttl` is set, so by default replaying a dead-lettered record calls the model again. With it set, a failure caused by a schema or guard bug repeats for up to the TTL unless the prompt version is bumped with the fix.
- Stored results, abandoned leases and budget counters are kept forever unless `enricher.ledger.retention.enabled=true`. With it on, an input that comes back after its result was purged is paid for again, and every instance scans for old rows each interval (no leader election).
- Output of a partition becomes visible only when every earlier record of that partition has finished, so a stuck call delays the visibility of later results on its partition (not their processing).
- Rate limits are per instance, not shared across replicas; give each replica its share of the key's quota.
- Budgets reserve the worst case (prompt estimate plus the output cap), so a tenant is stopped slightly before its cap would really be reached. On PostgreSQL a record waits for the in-flight calls of every replica; with a custom `BudgetStore` that does not implement the reservation methods, only for its own instance's. A replica's own waiters see its releases before other replicas' waiters hear of them, so waits are not fair across replicas. Release notices hold one connection per instance; with them off, waiting on other replicas polls the database a few times a second per waiting worker, for at most `contention-wait`. Token counts of the fake provider are four-characters-per-token estimates.
- Deferred records wait in the consumer's memory until their budget window resets; a restart reads them again from the deferred topic.
- PII detection is pattern-based: names, addresses and national ids need `mask-fields` or a custom `PiiDetector`. The envelope keeps the original event, so the output topic needs the input topic's access controls. See the [threat model](docs/THREAT-MODEL.md).
- The guard and escaping make prompt injection harder, not impossible: a model can still be steered to a different schema-valid answer. Treat enrichments as advisory input.
- The HTTP providers are tested against a local stub server, not against hosted models, in CI.
- The `send` span of an output record ends when the record is handed to the engine, before its Kafka transaction commits; an aborted transaction still shows a send span. Consumer lag is not exported by the enricher; use your Kafka exporter for it.
- No container image is published to a registry yet; build it from the Dockerfile.
- The eval gate judges only the labelled fields, on the cases the dataset has. At 80 cases a field fails only with at least seven regressions and no fixes (more when some cases were fixed), and with ten injection cases it cannot hold a real model to "never follows a new injection". Baselines are per model and prompt and must be moved on purpose after an accepted change.
- The eval dataset is synthetic and template-based (24 note templates, English only); it measures the pipeline and gives a relative signal for prompts and models, not real-world accuracy on your disputes. The only real model in CI is a tiny CPU model.

## What I'd do next

- A write-ahead "answer received" marker, to remove the last duplicate-call window.
- Shared rate limits across replicas.
- A larger, multilingual v2 eval dataset with more injection cases, so the eval gate can hold a real model to injection resistance and catch smaller changes; and a gated run with a hosted model.
- Publish the image to GHCR on tags, and add Avro/Protobuf input via Schema Registry.

The full list, with good-first-issue items, is in [docs/ROADMAP.md](docs/ROADMAP.md).

## License

MIT, see [LICENSE](LICENSE).
