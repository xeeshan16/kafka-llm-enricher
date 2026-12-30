package io.github.xeeshan16.enricher.engine;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.xeeshan16.enricher.MutableClock;
import io.github.xeeshan16.enricher.TestPipelines;
import io.github.xeeshan16.enricher.cost.BudgetLimit;
import io.github.xeeshan16.enricher.cost.BudgetPeriod;
import io.github.xeeshan16.enricher.cost.CostPolicy;
import io.github.xeeshan16.enricher.cost.InMemoryBudgetStore;
import io.github.xeeshan16.enricher.cost.OverBudgetAction;
import io.github.xeeshan16.enricher.cost.PriceTable;
import io.github.xeeshan16.enricher.cost.TenantBudgets;
import io.github.xeeshan16.enricher.cost.TenantResolver;
import io.github.xeeshan16.enricher.cost.UsageAccounting;
import io.github.xeeshan16.enricher.ledger.Claim;
import io.github.xeeshan16.enricher.ledger.InMemoryResultLedger;
import io.github.xeeshan16.enricher.ledger.LedgerKey;
import io.github.xeeshan16.enricher.ledger.NoopResultLedger;
import io.github.xeeshan16.enricher.llm.LlmProviderException;
import io.github.xeeshan16.enricher.llm.LlmRequest;
import io.github.xeeshan16.enricher.llm.TokenEstimator;
import io.github.xeeshan16.enricher.llm.fake.FakeLlmProvider;
import io.github.xeeshan16.enricher.pipeline.InputRecord;
import io.github.xeeshan16.enricher.pipeline.PipelineDefinition;
import io.github.xeeshan16.enricher.privacy.PromptSafety;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

/** Unusable answers kept in the ledger ({@code failedAnswerTtl}), so replays do not pay again. */
class LedgeredEnricherStoredFailureTest {

  private static final Duration TTL = Duration.ofHours(6);
  private static final LedgeredEnricher.Settings OFF =
      new LedgeredEnricher.Settings(
          Duration.ofSeconds(60), Duration.ofSeconds(2), Duration.ofMillis(100));
  private static final LedgeredEnricher.Settings ON = OFF.withFailedAnswerTtl(TTL);
  private static final String PROSE = "I am not able to classify this dispute.";
  private static final String GOOD =
      "{\"category\":\"fraud\",\"urgency\":\"high\",\"summary\":\"Card used without consent.\","
          + "\"customer_requests_refund\":true}";

  private final PipelineDefinition pipeline =
      TestPipelines.disputeTriage().withSafety(PromptSafety.defaults());
  private final MutableClock clock = new MutableClock(Instant.parse("2026-12-30T10:00:00Z"));
  private final InMemoryResultLedger ledger = new InMemoryResultLedger(clock, "test");
  private final PriceTable prices =
      new PriceTable(Map.of("fake-1", PriceTable.Price.of("10", "40")));
  private final UsageAccounting usage = new UsageAccounting(prices);

  private static final InputRecord RECORD =
      new InputRecord(
          "payments.disputes",
          0,
          7,
          "card-7",
          "{\"merchant\":\"Acme\",\"amount\":80,\"note\":\"Not my purchase.\"}");

  private LedgeredEnricher enricher(FakeLlmProvider provider, LedgeredEnricher.Settings settings) {
    return new LedgeredEnricher(
        new Enricher(provider), ledger, settings, clock, clock::advance, usage);
  }

  private static FakeLlmProvider answering(AtomicInteger calls, AtomicReference<String> answer) {
    return new FakeLlmProvider(
        request -> {
          calls.incrementAndGet();
          return answer.get();
        });
  }

  private LedgerKey key(FakeLlmProvider provider, PipelineDefinition p) {
    return LedgeredEnricher.keyOf(new Enricher(provider).prepare(p, RECORD));
  }

  @Test
  void byDefaultEveryReplayOfAnUnusableAnswerPaysAgain() {
    AtomicInteger calls = new AtomicInteger();
    LedgeredEnricher enricher = enricher(answering(calls, new AtomicReference<>(PROSE)), OFF);

    LedgeredEnricher.Result first = enricher.process(pipeline, RECORD);
    LedgeredEnricher.Result replay = enricher.process(pipeline, RECORD);

    assertThat(OFF.storesFailedAnswers()).isFalse();
    assertThat(first.source()).isEqualTo(ResultSource.PROVIDER);
    assertThat(replay.source()).isEqualTo(ResultSource.PROVIDER);
    assertThat(calls).hasValue(2);
    assertThat(usage.total(pipeline.name()).calls()).isEqualTo(2);
    assertThat(usage.storedFailureHits(pipeline.name())).isZero();
  }

  @Test
  void aStoredFailureAnswersReplaysForFreeWithTheSameReasonAndDetail() {
    AtomicInteger calls = new AtomicInteger();
    FakeLlmProvider provider = answering(calls, new AtomicReference<>(PROSE));
    LedgeredEnricher enricher = enricher(provider, ON);

    LedgeredEnricher.Result first = enricher.process(pipeline, RECORD);
    LedgeredEnricher.Result replay = enricher.process(pipeline, RECORD);
    LedgeredEnricher.Result again = enricher.process(pipeline, RECORD);

    EnrichmentOutcome.Failed paid = (EnrichmentOutcome.Failed) first.outcome();
    EnrichmentOutcome.Failed stored = (EnrichmentOutcome.Failed) replay.outcome();
    assertThat(first.source()).isEqualTo(ResultSource.PROVIDER);
    assertThat(replay.source()).isEqualTo(ResultSource.LEDGER);
    assertThat(again.source()).isEqualTo(ResultSource.LEDGER);
    assertThat(stored.reason()).isEqualTo(FailureReason.INVALID_JSON).isEqualTo(paid.reason());
    assertThat(stored.detail()).isEqualTo(paid.detail());
    assertThat(stored.inputHash()).isEqualTo(paid.inputHash());
    // The answer text is never stored; its model and cost are.
    assertThat(stored.response().text()).isEmpty();
    assertThat(stored.response().model()).isEqualTo(paid.response().model());
    assertThat(stored.response().usage()).isEqualTo(paid.response().usage());
    assertThat(calls).hasValue(1);

    UsageAccounting.Line total = usage.total(pipeline.name());
    assertThat(total.calls()).isEqualTo(1);
    assertThat(total.ledgerHits()).isZero();
    assertThat(usage.storedFailureHits(pipeline.name())).isEqualTo(2);
    assertThat(total.savedTokens()).isEqualTo(2 * paid.response().usage().totalTokens());
    assertThat(ledger.hits(key(provider, pipeline))).isEqualTo(2);
  }

  @Test
  void afterTheTtlTheModelIsAskedAgainAndAUsableAnswerReplacesTheFailure() {
    AtomicInteger calls = new AtomicInteger();
    AtomicReference<String> answer = new AtomicReference<>(PROSE);
    LedgeredEnricher enricher = enricher(answering(calls, answer), ON);

    enricher.process(pipeline, RECORD);
    clock.advance(TTL.minusSeconds(1));
    assertThat(enricher.process(pipeline, RECORD).source()).isEqualTo(ResultSource.LEDGER);
    clock.advance(Duration.ofSeconds(1));
    answer.set(GOOD);

    LedgeredEnricher.Result retried = enricher.process(pipeline, RECORD);
    LedgeredEnricher.Result replay = enricher.process(pipeline, RECORD);

    assertThat(retried.source()).isEqualTo(ResultSource.PROVIDER);
    assertThat(retried.outcome()).isInstanceOf(EnrichmentOutcome.Enriched.class);
    assertThat(replay.source()).isEqualTo(ResultSource.LEDGER);
    assertThat(replay.outcome()).isInstanceOf(EnrichmentOutcome.Enriched.class);
    assertThat(calls).hasValue(2);
  }

  @Test
  void anotherModelIsAnotherKeyAndPaysAgain() {
    AtomicInteger calls = new AtomicInteger();
    LedgeredEnricher enricher = enricher(answering(calls, new AtomicReference<>(PROSE)), ON);

    enricher.process(pipeline, RECORD);
    LedgeredEnricher.Result newModel = enricher.process(pipeline.withModel("fake-2"), RECORD);

    assertThat(newModel.source()).isEqualTo(ResultSource.PROVIDER);
    assertThat(calls).hasValue(2);
  }

  @Test
  void aSchemaViolationLeftAfterEveryRepairIsStored() {
    AtomicInteger calls = new AtomicInteger();
    PipelineDefinition repairing = pipeline.withRepairAttempts(1);
    FakeLlmProvider provider =
        answering(calls, new AtomicReference<>("{\"category\":\"unknown\"}"));
    LedgeredEnricher enricher = enricher(provider, ON);

    LedgeredEnricher.Result first = enricher.process(repairing, RECORD);
    LedgeredEnricher.Result replay = enricher.process(repairing, RECORD);

    assertThat(((EnrichmentOutcome.Failed) first.outcome()).reason())
        .isEqualTo(FailureReason.SCHEMA_VIOLATION);
    assertThat(replay.source()).isEqualTo(ResultSource.LEDGER);
    assertThat(((EnrichmentOutcome.Failed) replay.outcome()).reason())
        .isEqualTo(FailureReason.SCHEMA_VIOLATION);
    // The first answer and its repair, both paid once.
    assertThat(calls).hasValue(2);
    assertThat(((EnrichmentOutcome.Failed) replay.outcome()).response().usage())
        .isEqualTo(((EnrichmentOutcome.Failed) first.outcome()).response().usage());
  }

  @Test
  void aFailureIsNotStoredWhenARepairCouldNotBeMade() {
    AtomicInteger calls = new AtomicInteger();
    PipelineDefinition repairing = pipeline.withRepairAttempts(1);
    FakeLlmProvider provider =
        new FakeLlmProvider(
            request -> {
              if (calls.incrementAndGet() == 2) {
                throw new LlmProviderException("503 from provider", true);
              }
              return request.userPrompt().startsWith("Your previous answer") ? GOOD : PROSE;
            });
    LedgeredEnricher enricher = enricher(provider, ON);

    LedgeredEnricher.Result first = enricher.process(repairing, RECORD);

    assertThat(((EnrichmentOutcome.Failed) first.outcome()).reason())
        .isEqualTo(FailureReason.INVALID_JSON);
    assertThat(ledger.claim(key(provider, repairing), Duration.ofSeconds(5)))
        .isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void aFailureIsNotStoredWhenTheBudgetHadNoRoomForTheRepair() {
    AtomicInteger calls = new AtomicInteger();
    PipelineDefinition repairing = pipeline.withRepairAttempts(1);
    FakeLlmProvider provider = answering(calls, new AtomicReference<>(PROSE));
    LlmRequest firstRequest = new Enricher(provider).prepare(repairing, RECORD).request();
    TenantBudgets budgets =
        new TenantBudgets(
            new InMemoryBudgetStore(),
            prices,
            BudgetPeriod.DAILY,
            new BudgetLimit(TokenEstimator.estimate(firstRequest).totalTokens(), -1),
            Map.of(),
            clock);
    CostPolicy policy =
        new CostPolicy(
            List.of(),
            TenantResolver.jsonPointer("/merchant"),
            budgets,
            OverBudgetAction.DEFER,
            null,
            OverBudgetAction.DEFER);

    enricher(provider, ON).process(repairing, RECORD, policy);

    assertThat(calls).hasValue(1);
    assertThat(ledger.claim(key(provider, repairing), Duration.ofSeconds(5)))
        .isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void aStoredFailureIsAnsweredEvenWhenTheTenantIsOutOfBudget() {
    AtomicInteger calls = new AtomicInteger();
    FakeLlmProvider provider = answering(calls, new AtomicReference<>(PROSE));
    LedgeredEnricher enricher = enricher(provider, ON);
    enricher.process(pipeline, RECORD);
    TenantBudgets empty =
        new TenantBudgets(
            new InMemoryBudgetStore(),
            prices,
            BudgetPeriod.DAILY,
            new BudgetLimit(1, -1),
            Map.of(),
            clock);
    CostPolicy policy =
        new CostPolicy(
            List.of(),
            TenantResolver.jsonPointer("/merchant"),
            empty,
            OverBudgetAction.DEFER,
            null,
            OverBudgetAction.DEFER);

    LedgeredEnricher.Result replay = enricher.process(pipeline, RECORD, policy);

    assertThat(replay.source()).isEqualTo(ResultSource.LEDGER);
    assertThat(replay.outcome()).isInstanceOf(EnrichmentOutcome.Failed.class);
    assertThat(replay.tenant()).isEqualTo("Acme");
    assertThat(calls).hasValue(1);
  }

  @Test
  void aLedgerThatStoresNoFailuresKeepsTheOldBehaviour() {
    AtomicInteger calls = new AtomicInteger();
    LedgeredEnricher enricher =
        new LedgeredEnricher(
            new Enricher(answering(calls, new AtomicReference<>(PROSE))),
            new NoopResultLedger(),
            ON,
            clock,
            clock::advance,
            usage);

    enricher.process(pipeline, RECORD);
    LedgeredEnricher.Result replay = enricher.process(pipeline, RECORD);

    assertThat(replay.source()).isEqualTo(ResultSource.PROVIDER);
    assertThat(calls).hasValue(2);
  }

  @Test
  void rejectsANegativeTtl() {
    assertThatThrownBy(() -> OFF.withFailedAnswerTtl(Duration.ofSeconds(-1)))
        .isInstanceOf(IllegalArgumentException.class);
    assertThat(ON.storesFailedAnswers()).isTrue();
    assertThat(ON.failedAnswerTtl()).isEqualTo(TTL);
  }
}
