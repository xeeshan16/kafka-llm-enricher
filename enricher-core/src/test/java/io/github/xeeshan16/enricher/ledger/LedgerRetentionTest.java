package io.github.xeeshan16.enricher.ledger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.xeeshan16.enricher.MutableClock;
import io.github.xeeshan16.enricher.cost.BudgetKey;
import io.github.xeeshan16.enricher.cost.BudgetLimit;
import io.github.xeeshan16.enricher.cost.BudgetUsage;
import io.github.xeeshan16.enricher.cost.InMemoryBudgetStore;
import io.github.xeeshan16.enricher.ledger.LedgerRetention.Kind;
import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;

class LedgerRetentionTest {

  private static final LedgerEntry ENTRY =
      new LedgerEntry("{\"label\":\"refund\"}", "fake-1", new TokenUsage(10, 3));
  private static final Duration TTL = Duration.ofMinutes(4);
  private static final LedgerRetention.Policy POLICY =
      new LedgerRetention.Policy(Duration.ofDays(30), Duration.ofDays(1), Duration.ofDays(400));

  private final MutableClock clock = new MutableClock(Instant.parse("2026-03-10T12:00:00Z"));
  private final InMemoryResultLedger ledger = new InMemoryResultLedger(clock, "test");
  private final InMemoryBudgetStore budgets = new InMemoryBudgetStore();

  private static LedgerKey key(String hash) {
    return new LedgerKey("triage", "v1", "fake-1", "sha256:" + hash);
  }

  private void completed(LedgerKey key) {
    ledger.claim(key, TTL);
    ledger.complete(key, ENTRY);
  }

  @Test
  void removesOnlyResultsOlderThanTheirRetention() {
    LedgerKey old = key("old");
    LedgerKey recent = key("recent");
    completed(old);
    clock.advance(Duration.ofDays(20));
    completed(recent);
    clock.advance(Duration.ofDays(11)); // old is 31 days old, recent 11

    LedgerRetention.Report report = new LedgerRetention(ledger, budgets, POLICY, clock).run();

    assertThat(report.removed()).containsEntry(Kind.COMPLETED_RESULTS, 1);
    assertThat(report.failed()).isFalse();
    // The purged answer has to be paid for again; the recent one is still free.
    assertThat(ledger.claim(old, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(ledger.claim(recent, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void removesLapsedLeasesButNeverLiveOnes() {
    LedgerKey abandoned = key("abandoned");
    LedgerKey live = key("live");
    ledger.claim(abandoned, TTL);
    clock.advance(Duration.ofDays(2));
    ledger.claim(live, TTL);

    LedgerRetention.Report report = new LedgerRetention(ledger, budgets, POLICY, clock).run();

    assertThat(report.removed()).containsEntry(Kind.EXPIRED_LEASES, 1);
    assertThat(ledger.claim(live, TTL)).isInstanceOf(Claim.Busy.class);
    assertThat(ledger.claim(abandoned, TTL)).isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void leaseRemovalLeavesCompletedResultsAlone() {
    LedgerKey done = key("done");
    completed(done);
    clock.advance(Duration.ofDays(2));

    assertThat(ledger.purgeExpiredLeasesBefore(clock.instant())).isZero();
    assertThat(ledger.claim(done, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void removesOldBudgetWindows() {
    BudgetKey ancient = new BudgetKey("triage", "t1", Instant.parse("2024-12-01T00:00:00Z"));
    BudgetKey lastYear = new BudgetKey("triage", "t1", Instant.parse("2025-04-01T00:00:00Z"));
    budgets.adjust(ancient, 100, 10, 1);
    budgets.adjust(lastYear, 100, 10, 1);

    LedgerRetention.Report report = new LedgerRetention(ledger, budgets, POLICY, clock).run();

    assertThat(report.removed()).containsEntry(Kind.BUDGET_WINDOWS, 1);
    assertThat(budgets.usage(ancient)).isEqualTo(BudgetUsage.ZERO);
    assertThat(budgets.usage(lastYear).tokens()).isEqualTo(100);
  }

  @Test
  void neverRemovesABudgetWindowThatMayStillBeCurrent() {
    // A one-day retention must still keep this month's monthly window and today's daily one.
    BudgetKey thisMonth = new BudgetKey("triage", "t1", Instant.parse("2026-03-01T00:00:00Z"));
    BudgetKey today = new BudgetKey("triage", "t1", Instant.parse("2026-03-10T00:00:00Z"));
    BudgetKey lastMonth = new BudgetKey("triage", "t1", Instant.parse("2026-02-01T00:00:00Z"));
    budgets.adjust(thisMonth, 1, 1, 1);
    budgets.adjust(today, 1, 1, 1);
    budgets.adjust(lastMonth, 1, 1, 1);
    LedgerRetention.Policy aggressive =
        new LedgerRetention.Policy(Duration.ZERO, Duration.ZERO, Duration.ofDays(1));

    new LedgerRetention(ledger, budgets, aggressive, clock).run();

    assertThat(budgets.usage(thisMonth).calls()).isOne();
    assertThat(budgets.usage(today).calls()).isOne();
    assertThat(budgets.usage(lastMonth)).isEqualTo(BudgetUsage.ZERO);
    // A charge in the kept window still counts against the cap.
    assertThat(budgets.tryCharge(thisMonth, 1, 1, new BudgetLimit(1, -1))).isFalse();
  }

  @Test
  void budgetCutoffIsTheEarlierOfAgeAndTheStartOfThisMonth() {
    Instant now = Instant.parse("2026-03-10T12:00:00Z");

    assertThat(LedgerRetention.cutoff(Kind.BUDGET_WINDOWS, now, Duration.ofDays(1)))
        .isEqualTo(Instant.parse("2026-03-01T00:00:00Z"));
    assertThat(LedgerRetention.cutoff(Kind.BUDGET_WINDOWS, now, Duration.ofDays(40)))
        .isEqualTo(Instant.parse("2026-01-29T12:00:00Z"));
    assertThat(LedgerRetention.cutoff(Kind.COMPLETED_RESULTS, now, Duration.ofDays(1)))
        .isEqualTo(Instant.parse("2026-03-09T12:00:00Z"));
  }

  @Test
  void zeroKeepsAKindForever() {
    completed(key("kept"));
    clock.advance(Duration.ofDays(3650));
    LedgerRetention.Policy keepAll =
        new LedgerRetention.Policy(Duration.ZERO, Duration.ZERO, Duration.ZERO);

    LedgerRetention.Report report = new LedgerRetention(ledger, budgets, keepAll, clock).run();

    assertThat(report.removed()).isEmpty();
    assertThat(report.total()).isZero();
    assertThat(ledger.claim(key("kept"), TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void aFailingKindIsReportedAndTheOthersStillRun() {
    ResultLedger broken =
        new ResultLedger() {
          @Override
          public Claim claim(LedgerKey key, Duration leaseTtl) {
            throw new UnsupportedOperationException();
          }

          @Override
          public LedgerEntry complete(LedgerKey key, LedgerEntry entry) {
            throw new UnsupportedOperationException();
          }

          @Override
          public void release(LedgerKey key, String token) {}

          @Override
          public int purgeCompletedBefore(Instant completedBefore) {
            throw new IllegalStateException("database unavailable");
          }
        };
    budgets.adjust(new BudgetKey("triage", "t1", Instant.parse("2020-01-01T00:00:00Z")), 1, 1, 1);

    LedgerRetention.Report report = new LedgerRetention(broken, budgets, POLICY, clock).run();

    assertThat(report.failed()).isTrue();
    assertThat(report.failures())
        .containsOnlyKeys(Kind.COMPLETED_RESULTS)
        .hasEntrySatisfying(
            Kind.COMPLETED_RESULTS, message -> assertThat(message).contains("unavailable"));
    // The default lease purge of a ledger without leases removes nothing; budgets still go.
    assertThat(report.removed())
        .isEqualTo(Map.of(Kind.EXPIRED_LEASES, 0, Kind.BUDGET_WINDOWS, 1));
  }

  @Test
  void withoutABudgetStoreOnlyTheLedgerIsPurged() {
    LedgerRetention.Report report = new LedgerRetention(ledger, null, POLICY, clock).run();

    assertThat(report.removed()).containsOnlyKeys(Kind.COMPLETED_RESULTS, Kind.EXPIRED_LEASES);
  }

  @Test
  void rejectsNegativeRetention() {
    assertThatThrownBy(
            () -> new LedgerRetention.Policy(Duration.ofDays(-1), Duration.ZERO, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("completedResults");
  }

  @Test
  void kindTagsAreLowerCase() {
    assertThat(Kind.COMPLETED_RESULTS.tag()).isEqualTo("completed_results");
    assertThat(Kind.BUDGET_WINDOWS.tag()).isEqualTo("budget_windows");
  }
}
