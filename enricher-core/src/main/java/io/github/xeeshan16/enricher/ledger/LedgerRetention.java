package io.github.xeeshan16.enricher.ledger;

import io.github.xeeshan16.enricher.cost.BudgetPeriod;
import io.github.xeeshan16.enricher.cost.BudgetStore;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Removes what the result ledger and the budget store no longer need, so their tables stop growing
 * with every distinct input the pipelines ever saw.
 *
 * <p>Three kinds of rows go, each after its own age:
 *
 * <ul>
 *   <li><b>completed results</b>, by when they were stored. A purged answer is paid for again if
 *       the same input is processed later, so keep results at least as long as an input can still
 *       be replayed: the input topic's retention plus the longest a record can wait on the deferred
 *       topic.
 *   <li><b>expired leases</b> that were never completed or released (a worker died, or its
 *       release failed). They already let the next claim through; deleting them only frees space.
 *   <li><b>budget windows</b>, by when the window started. The cut-off never reaches a window that
 *       may still be current, whatever the configured age, because forgetting a current window's
 *       spend would let a tenant spend its cap twice.
 * </ul>
 *
 * <p>Each kind is purged on its own: a failure on one is reported and does not stop the others. A
 * run is safe to repeat and to run on several instances at once.
 */
public final class LedgerRetention {

  private static final Logger log = LoggerFactory.getLogger(LedgerRetention.class);

  /** What a run removes. */
  public enum Kind {
    COMPLETED_RESULTS,
    EXPIRED_LEASES,
    BUDGET_WINDOWS;

    /** Lower-case name for metric tags and logs, for example {@code completed_results}. */
    public String tag() {
      return name().toLowerCase(Locale.ROOT);
    }
  }

  /**
   * How long each kind is kept. {@link Duration#ZERO} keeps that kind forever.
   *
   * @param completedResults age of a stored answer, from when it was stored
   * @param expiredLeases time since a lease lapsed
   * @param budgetWindows age of a budget window, from its start
   */
  public record Policy(Duration completedResults, Duration expiredLeases, Duration budgetWindows) {

    public Policy {
      requireNotNegative(completedResults, "completedResults");
      requireNotNegative(expiredLeases, "expiredLeases");
      requireNotNegative(budgetWindows, "budgetWindows");
    }

    /** How long rows of {@code kind} are kept. */
    public Duration keep(Kind kind) {
      return switch (kind) {
        case COMPLETED_RESULTS -> completedResults;
        case EXPIRED_LEASES -> expiredLeases;
        case BUDGET_WINDOWS -> budgetWindows;
      };
    }

    private static void requireNotNegative(Duration value, String name) {
      Objects.requireNonNull(value, name);
      if (value.isNegative()) {
        throw new IllegalArgumentException(name + " must not be negative: " + value);
      }
    }
  }

  /**
   * What one run did.
   *
   * @param ranAt when the run started
   * @param took how long it took
   * @param removed rows removed per kind that was purged successfully
   * @param failures error message per kind whose purge failed
   */
  public record Report(
      Instant ranAt, Duration took, Map<Kind, Integer> removed, Map<Kind, String> failures) {

    public Report {
      Objects.requireNonNull(ranAt, "ranAt");
      Objects.requireNonNull(took, "took");
      removed = Collections.unmodifiableMap(copy(removed));
      failures = Collections.unmodifiableMap(copy(failures));
    }

    /** Rows removed by this run, over every kind. */
    public int total() {
      return removed.values().stream().mapToInt(Integer::intValue).sum();
    }

    /** Whether any kind failed. */
    public boolean failed() {
      return !failures.isEmpty();
    }

    private static <V> Map<Kind, V> copy(Map<Kind, V> map) {
      return map.isEmpty() ? new EnumMap<>(Kind.class) : new EnumMap<>(map);
    }
  }

  /** Receives the report of every run, for example to record metrics. */
  @FunctionalInterface
  public interface Listener {
    void onRun(Report report);
  }

  private final ResultLedger ledger;
  private final BudgetStore budgets;
  private final Policy policy;
  private final Clock clock;

  /**
   * @param ledger the result ledger to purge
   * @param budgets the budget store to purge, or {@code null} for none
   */
  public LedgerRetention(ResultLedger ledger, BudgetStore budgets, Policy policy, Clock clock) {
    this.ledger = Objects.requireNonNull(ledger, "ledger");
    this.budgets = budgets;
    this.policy = Objects.requireNonNull(policy, "policy");
    this.clock = Objects.requireNonNull(clock, "clock");
  }

  public Policy policy() {
    return policy;
  }

  /** Purges every kind the policy does not keep forever, and reports what happened. */
  public Report run() {
    Instant now = clock.instant();
    Map<Kind, Integer> removed = new EnumMap<>(Kind.class);
    Map<Kind, String> failures = new EnumMap<>(Kind.class);
    for (Kind kind : Kind.values()) {
      Duration keep = policy.keep(kind);
      if (keep.isZero() || (kind == Kind.BUDGET_WINDOWS && budgets == null)) {
        continue;
      }
      Instant cutoff = cutoff(kind, now, keep);
      try {
        removed.put(kind, purge(kind, cutoff));
      } catch (RuntimeException e) {
        failures.put(kind, e.toString());
        log.warn("cannot purge {} older than {}: {}", kind.tag(), cutoff, e.toString());
      }
    }
    Report report = new Report(now, Duration.between(now, clock.instant()), removed, failures);
    if (report.total() > 0) {
      log.info("ledger retention removed {} in {}", removed, report.took());
    } else {
      log.debug("ledger retention removed nothing");
    }
    return report;
  }

  private int purge(Kind kind, Instant cutoff) {
    return switch (kind) {
      case COMPLETED_RESULTS -> ledger.purgeCompletedBefore(cutoff);
      case EXPIRED_LEASES -> ledger.purgeExpiredLeasesBefore(cutoff);
      case BUDGET_WINDOWS -> budgets.purgeWindowsBefore(cutoff);
    };
  }

  /** The time before which rows of {@code kind} are removed by a run at {@code now}. */
  static Instant cutoff(Kind kind, Instant now, Duration keep) {
    Instant byAge = now.minus(keep);
    if (kind != Kind.BUDGET_WINDOWS) {
      return byAge;
    }
    // A monthly window starts at the latest on the first of this month and a daily one today, so
    // no window that started on or after the first of this month can be removed.
    Instant oldestCurrent = BudgetPeriod.MONTHLY.start(now);
    return byAge.isBefore(oldestCurrent) ? byAge : oldestCurrent;
  }
}
