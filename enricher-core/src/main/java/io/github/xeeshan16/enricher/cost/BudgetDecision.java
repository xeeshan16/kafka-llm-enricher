package io.github.xeeshan16.enricher.cost;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** The answer to a budget reservation. */
public sealed interface BudgetDecision {

  /**
   * How long the reservation waited for in-flight calls to settle before this answer; {@link
   * Duration#ZERO} when it was answered at once.
   */
  Duration waited();

  /**
   * The estimate was charged; settle it with the real usage once the call returns, or refund it if
   * the call never happened.
   *
   * @param model the model the reservation was priced for
   * @param tokens tokens reserved
   * @param costMicros micro-USD reserved
   * @param reservation identifies the reservation in the {@link BudgetStore}; {@code null} for a
   *     grant that was not recorded as one
   * @param waited how long the grant waited for in-flight calls
   */
  record Granted(
      BudgetKey key, String model, long tokens, long costMicros, UUID reservation, Duration waited)
      implements BudgetDecision {

    public Granted {
      Objects.requireNonNull(waited, "waited");
    }

    /** A grant answered at once. */
    public Granted(BudgetKey key, String model, long tokens, long costMicros, UUID reservation) {
      this(key, model, tokens, costMicros, reservation, Duration.ZERO);
    }

    /** A grant that was not recorded as a reservation in the store. */
    public Granted(BudgetKey key, String model, long tokens, long costMicros) {
      this(key, model, tokens, costMicros, null, Duration.ZERO);
    }
  }

  /**
   * The estimate does not fit.
   *
   * @param usage spend so far in the window
   * @param limit the tenant's caps
   * @param resetsAt when the window ends and the budget starts again
   * @param waited how long the reservation waited for in-flight calls before giving up
   */
  record Denied(
      BudgetKey key, BudgetUsage usage, BudgetLimit limit, Instant resetsAt, Duration waited)
      implements BudgetDecision {

    public Denied {
      Objects.requireNonNull(waited, "waited");
    }

    /** A denial answered at once. */
    public Denied(BudgetKey key, BudgetUsage usage, BudgetLimit limit, Instant resetsAt) {
      this(key, usage, limit, resetsAt, Duration.ZERO);
    }

    /** A short explanation for logs and failure headers. */
    public String detail() {
      return "tenant '"
          + key.tenant()
          + "' is over its budget for the window starting "
          + key.periodStart()
          + " (used "
          + usage.tokens()
          + " tokens / "
          + PriceTable.toUsd(usage.costMicros()).toPlainString()
          + " USD; caps "
          + (limit.maxTokens() < 0 ? "none" : Long.toString(limit.maxTokens()))
          + " tokens / "
          + (limit.maxCostMicros() < 0
              ? "none"
              : PriceTable.toUsd(limit.maxCostMicros()).toPlainString() + " USD")
          + "); resets at "
          + resetsAt;
    }
  }
}
