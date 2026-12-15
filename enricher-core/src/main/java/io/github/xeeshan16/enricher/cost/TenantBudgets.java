package io.github.xeeshan16.enricher.cost;

import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Token and cost budgets per tenant and window, on a {@link BudgetStore}.
 *
 * <p>A call reserves its worst case (prompt estimate plus the output cap) priced with the {@link
 * PriceTable}; the reservation succeeds only if it fits under the tenant's caps, atomically in the
 * store. After the call the difference to the real usage is settled. Reserving the worst case means
 * a tenant close to its cap is stopped slightly early rather than overshooting, and concurrent
 * workers can never jointly overspend.
 *
 * <p><b>Contention is not exhaustion.</b> Worst-case reservations of calls still in flight count
 * against the cap until they settle, usually to far less. Without care, a tenant near its cap would
 * have records denied (and deferred until the window resets) only because this instance's own
 * in-flight calls hold room they will mostly give back. So when the store refuses a charge that
 * would fit once this instance's outstanding reservations were gone, {@link #reserve} waits for one
 * of them to settle or be refunded and tries again, for at most {@code contentionWait}. A charge
 * that does not fit even without them is denied at once. The store still decides every grant, so
 * the cap stays as hard as before; only the moment of giving up changes. Reservations held by other
 * instances are not visible here and are treated like spend.
 *
 * <p>A call whose answer later fails validation still costs money and stays charged; only a call
 * that produced no answer at all (a provider error, a timeout) is refunded.
 */
public final class TenantBudgets implements BudgetGuard {

  private static final Logger log = LoggerFactory.getLogger(TenantBudgets.class);

  private final BudgetStore store;
  private final PriceTable prices;
  private final BudgetPeriod period;
  private final BudgetLimit defaultLimit;
  private final Map<String, BudgetLimit> tenantLimits;
  private final Clock clock;
  private final Duration contentionWait;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition released = lock.newCondition();
  // Reservations granted by this instance and not yet settled or refunded, per window key.
  private final Map<BudgetKey, Outstanding> outstanding = new HashMap<>();
  // Bumped on every settle and refund, so a waiter cannot miss one that lands between its
  // refused charge and its wait.
  private long releases;

  private record Outstanding(long tokens, long costMicros, int calls) {
    Outstanding plus(long t, long c, int n) {
      return new Outstanding(tokens + t, costMicros + c, calls + n);
    }
  }

  /**
   * Budgets that deny as soon as a charge does not fit, without waiting for in-flight calls.
   *
   * @param defaultLimit caps for tenants without an entry in {@code tenantLimits}
   * @param tenantLimits caps per tenant id
   */
  public TenantBudgets(
      BudgetStore store,
      PriceTable prices,
      BudgetPeriod period,
      BudgetLimit defaultLimit,
      Map<String, BudgetLimit> tenantLimits,
      Clock clock) {
    this(store, prices, period, defaultLimit, tenantLimits, clock, Duration.ZERO);
  }

  /**
   * @param defaultLimit caps for tenants without an entry in {@code tenantLimits}
   * @param tenantLimits caps per tenant id
   * @param contentionWait longest time {@link #reserve} waits for this instance's in-flight
   *     reservations of the same tenant and window to settle when only they stand in the way;
   *     {@link Duration#ZERO} denies at once
   */
  public TenantBudgets(
      BudgetStore store,
      PriceTable prices,
      BudgetPeriod period,
      BudgetLimit defaultLimit,
      Map<String, BudgetLimit> tenantLimits,
      Clock clock,
      Duration contentionWait) {
    this.store = Objects.requireNonNull(store, "store");
    this.prices = Objects.requireNonNull(prices, "prices");
    this.period = Objects.requireNonNull(period, "period");
    this.defaultLimit = Objects.requireNonNull(defaultLimit, "defaultLimit");
    this.tenantLimits = Map.copyOf(tenantLimits);
    this.clock = Objects.requireNonNull(clock, "clock");
    this.contentionWait = Objects.requireNonNull(contentionWait, "contentionWait");
    if (contentionWait.isNegative()) {
      throw new IllegalArgumentException("contentionWait must not be negative: " + contentionWait);
    }
  }

  public BudgetPeriod period() {
    return period;
  }

  public BudgetLimit limitFor(String tenant) {
    return tenantLimits.getOrDefault(tenant, defaultLimit);
  }

  public Duration contentionWait() {
    return contentionWait;
  }

  /** Spend of {@code tenant} on {@code pipeline} in the current window. */
  public BudgetUsage usage(String pipeline, String tenant) {
    return store.usage(new BudgetKey(pipeline, tenant, period.start(clock.instant())));
  }

  /** Calls this instance has reserved for and not yet settled or refunded, over all windows. */
  public int inFlight() {
    lock.lock();
    try {
      return outstanding.values().stream().mapToInt(Outstanding::calls).sum();
    } finally {
      lock.unlock();
    }
  }

  @Override
  public BudgetDecision reserve(String pipeline, String tenant, String model, TokenUsage estimate) {
    BudgetLimit limit = limitFor(tenant);
    long tokens = estimate.totalTokens();
    long cost = prices.costMicros(model, estimate);
    long deadline = 0;
    boolean waited = false;
    while (true) {
      long seen = releasesSeen();
      Instant now = clock.instant();
      BudgetKey key = new BudgetKey(pipeline, tenant, period.start(now));
      if (store.tryCharge(key, tokens, cost, limit)) {
        track(key, tokens, cost, 1);
        if (waited) {
          log.debug(
              "pipeline={} tenant={} granted after waiting for in-flight calls", pipeline, tenant);
        }
        return new BudgetDecision.Granted(key, model, tokens, cost);
      }
      BudgetUsage used = store.usage(key);
      if (contentionWait.isZero() || !fitsWithoutOwnInFlight(key, used, limit, tokens, cost)) {
        return new BudgetDecision.Denied(key, used, limit, period.next(now));
      }
      if (!waited) {
        waited = true;
        deadline = System.nanoTime() + contentionWait.toNanos();
        log.debug(
            "pipeline={} tenant={} budget held by in-flight calls; waiting up to {}",
            pipeline,
            tenant,
            contentionWait);
      }
      if (!awaitRelease(seen, deadline)) {
        log.debug(
            "pipeline={} tenant={} in-flight calls did not free the budget within {}",
            pipeline,
            tenant,
            contentionWait);
        return new BudgetDecision.Denied(key, store.usage(key), limit, period.next(now));
      }
    }
  }

  @Override
  public void settle(BudgetDecision.Granted grant, TokenUsage actual) {
    try {
      long tokens = actual.totalTokens() - grant.tokens();
      long cost = prices.costMicros(grant.model(), actual) - grant.costMicros();
      if (tokens != 0 || cost != 0) {
        store.adjust(grant.key(), tokens, cost, 0);
      }
    } finally {
      release(grant);
    }
  }

  @Override
  public void refund(BudgetDecision.Granted grant) {
    try {
      store.adjust(grant.key(), -grant.tokens(), -grant.costMicros(), -1);
    } finally {
      release(grant);
    }
  }

  /**
   * Whether the charge would fit if this instance's outstanding reservations of {@code key} had all
   * settled to nothing, and there are some to wait for.
   */
  private boolean fitsWithoutOwnInFlight(
      BudgetKey key, BudgetUsage used, BudgetLimit limit, long tokens, long cost) {
    lock.lock();
    try {
      Outstanding mine = outstanding.get(key);
      if (mine == null || mine.calls() <= 0) {
        return false;
      }
      return limit.allows(
          Math.max(0, used.tokens() - mine.tokens()) + tokens,
          Math.max(0, used.costMicros() - mine.costMicros()) + cost);
    } finally {
      lock.unlock();
    }
  }

  private long releasesSeen() {
    lock.lock();
    try {
      return releases;
    } finally {
      lock.unlock();
    }
  }

  /** Waits until a reservation is released after {@code seen}; false once the deadline passed. */
  private boolean awaitRelease(long seen, long deadline) {
    lock.lock();
    try {
      while (releases == seen) {
        long left = deadline - System.nanoTime();
        if (left <= 0) {
          return false;
        }
        released.awaitNanos(left);
      }
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    } finally {
      lock.unlock();
    }
  }

  private void track(BudgetKey key, long tokens, long cost, int calls) {
    lock.lock();
    try {
      Outstanding next =
          outstanding.getOrDefault(key, new Outstanding(0, 0, 0)).plus(tokens, cost, calls);
      if (next.calls() <= 0) {
        outstanding.remove(key);
      } else {
        outstanding.put(key, next);
      }
    } finally {
      lock.unlock();
    }
  }

  private void release(BudgetDecision.Granted grant) {
    lock.lock();
    try {
      track(grant.key(), -grant.tokens(), -grant.costMicros(), -1);
      releases++;
      released.signalAll();
    } finally {
      lock.unlock();
    }
  }
}
