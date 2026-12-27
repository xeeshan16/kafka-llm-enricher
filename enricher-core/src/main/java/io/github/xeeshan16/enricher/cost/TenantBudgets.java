package io.github.xeeshan16.enricher.cost;

import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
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
 * the cap stays as hard as before; only the moment of giving up changes.
 *
 * <p><b>Other instances.</b> Every grant is recorded in the store as a reservation that expires
 * after {@code reservationTtl}. When the store tracks reservations ({@link BudgetStore#inFlight} is
 * not empty, as on PostgreSQL), the in-flight calls of every instance sharing it count as
 * contention, not only this one's. This instance hears of its own releases at once. Those of other
 * instances arrive as notices when the store has a live {@link BudgetStore#releaseFeed} (LISTEN and
 * NOTIFY on PostgreSQL), and the waiter then asks the store again only every {@value
 * #FEED_SAFETY_POLL_MILLIS} ms in case a notice is lost; without one it asks with a backoff from
 * {@value #MIN_POLL_MILLIS} ms to {@value #MAX_POLL_MILLIS} ms, only while their calls are what
 * stands in the way. A reservation whose ttl passed (its worker died) counts as spend, so a dead
 * worker never makes anyone wait. With a store that does not track reservations, only this
 * instance's in-flight calls are known and those of other instances are treated like spend.
 *
 * <p>A call whose answer later fails validation still costs money and stays charged; only a call
 * that produced no answer at all (a provider error, a timeout) is refunded.
 */
public final class TenantBudgets implements BudgetGuard {

  private static final Logger log = LoggerFactory.getLogger(TenantBudgets.class);

  /** How long a reservation counts as in flight unless set: the default ledger lease. */
  public static final Duration DEFAULT_RESERVATION_TTL = Duration.ofMinutes(4);

  static final long MIN_POLL_MILLIS = 20;
  static final long MAX_POLL_MILLIS = 250;

  /**
   * How often a record waiting on other instances' calls still asks the store while the release
   * feed is live: notices wake it at once, this only catches a lost notice or an expired
   * reservation.
   */
  static final long FEED_SAFETY_POLL_MILLIS = 1000;

  private final BudgetStore store;
  private final PriceTable prices;
  private final BudgetPeriod period;
  private final BudgetLimit defaultLimit;
  private final Map<String, BudgetLimit> tenantLimits;
  private final Clock clock;
  private final Duration contentionWait;
  private final Duration reservationTtl;

  private final ReentrantLock lock = new ReentrantLock();
  private final Condition released = lock.newCondition();
  // Reservations granted by this instance and not yet settled or refunded, per window key.
  private final Map<BudgetKey, Outstanding> outstanding = new HashMap<>();
  // Bumped on every settle and refund, so a waiter cannot miss one that lands between its refused
  // charge and its wait.
  private long releases;
  // Bumped on every notice from the store's release feed for a key someone here waits on. Only
  // waiters held up by other instances' calls wake for these: those held up only by this
  // instance's calls hear of every release they care about through releases, and the notice of
  // one of our own releases (sent too) would only make them ask the store again for nothing.
  private long notices;
  // Feed tokens of the keys records wait on, with how many records wait on each.
  private final Map<String, Integer> watching = new HashMap<>();
  private final BudgetReleaseFeed feed;
  private BudgetReleaseFeed.Subscription subscription; // guarded by lock; null until first wait

  private record Outstanding(long tokens, long costMicros, int calls) {
    Outstanding plus(long t, long c, int n) {
      return new Outstanding(tokens + t, costMicros + c, calls + n);
    }
  }

  /** Why a refused charge is worth waiting for: whose in-flight calls stand in the way. */
  private enum Holders {
    ONLY_MINE,
    OTHERS_TOO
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
   * @param contentionWait longest time {@link #reserve} waits for in-flight reservations of the
   *     same tenant and window to settle when only they stand in the way; {@link Duration#ZERO}
   *     denies at once
   */
  public TenantBudgets(
      BudgetStore store,
      PriceTable prices,
      BudgetPeriod period,
      BudgetLimit defaultLimit,
      Map<String, BudgetLimit> tenantLimits,
      Clock clock,
      Duration contentionWait) {
    this(
        store,
        prices,
        period,
        defaultLimit,
        tenantLimits,
        clock,
        contentionWait,
        DEFAULT_RESERVATION_TTL);
  }

  /**
   * @param defaultLimit caps for tenants without an entry in {@code tenantLimits}
   * @param tenantLimits caps per tenant id
   * @param contentionWait longest time {@link #reserve} waits for in-flight reservations of the
   *     same tenant and window to settle when only they stand in the way; {@link Duration#ZERO}
   *     denies at once
   * @param reservationTtl how long a grant counts as in flight for other instances if it is never
   *     settled or refunded; keep it at least as long as the longest call, the ledger lease is a
   *     good value
   */
  public TenantBudgets(
      BudgetStore store,
      PriceTable prices,
      BudgetPeriod period,
      BudgetLimit defaultLimit,
      Map<String, BudgetLimit> tenantLimits,
      Clock clock,
      Duration contentionWait,
      Duration reservationTtl) {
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
    this.reservationTtl = Objects.requireNonNull(reservationTtl, "reservationTtl");
    if (reservationTtl.isNegative() || reservationTtl.isZero()) {
      throw new IllegalArgumentException("reservationTtl must be positive: " + reservationTtl);
    }
    this.feed = contentionWait.isZero() ? null : store.releaseFeed().orElse(null);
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

  public Duration reservationTtl() {
    return reservationTtl;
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
    UUID id = UUID.randomUUID();
    long waitStart = 0;
    long deadline = 0;
    long pollMillis = MIN_POLL_MILLIS;
    boolean waited = false;
    String watched = null;
    try {
      while (true) {
        Seen seen = releasesSeen();
        Instant now = clock.instant();
        BudgetKey key = new BudgetKey(pipeline, tenant, period.start(now));
        if (store.tryReserve(key, id, tokens, cost, limit, reservationTtl)) {
          track(key, tokens, cost, 1);
          if (waited) {
            log.debug(
                "pipeline={} tenant={} granted after waiting for in-flight calls",
                pipeline,
                tenant);
          }
          return new BudgetDecision.Granted(
              key, model, tokens, cost, id, waitedSince(waited, waitStart));
        }
        BudgetUsage used = store.usage(key);
        Holders holders =
            contentionWait.isZero() ? null : fitsWithoutInFlight(key, used, limit, tokens, cost);
        if (holders == null) {
          return new BudgetDecision.Denied(
              key, used, limit, period.next(now), waitedSince(waited, waitStart));
        }
        if (!waited) {
          waited = true;
          waitStart = System.nanoTime();
          deadline = waitStart + contentionWait.toNanos();
          log.debug(
              "pipeline={} tenant={} budget held by in-flight calls ({}); waiting up to {}",
              pipeline,
              tenant,
              holders,
              contentionWait);
          watched = watch(key);
          if (watched != null) {
            // A release between the refused charge and watch() sent a notice nobody heard; ask
            // once more now that notices for this key wake us.
            continue;
          }
        }
        // Our own releases wake us. Other instances' arrive as notices while the store's feed is
        // live; otherwise, or if a notice is lost, only asking the store again shows them.
        long poll;
        if (holders == Holders.ONLY_MINE) {
          poll = 0;
        } else if (feedLive()) {
          poll = FEED_SAFETY_POLL_MILLIS;
        } else {
          poll = pollMillis;
        }
        if (!awaitRelease(seen, holders == Holders.OTHERS_TOO, deadline, poll)) {
          log.debug(
              "pipeline={} tenant={} in-flight calls did not free the budget within {}",
              pipeline,
              tenant,
              contentionWait);
          return new BudgetDecision.Denied(
              key, store.usage(key), limit, period.next(now), waitedSince(waited, waitStart));
        }
        if (poll == pollMillis) {
          pollMillis = Math.min(MAX_POLL_MILLIS, pollMillis * 2);
        }
      }
    } finally {
      if (watched != null) {
        unwatch(watched);
      }
    }
  }

  @Override
  public void settle(BudgetDecision.Granted grant, TokenUsage actual) {
    try {
      long tokens = actual.totalTokens() - grant.tokens();
      long cost = prices.costMicros(grant.model(), actual) - grant.costMicros();
      if (grant.reservation() != null) {
        store.settleReservation(grant.key(), grant.reservation(), tokens, cost, 0);
      } else if (tokens != 0 || cost != 0) {
        store.adjust(grant.key(), tokens, cost, 0);
      }
    } finally {
      release(grant);
    }
  }

  @Override
  public void refund(BudgetDecision.Granted grant) {
    try {
      if (grant.reservation() != null) {
        store.settleReservation(
            grant.key(), grant.reservation(), -grant.tokens(), -grant.costMicros(), -1);
      } else {
        store.adjust(grant.key(), -grant.tokens(), -grant.costMicros(), -1);
      }
    } finally {
      release(grant);
    }
  }

  /**
   * Whether the charge would fit if the in-flight reservations of {@code key} had all settled to
   * nothing, and whose they are; {@code null} when it would not fit or nothing is in flight. Uses
   * the store's view of every instance when it has one, otherwise only this instance's.
   */
  private Holders fitsWithoutInFlight(
      BudgetKey key, BudgetUsage used, BudgetLimit limit, long tokens, long cost) {
    Optional<BudgetUsage> shared = store.inFlight(key);
    Outstanding mine;
    lock.lock();
    try {
      mine = outstanding.getOrDefault(key, new Outstanding(0, 0, 0));
    } finally {
      lock.unlock();
    }
    long heldTokens;
    long heldCost;
    long heldCalls;
    boolean others;
    if (shared.isPresent()) {
      heldTokens = shared.get().tokens();
      heldCost = shared.get().costMicros();
      heldCalls = shared.get().calls();
      others = heldCalls > mine.calls();
    } else {
      heldTokens = mine.tokens();
      heldCost = mine.costMicros();
      heldCalls = mine.calls();
      others = false;
    }
    if (heldCalls <= 0) {
      return null;
    }
    boolean fits =
        limit.allows(
            Math.max(0, used.tokens() - heldTokens) + tokens,
            Math.max(0, used.costMicros() - heldCost) + cost);
    if (!fits) {
      return null;
    }
    return others ? Holders.OTHERS_TOO : Holders.ONLY_MINE;
  }

  private static Duration waitedSince(boolean waited, long waitStart) {
    return waited ? Duration.ofNanos(Math.max(0, System.nanoTime() - waitStart)) : Duration.ZERO;
  }

  /**
   * Starts listening for releases of {@code key} from other instances; returns the token to pass to
   * {@link #unwatch}, or {@code null} when the store has no release feed.
   */
  private String watch(BudgetKey key) {
    if (feed == null) {
      return null;
    }
    String token = feed.tokenOf(key);
    lock.lock();
    try {
      if (subscription == null) {
        // Subscribed on the first wait, so instances whose records never wait open nothing.
        subscription = feed.subscribe(this::onRelease);
      }
      watching.merge(token, 1, Integer::sum);
    } finally {
      lock.unlock();
    }
    return token;
  }

  private void unwatch(String token) {
    lock.lock();
    try {
      watching.computeIfPresent(token, (t, n) -> n > 1 ? n - 1 : null);
    } finally {
      lock.unlock();
    }
  }

  private boolean feedLive() {
    return feed != null && feed.live();
  }

  /** A notice from the feed: wakes the waiters if any of them waits on {@code token}'s key. */
  private void onRelease(String token) {
    lock.lock();
    try {
      if (token == null ? !watching.isEmpty() : watching.containsKey(token)) {
        notices++;
        released.signalAll();
      }
    } finally {
      lock.unlock();
    }
  }

  /** What a waiter has seen of {@code releases} and {@code notices}. */
  private record Seen(long releases, long notices) {}

  private Seen releasesSeen() {
    lock.lock();
    try {
      return new Seen(releases, notices);
    } finally {
      lock.unlock();
    }
  }

  /**
   * Waits until this instance releases a reservation after {@code seen} or, with {@code othersToo},
   * until a notice of another instance's release arrives; or for at most {@code pollMillis} when
   * that is positive. False once the deadline passed.
   */
  private boolean awaitRelease(Seen seen, boolean othersToo, long deadline, long pollMillis) {
    lock.lock();
    try {
      long pollUntil = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(pollMillis);
      while (releases == seen.releases() && (!othersToo || notices == seen.notices())) {
        long now = System.nanoTime();
        long left = deadline - now;
        if (left <= 0) {
          return false;
        }
        if (pollMillis > 0) {
          long untilPoll = pollUntil - now;
          if (untilPoll <= 0) {
            return true;
          }
          left = Math.min(left, untilPoll);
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
