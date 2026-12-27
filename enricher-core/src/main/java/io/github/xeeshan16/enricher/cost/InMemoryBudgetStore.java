package io.github.xeeshan16.enricher.cost;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * {@link BudgetStore} in process memory. Counters are lost on restart and not shared between
 * instances, so N replicas together may spend up to N times a tenant's budget. Fine for tests, for
 * a single instance, or as a soft guard; use the PostgreSQL store for a hard cap.
 *
 * <p>Reservations are tracked, so several {@link TenantBudgets} sharing one store in the same
 * process (pipelines built by hand, tests) see each other's in-flight calls, and by default the
 * store tells them at once when one ends ({@link #releaseFeed}).
 */
public final class InMemoryBudgetStore implements BudgetStore {

  private record Reservation(BudgetKey key, long tokens, long costMicros, Instant expiresAt) {}

  private final Map<BudgetKey, BudgetUsage> usage = new ConcurrentHashMap<>();
  private final Map<UUID, Reservation> reservations = new ConcurrentHashMap<>();
  private final Clock clock;
  private final ReleaseListeners listeners;
  private final BudgetReleaseFeed feed;

  public InMemoryBudgetStore() {
    this(Clock.systemUTC());
  }

  /**
   * @param clock decides when reservations expire
   */
  public InMemoryBudgetStore(Clock clock) {
    this(clock, true);
  }

  /**
   * @param clock decides when reservations expire
   * @param publishReleases whether {@link #releaseFeed} tells subscribers when reservations end;
   *     without it they poll {@link #inFlight}, like instances on a store that sends no notices
   */
  public InMemoryBudgetStore(Clock clock, boolean publishReleases) {
    this.clock = Objects.requireNonNull(clock, "clock");
    this.listeners = publishReleases ? new ReleaseListeners() : null;
    this.feed =
        publishReleases
            ? new BudgetReleaseFeed() {
              @Override
              public String tokenOf(BudgetKey key) {
                return key.pipeline() + '\0' + key.tenant() + '\0' + key.periodStart();
              }

              @Override
              public Subscription subscribe(Listener listener) {
                return listeners.add(listener);
              }

              @Override
              public boolean live() {
                return true;
              }
            }
            : null;
  }

  @Override
  public boolean tryCharge(BudgetKey key, long tokens, long costMicros, BudgetLimit limit) {
    boolean[] charged = {false};
    usage.compute(
        key,
        (k, current) -> {
          BudgetUsage now = current == null ? BudgetUsage.ZERO : current;
          if (!limit.allows(now.tokens() + tokens, now.costMicros() + costMicros)) {
            return current;
          }
          charged[0] = true;
          return now.plus(tokens, costMicros, 1);
        });
    return charged[0];
  }

  @Override
  public boolean tryReserve(
      BudgetKey key, UUID id, long tokens, long costMicros, BudgetLimit limit, Duration ttl) {
    Objects.requireNonNull(id, "id");
    if (!tryCharge(key, tokens, costMicros, limit)) {
      return false;
    }
    reservations.put(id, new Reservation(key, tokens, costMicros, clock.instant().plus(ttl)));
    return true;
  }

  @Override
  public void settleReservation(BudgetKey key, UUID id, long tokens, long costMicros, long calls) {
    boolean ended = reservations.remove(id) != null;
    boolean adjusted = tokens != 0 || costMicros != 0 || calls != 0;
    if (adjusted) {
      adjust(key, tokens, costMicros, calls);
    }
    if (feed != null && (ended || adjusted)) {
      listeners.publish(feed.tokenOf(key));
    }
  }

  /** Tells subscribers at once, in process, when a reservation ends (unless turned off). */
  @Override
  public Optional<BudgetReleaseFeed> releaseFeed() {
    return Optional.ofNullable(feed);
  }

  @Override
  public Optional<BudgetUsage> inFlight(BudgetKey key) {
    Instant now = clock.instant();
    long tokens = 0;
    long cost = 0;
    long calls = 0;
    for (Reservation r : reservations.values()) {
      if (r.key().equals(key) && r.expiresAt().isAfter(now)) {
        tokens += r.tokens();
        cost += r.costMicros();
        calls++;
      }
    }
    return Optional.of(new BudgetUsage(tokens, cost, calls));
  }

  @Override
  public void adjust(BudgetKey key, long tokens, long costMicros, long calls) {
    usage.merge(
        key,
        BudgetUsage.ZERO.plus(tokens, costMicros, calls),
        (current, ignored) -> current.plus(tokens, costMicros, calls));
  }

  @Override
  public BudgetUsage usage(BudgetKey key) {
    return usage.getOrDefault(key, BudgetUsage.ZERO);
  }

  @Override
  public int purgeWindowsBefore(Instant periodStartBefore) {
    int[] removed = {0};
    usage
        .keySet()
        .removeIf(
            key -> {
              boolean old = key.periodStart().isBefore(periodStartBefore);
              if (old) {
                removed[0]++;
              }
              return old;
            });
    reservations.values().removeIf(r -> r.key().periodStart().isBefore(periodStartBefore));
    return removed[0];
  }
}
