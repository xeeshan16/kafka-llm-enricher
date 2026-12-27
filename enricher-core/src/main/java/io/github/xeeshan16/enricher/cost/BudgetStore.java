package io.github.xeeshan16.enricher.cost;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

/**
 * Where budget counters live. {@link InMemoryBudgetStore} counts per process; the PostgreSQL store
 * in {@code enricher-ledger-postgres} shares counters between every instance.
 *
 * <p>Implementations must make {@link #tryCharge} atomic: two workers charging the same key at the
 * same time must never both succeed when only one fits.
 *
 * <p><b>Reservations.</b> A store shared by several instances can also record which charges are
 * worst-case reservations of calls still in flight ({@link #tryReserve}, {@link
 * #settleReservation}, {@link #inFlight}). That lets every instance tell a tenant whose budget is
 * held by in-flight calls, which will mostly give it back, from one that has really spent it. The
 * reservation methods have defaults that track nothing, so a store that only implements the charge
 * methods keeps working: callers then see only their own in-flight calls. What a store reports as
 * in flight only decides whether a caller waits; every grant is still decided by the atomic charge,
 * so a wrong or stale answer can never push spend over a cap.
 */
public interface BudgetStore {

  /**
   * Adds {@code tokens}, {@code costMicros} and one call to {@code key} if the result stays within
   * {@code limit}.
   *
   * @return whether the charge was applied
   */
  boolean tryCharge(BudgetKey key, long tokens, long costMicros, BudgetLimit limit);

  /**
   * Adds the given deltas unconditionally (they may be negative, to settle an over-estimate or
   * refund a call that never happened). Counters never go below zero.
   */
  void adjust(BudgetKey key, long tokens, long costMicros, long calls);

  /**
   * Charges like {@link #tryCharge} and, when it succeeds, records the charge as reservation {@code
   * id}, in flight until {@link #settleReservation} ends it or {@code ttl} passes. A reservation
   * whose ttl passed (its worker died, say) no longer counts as in flight; its charge stays and
   * counts as spend.
   *
   * <p>The default only charges and records nothing.
   *
   * @return whether the charge was applied
   */
  default boolean tryReserve(
      BudgetKey key, UUID id, long tokens, long costMicros, BudgetLimit limit, Duration ttl) {
    return tryCharge(key, tokens, costMicros, limit);
  }

  /**
   * Ends reservation {@code id} of {@code key} and applies the given deltas like {@link #adjust},
   * in one step where the store can. Ending a reservation that is unknown or already expired only
   * applies the deltas.
   *
   * <p>The default only adjusts, and skips the call when every delta is zero.
   */
  default void settleReservation(BudgetKey key, UUID id, long tokens, long costMicros, long calls) {
    if (tokens != 0 || costMicros != 0 || calls != 0) {
      adjust(key, tokens, costMicros, calls);
    }
  }

  /**
   * The reservations of {@code key} still in flight, summed over every instance that shares this
   * store, as tokens, micro-USD and number of calls; empty when the store does not track
   * reservations. Expired reservations are not included.
   */
  default Optional<BudgetUsage> inFlight(BudgetKey key) {
    return Optional.empty();
  }

  /**
   * Notices of reservations ended by other instances sharing this store, so a waiting caller need
   * not poll {@link #inFlight}; empty when the store sends none (the default), and then callers
   * poll.
   */
  default Optional<BudgetReleaseFeed> releaseFeed() {
    return Optional.empty();
  }

  /** Current counters of {@code key}; {@link BudgetUsage#ZERO} when nothing was charged. */
  BudgetUsage usage(BudgetKey key);

  /**
   * Deletes the counters of every window that started before {@code periodStartBefore}, and any
   * reservations recorded against them; returns how many windows. Callers must not pass a time
   * after the start of a window that is still current, or its spend is forgotten and the tenant can
   * spend its cap again.
   */
  default int purgeWindowsBefore(Instant periodStartBefore) {
    return 0;
  }
}
