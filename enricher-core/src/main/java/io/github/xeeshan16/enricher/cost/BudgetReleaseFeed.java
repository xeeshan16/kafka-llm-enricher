package io.github.xeeshan16.enricher.cost;

/**
 * Tells an instance when reservations end on other instances that share its {@link BudgetStore}, so
 * {@link TenantBudgets} can wake a record waiting for them at once instead of polling the store.
 *
 * <p>A notice is a hint, never a grant: it may arrive late, be lost (while the feed reconnects, for
 * example) or arrive for a release that freed nothing, and a reservation that expires sends none.
 * So callers keep a slow poll as a safety net, poll as before while {@link #live} is false, and
 * still decide every grant through the store's atomic charge.
 */
public interface BudgetReleaseFeed {

  /** Receives notices; runs on the feed's thread, so it must be fast and must not block. */
  @FunctionalInterface
  interface Listener {
    /**
     * Reservations of the key that {@link #tokenOf} maps to {@code token} ended; {@code null} when
     * any key may have changed (after a reconnect, when notices may have been missed).
     */
    void released(String token);
  }

  /** Stops a listener's notices. */
  @FunctionalInterface
  interface Subscription extends AutoCloseable {
    @Override
    void close();
  }

  /**
   * The token releases of {@code key} are reported under. Equal keys give equal tokens on every
   * instance; different keys may rarely share one, which only costs a needless wake-up.
   */
  String tokenOf(BudgetKey key);

  /** Delivers notices to {@code listener} until the subscription is closed. */
  Subscription subscribe(Listener listener);

  /** Whether notices are being received right now; while false, callers should poll. */
  boolean live();
}
