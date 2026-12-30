package io.github.xeeshan16.enricher.ledger;

import java.time.Duration;
import java.time.Instant;

/**
 * Remembers which enrichments were already paid for, and stops two workers from paying for the same
 * one at the same time.
 *
 * <p>Protocol for one record:
 *
 * <ol>
 *   <li>{@link #claim}: returns a stored result ({@link Claim.Hit}), a lease ({@link
 *       Claim.Acquired}) or tells the caller that someone else holds the lease ({@link
 *       Claim.Busy}).
 *   <li>With a lease, call the provider. On a usable answer, {@link #complete}. On an unusable one,
 *       {@link #fail} to keep the failure for a while (opt-in), or {@link #release} so that a later
 *       attempt can claim the key at once. When the call itself failed, {@link #release}.
 * </ol>
 *
 * <p>A stored failure is answered with {@link Claim.Failure} until it expires; then the key can be
 * claimed again. A usable answer completed later replaces a stored failure.
 *
 * <p>Leases expire, so a worker that dies while holding one delays its key by at most the lease
 * time and never blocks it for good. {@link #complete} is idempotent and the first completed result
 * wins: a worker whose lease lapsed and who completes late gets the winning result back, so every
 * output for one key carries the same answer.
 *
 * <p>Implementations must be thread-safe and, for multi-instance deployments, shared between
 * instances (see the PostgreSQL implementation).
 */
public interface ResultLedger {

  /** Tries to claim {@code key} for {@code leaseTtl}. */
  Claim claim(LedgerKey key, Duration leaseTtl);

  /**
   * Stores the result for {@code key} unless one is already stored, and returns the stored result.
   * The caller should publish the returned entry, which may differ from {@code entry} when another
   * worker completed first.
   */
  LedgerEntry complete(LedgerKey key, LedgerEntry entry);

  /** Drops the lease identified by {@code token}, if it is still held. Never throws for a lapse. */
  void release(LedgerKey key, String token);

  /**
   * Replaces the lease identified by {@code token} with {@code failure}, kept for {@code ttl}:
   * until then, claims for {@code key} return {@link Claim.Failure} instead of a lease. Does
   * nothing when the lease is no longer held (another worker took over or completed the key).
   *
   * <p>Ledgers that do not store failures release the lease instead, which is what this default
   * does.
   */
  default void fail(LedgerKey key, String token, StoredFailure failure, Duration ttl) {
    release(key, token);
  }

  /** Deletes completed results older than {@code completedBefore}; returns how many. */
  int purgeCompletedBefore(Instant completedBefore);

  /**
   * Deletes leases that lapsed before {@code expiredBefore} and were never completed or released,
   * for example because the worker died or the release failed; returns how many. A lapsed lease
   * already lets the next claim through, so removing it changes nothing but the table size. Stored
   * failures (see {@link #fail}) that expired before {@code expiredBefore} are removed with them,
   * for the same reason. Ledgers that keep no leases return {@code 0}.
   */
  default int purgeExpiredLeasesBefore(Instant expiredBefore) {
    return 0;
  }
}
