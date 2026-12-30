package io.github.xeeshan16.enricher.ledger;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * A {@link ResultLedger} in process memory.
 *
 * <p>It protects against duplicate paid calls within one JVM (container retries, re-deliveries
 * after a local rebalance) but not across instances or restarts. Use the PostgreSQL ledger for
 * that. Results are kept until purged; stored failures until they expire or are purged.
 */
public final class InMemoryResultLedger implements ResultLedger {

  private final Clock clock;
  private final String owner;
  private final Map<LedgerKey, Slot> slots = new HashMap<>();

  public InMemoryResultLedger() {
    this(Clock.systemUTC(), "local");
  }

  public InMemoryResultLedger(Clock clock, String owner) {
    this.clock = Objects.requireNonNull(clock, "clock");
    this.owner = Objects.requireNonNull(owner, "owner");
  }

  /**
   * One key: a lease ({@code token} and {@code leaseExpiresAt}), a completed result ({@code entry})
   * or a stored failure ({@code failure} until {@code failureExpiresAt}).
   */
  private record Slot(
      String token,
      Instant leaseExpiresAt,
      LedgerEntry entry,
      Instant completedAt,
      long hits,
      StoredFailure failure,
      Instant failureExpiresAt) {

    static Slot lease(String token, Instant expiresAt) {
      return new Slot(token, expiresAt, null, null, 0, null, null);
    }

    static Slot completed(LedgerEntry entry, Instant completedAt, long hits) {
      return new Slot(null, null, entry, completedAt, hits, null, null);
    }

    static Slot failed(StoredFailure failure, Instant expiresAt, long hits) {
      return new Slot(null, null, null, null, hits, failure, expiresAt);
    }

    boolean isLease() {
      return entry == null && failure == null;
    }
  }

  @Override
  public synchronized Claim claim(LedgerKey key, Duration leaseTtl) {
    Instant now = clock.instant();
    Slot slot = slots.get(key);
    if (slot != null && slot.entry() != null) {
      slots.put(
          key, Slot.completed(slot.entry(), slot.completedAt(), Math.addExact(slot.hits(), 1)));
      return new Claim.Hit(slot.entry());
    }
    if (slot != null && slot.failure() != null && slot.failureExpiresAt().isAfter(now)) {
      slots.put(
          key, Slot.failed(slot.failure(), slot.failureExpiresAt(), Math.addExact(slot.hits(), 1)));
      return new Claim.Failure(slot.failure(), slot.failureExpiresAt());
    }
    if (slot != null && slot.isLease() && slot.leaseExpiresAt().isAfter(now)) {
      return new Claim.Busy(owner, slot.leaseExpiresAt());
    }
    String token = UUID.randomUUID().toString();
    slots.put(key, Slot.lease(token, now.plus(leaseTtl)));
    return new Claim.Acquired(token);
  }

  @Override
  public synchronized LedgerEntry complete(LedgerKey key, LedgerEntry entry) {
    Objects.requireNonNull(entry, "entry");
    Slot slot = slots.get(key);
    if (slot != null && slot.entry() != null) {
      return slot.entry();
    }
    slots.put(key, Slot.completed(entry, clock.instant(), 0));
    return entry;
  }

  @Override
  public synchronized void fail(LedgerKey key, String token, StoredFailure failure, Duration ttl) {
    Objects.requireNonNull(failure, "failure");
    Slot slot = slots.get(key);
    if (slot != null && slot.isLease() && Objects.equals(slot.token(), token)) {
      slots.put(key, Slot.failed(failure, clock.instant().plus(ttl), 0));
    }
  }

  @Override
  public synchronized void release(LedgerKey key, String token) {
    Slot slot = slots.get(key);
    if (slot != null && slot.isLease() && Objects.equals(slot.token(), token)) {
      slots.remove(key);
    }
  }

  @Override
  public synchronized int purgeCompletedBefore(Instant completedBefore) {
    int before = slots.size();
    slots
        .values()
        .removeIf(s -> s.completedAt() != null && s.completedAt().isBefore(completedBefore));
    return before - slots.size();
  }

  @Override
  public synchronized int purgeExpiredLeasesBefore(Instant expiredBefore) {
    int before = slots.size();
    slots
        .values()
        .removeIf(
            s ->
                (s.isLease()
                        && s.leaseExpiresAt() != null
                        && s.leaseExpiresAt().isBefore(expiredBefore))
                    || (s.failure() != null && s.failureExpiresAt().isBefore(expiredBefore)));
    return before - slots.size();
  }

  /**
   * How many claims were answered from a stored result or a stored failure for {@code key}; for
   * tests.
   */
  public synchronized long hits(LedgerKey key) {
    Slot slot = slots.get(key);
    return slot == null ? 0 : slot.hits();
  }
}
