package io.github.xeeshan16.enricher.ledger;

import java.time.Instant;
import java.util.Objects;

/**
 * Result of {@link ResultLedger#claim}. Ledgers that do not store failures never return {@link
 * Failure}.
 */
public sealed interface Claim {

  /** The enrichment was already paid for; use it instead of calling the provider. */
  record Hit(LedgerEntry entry) implements Claim {
    public Hit {
      Objects.requireNonNull(entry, "entry");
    }
  }

  /**
   * The caller holds the lease and should call the provider, then {@link ResultLedger#complete} or
   * {@link ResultLedger#release}.
   *
   * @param token identifies this lease; pass it to {@link ResultLedger#release}
   */
  record Acquired(String token) implements Claim {
    public Acquired {
      Objects.requireNonNull(token, "token");
    }
  }

  /**
   * Another worker holds a live lease for the same key and may be calling the provider right now.
   *
   * @param holder the lease owner, for diagnostics
   * @param leaseExpiresAt when the lease lapses and the key can be claimed again
   */
  record Busy(String holder, Instant leaseExpiresAt) implements Claim {}

  /**
   * The model was already paid for this key and its answer was unusable; the failure is kept until
   * {@code retryAfter} (see {@link ResultLedger#fail}). Use it instead of calling the provider.
   *
   * @param failure what was wrong with the stored answer, and what it cost
   * @param retryAfter when the key can be claimed and paid for again
   */
  record Failure(StoredFailure failure, Instant retryAfter) implements Claim {
    public Failure {
      Objects.requireNonNull(failure, "failure");
      Objects.requireNonNull(retryAfter, "retryAfter");
    }
  }
}
