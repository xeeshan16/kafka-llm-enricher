package io.github.xeeshan16.enricher.ledger;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.xeeshan16.enricher.MutableClock;
import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

class InMemoryResultLedgerTest {

  private static final LedgerKey KEY = new LedgerKey("triage", "v1", "fake-1", "sha256:aa");
  private static final LedgerEntry ENTRY =
      new LedgerEntry("{\"label\":\"refund\"}", "fake-1", new TokenUsage(10, 3));
  private static final Duration TTL = Duration.ofSeconds(30);

  private final MutableClock clock = new MutableClock(Instant.parse("2026-10-22T10:00:00Z"));
  private final InMemoryResultLedger ledger = new InMemoryResultLedger(clock, "test");

  @Test
  void firstClaimAcquiresSecondIsBusyUntilCompleted() {
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(ledger.claim(KEY, TTL))
        .isInstanceOfSatisfying(
            Claim.Busy.class,
            busy -> assertThat(busy.leaseExpiresAt()).isEqualTo(clock.instant().plus(TTL)));

    assertThat(ledger.complete(KEY, ENTRY)).isEqualTo(ENTRY);

    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Hit(ENTRY));
    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Hit(ENTRY));
    assertThat(ledger.hits(KEY)).isEqualTo(2);
  }

  @Test
  void expiredLeaseCanBeTakenOver() {
    ledger.claim(KEY, TTL);
    clock.advance(TTL);

    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void firstCompletedResultWins() {
    LedgerEntry late = new LedgerEntry("{\"label\":\"other\"}", "fake-1", new TokenUsage(9, 2));
    ledger.claim(KEY, TTL);
    clock.advance(TTL.plusSeconds(1));
    ledger.claim(KEY, TTL);

    assertThat(ledger.complete(KEY, ENTRY)).isEqualTo(ENTRY);
    assertThat(ledger.complete(KEY, late)).isEqualTo(ENTRY);
  }

  @Test
  void releaseOnlyDropsTheMatchingLease() {
    Claim.Acquired first = (Claim.Acquired) ledger.claim(KEY, TTL);
    ledger.release(KEY, "someone-else");
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Busy.class);

    ledger.release(KEY, first.token());
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void releaseNeverDropsACompletedResult() {
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(KEY, TTL);
    ledger.complete(KEY, ENTRY);
    ledger.release(KEY, acquired.token());

    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void purgeRemovesOldCompletedResultsOnly() {
    LedgerKey other = new LedgerKey("triage", "v1", "fake-1", "sha256:bb");
    ledger.claim(KEY, TTL);
    ledger.complete(KEY, ENTRY);
    ledger.claim(other, TTL);
    clock.advance(Duration.ofDays(8));

    assertThat(ledger.purgeCompletedBefore(clock.instant().minus(Duration.ofDays(7)))).isOne();
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void concurrentClaimsGrantExactlyOneLease() throws Exception {
    int threads = 16;
    ExecutorService pool = Executors.newFixedThreadPool(threads);
    try {
      List<Callable<Claim>> tasks = new ArrayList<>();
      for (int i = 0; i < threads; i++) {
        tasks.add(() -> ledger.claim(KEY, TTL));
      }
      long acquired = 0;
      for (Future<Claim> f : pool.invokeAll(tasks)) {
        if (f.get() instanceof Claim.Acquired) {
          acquired++;
        }
      }
      assertThat(acquired).isOne();
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void noopLedgerAlwaysGrants() {
    NoopResultLedger noop = new NoopResultLedger();
    assertThat(noop.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(noop.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(noop.complete(KEY, ENTRY)).isEqualTo(ENTRY);
    assertThat(noop.purgeCompletedBefore(Instant.MAX)).isZero();
  }

  private static final StoredFailure FAILURE =
      new StoredFailure(
          "INVALID_JSON", "answer contains no JSON object", "fake-1", new TokenUsage(9, 4));

  @Test
  void aStoredFailureAnswersClaimsUntilItExpires() {
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(KEY, TTL);
    ledger.fail(KEY, acquired.token(), FAILURE, Duration.ofHours(1));

    Instant expires = clock.instant().plus(Duration.ofHours(1));
    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Failure(FAILURE, expires));
    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Failure(FAILURE, expires));
    assertThat(ledger.hits(KEY)).isEqualTo(2);

    clock.advance(Duration.ofHours(1));
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Busy.class);
  }

  @Test
  void onlyTheLeaseHolderStoresAFailureAndNeverOverAResult() {
    Claim.Acquired lapsed = (Claim.Acquired) ledger.claim(KEY, TTL);
    clock.advance(TTL);
    Claim.Acquired current = (Claim.Acquired) ledger.claim(KEY, TTL);

    ledger.fail(KEY, lapsed.token(), FAILURE, Duration.ofHours(1));
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Busy.class);

    ledger.complete(KEY, ENTRY);
    ledger.fail(KEY, current.token(), FAILURE, Duration.ofHours(1));
    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void aUsableAnswerReplacesAStoredFailureAndReleaseLeavesItAlone() {
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(KEY, TTL);
    ledger.fail(KEY, acquired.token(), FAILURE, Duration.ofHours(1));
    ledger.release(KEY, acquired.token());
    assertThat(ledger.claim(KEY, TTL)).isInstanceOf(Claim.Failure.class);

    assertThat(ledger.complete(KEY, ENTRY)).isEqualTo(ENTRY);
    assertThat(ledger.claim(KEY, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void purgeOfExpiredLeasesAlsoRemovesExpiredFailures() {
    LedgerKey expired = new LedgerKey("triage", "v1", "fake-1", "sha256:bb");
    LedgerKey live = new LedgerKey("triage", "v1", "fake-1", "sha256:cc");
    ledger.fail(expired, ((Claim.Acquired) ledger.claim(expired, TTL)).token(), FAILURE, TTL);
    ledger.fail(
        live, ((Claim.Acquired) ledger.claim(live, TTL)).token(), FAILURE, Duration.ofDays(3));
    clock.advance(Duration.ofDays(2));

    assertThat(ledger.purgeExpiredLeasesBefore(clock.instant().minus(Duration.ofDays(1))))
        .isEqualTo(1);
    assertThat(ledger.claim(live, TTL)).isInstanceOf(Claim.Failure.class);
    assertThat(ledger.hits(expired)).isZero();
  }

  @Test
  void storedFailureDetailsAreCut() {
    StoredFailure longOne =
        new StoredFailure("SCHEMA_VIOLATION", "x".repeat(5000), "fake-1", new TokenUsage(1, 1));
    StoredFailure noDetail =
        new StoredFailure("INVALID_JSON", null, "fake-1", new TokenUsage(1, 1));

    assertThat(longOne.detail()).hasSize(StoredFailure.MAX_DETAIL);
    assertThat(noDetail.detail()).isEmpty();
  }
}
