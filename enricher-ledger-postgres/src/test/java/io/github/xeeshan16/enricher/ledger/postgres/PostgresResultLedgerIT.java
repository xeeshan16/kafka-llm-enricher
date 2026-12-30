package io.github.xeeshan16.enricher.ledger.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.xeeshan16.enricher.ledger.Claim;
import io.github.xeeshan16.enricher.ledger.LedgerEntry;
import io.github.xeeshan16.enricher.ledger.LedgerKey;
import io.github.xeeshan16.enricher.ledger.StoredFailure;
import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class PostgresResultLedgerIT {

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  private static final Duration TTL = Duration.ofSeconds(30);
  private static final LedgerEntry ENTRY =
      new LedgerEntry("{\"label\":\"refund\"}", "fake-1", new TokenUsage(120, 40));

  private static PGSimpleDataSource dataSource;

  private final PostgresResultLedger ledger = new PostgresResultLedger(dataSource, "it-worker");

  @BeforeAll
  static void migrate() throws SQLException {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(POSTGRES.getJdbcUrl());
    dataSource.setUser(POSTGRES.getUsername());
    dataSource.setPassword(POSTGRES.getPassword());
    // An application table already in the schema: the ledger must still create its own table.
    execute("CREATE TABLE app_orders (id bigint PRIMARY KEY)");
    LedgerSchema.migrate(dataSource);
  }

  private static LedgerKey newKey() {
    return new LedgerKey("triage", "v1", "fake-1", "sha256:" + UUID.randomUUID());
  }

  @Test
  void migrationIsIdempotentAndCoexistsWithApplicationTables() throws SQLException {
    assertThat(LedgerSchema.migrate(dataSource).migrationsExecuted).isZero();
    assertThat(count("SELECT count(*) FROM app_orders")).isZero();
    assertThat(
            count(
                "SELECT count(*) FROM "
                    + LedgerSchema.HISTORY_TABLE
                    + " WHERE version = '1' AND success"))
        .isOne();
  }

  @Test
  void claimCompleteThenHit() throws SQLException {
    LedgerKey key = newKey();

    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(ledger.claim(key, TTL))
        .isInstanceOfSatisfying(
            Claim.Busy.class,
            busy -> {
              assertThat(busy.holder()).isEqualTo("it-worker");
              assertThat(busy.leaseExpiresAt()).isAfter(Instant.now().plusSeconds(20));
            });
    assertThat(ledger.complete(key, ENTRY)).isEqualTo(ENTRY);
    assertThat(ledger.claim(key, TTL)).isEqualTo(new Claim.Hit(ENTRY));
    assertThat(ledger.claim(key, TTL)).isEqualTo(new Claim.Hit(ENTRY));

    assertThat(
            count("SELECT hits FROM enricher_result_ledger WHERE input_hash = '" + hash(key) + "'"))
        .isEqualTo(2);
  }

  @Test
  void storedJsonIsReturnedByteForByte() {
    LedgerKey key = newKey();
    LedgerEntry spaced =
        new LedgerEntry("{\"b\":1,\"a\":[1.50,\"x\"]}", "model-x", new TokenUsage(1, 2));
    ledger.claim(key, TTL);
    ledger.complete(key, spaced);

    assertThat(ledger.claim(key, TTL)).isEqualTo(new Claim.Hit(spaced));
  }

  @Test
  void lapsedLeaseIsTakenOverAndCountsAttempts() throws Exception {
    LedgerKey key = newKey();
    ledger.claim(key, Duration.ofMillis(200));
    Thread.sleep(400);

    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(
            count(
                "SELECT attempts FROM enricher_result_ledger WHERE input_hash = '"
                    + hash(key)
                    + "'"))
        .isEqualTo(2);
  }

  @Test
  void lateCompletionKeepsTheFirstResult() {
    LedgerKey key = newKey();
    LedgerEntry late = new LedgerEntry("{\"label\":\"other\"}", "fake-1", new TokenUsage(9, 9));
    ledger.claim(key, TTL);

    assertThat(ledger.complete(key, ENTRY)).isEqualTo(ENTRY);
    assertThat(ledger.complete(key, late)).isEqualTo(ENTRY);
  }

  @Test
  void completionWithoutALeaseRowStillStores() {
    LedgerKey key = newKey();
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(key, TTL);
    ledger.release(key, acquired.token());

    assertThat(ledger.complete(key, ENTRY)).isEqualTo(ENTRY);
    assertThat(ledger.claim(key, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void releaseDropsOnlyTheMatchingLease() {
    LedgerKey key = newKey();
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(key, TTL);

    ledger.release(key, "not-the-token");
    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Busy.class);

    ledger.release(key, acquired.token());
    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Acquired.class);
  }

  @Test
  void concurrentWorkersOnSeparateConnectionsGetExactlyOneLease() throws Exception {
    int workers = 24;
    LedgerKey key = newKey();
    ExecutorService pool = Executors.newFixedThreadPool(workers);
    CountDownLatch start = new CountDownLatch(1);
    try {
      List<Callable<Claim>> tasks = new ArrayList<>();
      for (int i = 0; i < workers; i++) {
        PostgresResultLedger worker = new PostgresResultLedger(dataSource, "worker-" + i);
        tasks.add(
            () -> {
              start.await();
              return worker.claim(key, TTL);
            });
      }
      List<Future<Claim>> futures = new ArrayList<>();
      for (Callable<Claim> task : tasks) {
        futures.add(pool.submit(task));
      }
      start.countDown();
      int acquired = 0;
      int busy = 0;
      for (Future<Claim> f : futures) {
        switch (f.get()) {
          case Claim.Acquired a -> acquired++;
          case Claim.Busy b -> busy++;
          case Claim.Hit h -> throw new AssertionError("nothing was completed yet");
          case Claim.Failure stored -> throw new AssertionError("no failure was stored");
        }
      }
      assertThat(acquired).isOne();
      assertThat(busy).isEqualTo(workers - 1);
    } finally {
      pool.shutdownNow();
    }
  }

  @Test
  void purgeDeletesOldCompletedRowsButKeepsLeases() throws SQLException {
    LedgerKey done = newKey();
    LedgerKey leased = newKey();
    ledger.claim(done, TTL);
    ledger.complete(done, ENTRY);
    ledger.claim(leased, TTL);
    execute(
        "UPDATE enricher_result_ledger SET completed_at = now() - interval '30 days'"
            + " WHERE input_hash = '"
            + hash(done)
            + "'");

    assertThat(ledger.purgeCompletedBefore(Instant.now().minus(Duration.ofDays(7))))
        .isGreaterThanOrEqualTo(1);
    assertThat(ledger.claim(done, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(ledger.claim(leased, TTL)).isInstanceOf(Claim.Busy.class);
  }

  @Test
  void migrationAddsThePartialLeaseIndex() throws SQLException {
    assertThat(
            count(
                "SELECT count(*) FROM pg_indexes WHERE tablename = 'enricher_result_ledger'"
                    + " AND indexname = 'enricher_result_ledger_lease_expires_at_idx'"
                    + " AND indexdef LIKE '%WHERE (status = ''IN_FLIGHT''::text)%'"))
        .isOne();
    assertThat(
            count(
                "SELECT count(*) FROM "
                    + LedgerSchema.HISTORY_TABLE
                    + " WHERE version = '3' AND success"))
        .isOne();
  }

  @Test
  void purgeRemovesABacklogInSeveralBatches() throws SQLException {
    PostgresResultLedger batched = new PostgresResultLedger(dataSource, "it-purger", 3);
    List<LedgerKey> backlog = new ArrayList<>();
    for (int i = 0; i < 10; i++) {
      LedgerKey key = newKey();
      batched.claim(key, TTL);
      batched.complete(key, ENTRY);
      backlog.add(key);
    }
    LedgerKey fresh = newKey();
    batched.claim(fresh, TTL);
    batched.complete(fresh, ENTRY);
    execute(
        "UPDATE enricher_result_ledger SET completed_at = now() - interval '400 days'"
            + " WHERE input_hash IN ("
            + quoted(backlog)
            + ")");

    // 10 rows in batches of 3: three full batches and a short one.
    assertThat(batched.purgeCompletedBefore(Instant.now().minus(Duration.ofDays(300))))
        .isEqualTo(10);
    assertThat(
            count(
                "SELECT count(*) FROM enricher_result_ledger WHERE input_hash IN ("
                    + quoted(backlog)
                    + ")"))
        .isZero();
    assertThat(batched.claim(fresh, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void purgeSkipsARowAnotherTransactionHoldsAndTakesItNextTime() throws Exception {
    LedgerKey held = newKey();
    ledger.claim(held, TTL);
    ledger.complete(held, ENTRY);
    execute(
        "UPDATE enricher_result_ledger SET completed_at = now() - interval '500 days'"
            + " WHERE input_hash = '"
            + hash(held)
            + "'");
    Instant cutoff = Instant.now().minus(Duration.ofDays(450));

    try (Connection lock = dataSource.getConnection()) {
      lock.setAutoCommit(false);
      try (Statement s = lock.createStatement()) {
        s.executeQuery(
                "SELECT 1 FROM enricher_result_ledger WHERE input_hash = '"
                    + hash(held)
                    + "' FOR UPDATE")
            .close();
      }
      // Does not wait for the lock: the row is left for the next run.
      assertThat(ledger.purgeCompletedBefore(cutoff)).isZero();
      lock.commit();
    }
    assertThat(ledger.purgeCompletedBefore(cutoff)).isOne();
  }

  @Test
  void purgeOfExpiredLeasesKeepsLiveLeasesAndResults() throws SQLException {
    LedgerKey abandoned = newKey();
    LedgerKey live = newKey();
    LedgerKey done = newKey();
    ledger.claim(abandoned, TTL);
    ledger.claim(live, TTL);
    ledger.claim(done, TTL);
    ledger.complete(done, ENTRY);
    execute(
        "UPDATE enricher_result_ledger SET lease_expires_at = now() - interval '2 days'"
            + " WHERE input_hash = '"
            + hash(abandoned)
            + "'");
    execute(
        "UPDATE enricher_result_ledger SET completed_at = now() - interval '2 days'"
            + " WHERE input_hash = '"
            + hash(done)
            + "'");

    assertThat(ledger.purgeExpiredLeasesBefore(Instant.now().minus(Duration.ofDays(1))))
        .isGreaterThanOrEqualTo(1);
    assertThat(
            count(
                "SELECT count(*) FROM enricher_result_ledger WHERE input_hash = '"
                    + hash(abandoned)
                    + "'"))
        .isZero();
    assertThat(ledger.claim(live, TTL)).isInstanceOf(Claim.Busy.class);
    assertThat(ledger.claim(done, TTL)).isEqualTo(new Claim.Hit(ENTRY));
    // A purged lease is simply gone: the key starts over with a fresh first attempt.
    assertThat(ledger.claim(abandoned, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(
            count(
                "SELECT attempts FROM enricher_result_ledger WHERE input_hash = '"
                    + hash(abandoned)
                    + "'"))
        .isOne();
  }

  private static final StoredFailure FAILURE =
      new StoredFailure(
          "INVALID_JSON", "answer contains no JSON object", "fake-1", new TokenUsage(90, 12));

  @Test
  void aStoredFailureAnswersClaimsFromEveryInstanceUntilItExpires() throws SQLException {
    LedgerKey key = newKey();
    PostgresResultLedger other = new PostgresResultLedger(dataSource, "it-other");
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(key, TTL);

    ledger.fail(key, acquired.token(), FAILURE, Duration.ofHours(1));

    for (PostgresResultLedger instance : List.of(ledger, other)) {
      assertThat(instance.claim(key, TTL))
          .isInstanceOfSatisfying(
              Claim.Failure.class,
              stored -> {
                assertThat(stored.failure()).isEqualTo(FAILURE);
                assertThat(stored.retryAfter())
                    .isBetween(
                        Instant.now().plus(Duration.ofMinutes(59)),
                        Instant.now().plus(Duration.ofMinutes(61)));
              });
    }
    assertThat(
            count(
                "SELECT hits FROM enricher_result_ledger WHERE status = 'FAILED'"
                    + " AND lease_token IS NULL AND result_json IS NULL AND input_hash = '"
                    + hash(key)
                    + "'"))
        .isEqualTo(2);
    // Releasing the old lease token does not drop the stored failure.
    ledger.release(key, acquired.token());
    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Failure.class);

    execute(
        "UPDATE enricher_result_ledger SET retry_after = clock_timestamp() - interval '1 second'"
            + " WHERE input_hash = '"
            + hash(key)
            + "'");
    assertThat(other.claim(key, TTL)).isInstanceOf(Claim.Acquired.class);
    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Busy.class);
    assertThat(
            count(
                "SELECT count(*) FROM enricher_result_ledger WHERE status = 'IN_FLIGHT'"
                    + " AND failure_reason IS NULL AND retry_after IS NULL AND attempts = 2"
                    + " AND input_hash = '"
                    + hash(key)
                    + "'"))
        .isOne();
  }

  @Test
  void onlyTheLeaseHolderStoresAFailureAndAUsableAnswerReplacesIt() {
    LedgerKey key = newKey();
    Claim.Acquired acquired = (Claim.Acquired) ledger.claim(key, TTL);

    ledger.fail(key, "not-the-lease", FAILURE, Duration.ofHours(1));
    assertThat(ledger.claim(key, TTL)).isInstanceOf(Claim.Busy.class);

    ledger.fail(key, acquired.token(), FAILURE, Duration.ofHours(1));
    assertThat(ledger.complete(key, ENTRY)).isEqualTo(ENTRY);
    assertThat(ledger.claim(key, TTL)).isEqualTo(new Claim.Hit(ENTRY));

    // A completed result is never turned back into a failure.
    ledger.fail(key, acquired.token(), FAILURE, Duration.ofHours(1));
    assertThat(ledger.claim(key, TTL)).isEqualTo(new Claim.Hit(ENTRY));
  }

  @Test
  void purgeOfExpiredLeasesAlsoRemovesExpiredFailures() throws SQLException {
    LedgerKey expired = newKey();
    LedgerKey live = newKey();
    for (LedgerKey key : List.of(expired, live)) {
      Claim.Acquired acquired = (Claim.Acquired) ledger.claim(key, TTL);
      ledger.fail(key, acquired.token(), FAILURE, Duration.ofHours(1));
    }
    execute(
        "UPDATE enricher_result_ledger SET retry_after = now() - interval '2 days'"
            + " WHERE input_hash = '"
            + hash(expired)
            + "'");

    assertThat(ledger.purgeExpiredLeasesBefore(Instant.now().minus(Duration.ofDays(1))))
        .isGreaterThanOrEqualTo(1);
    assertThat(
            count(
                "SELECT count(*) FROM enricher_result_ledger WHERE input_hash = '"
                    + hash(expired)
                    + "'"))
        .isZero();
    assertThat(ledger.claim(live, TTL)).isInstanceOf(Claim.Failure.class);
  }

  @Test
  void migrationAddsThePartialFailureIndex() throws SQLException {
    assertThat(
            count(
                "SELECT count(*) FROM pg_indexes WHERE tablename = 'enricher_result_ledger'"
                    + " AND indexname = 'enricher_result_ledger_retry_after_idx'"
                    + " AND indexdef LIKE '%WHERE (status = ''FAILED''::text)%'"))
        .isOne();
  }

  @Test
  void rejectsANonPositiveBatchSize() {
    assertThatThrownBy(() -> new PostgresResultLedger(dataSource, "x", 0))
        .isInstanceOf(IllegalArgumentException.class);
  }

  private static String quoted(List<LedgerKey> keys) {
    return String.join(", ", keys.stream().map(k -> "'" + hash(k) + "'").toList());
  }

  private static String hash(LedgerKey key) {
    return key.inputHash();
  }

  private static long count(String sql) throws SQLException {
    try (Connection c = dataSource.getConnection();
        Statement s = c.createStatement();
        ResultSet rs = s.executeQuery(sql)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static void execute(String sql) throws SQLException {
    try (Connection c = dataSource.getConnection();
        Statement s = c.createStatement()) {
      s.execute(sql);
    }
  }
}
