package io.github.xeeshan16.enricher.ledger.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.xeeshan16.enricher.cost.BudgetDecision;
import io.github.xeeshan16.enricher.cost.BudgetKey;
import io.github.xeeshan16.enricher.cost.BudgetLimit;
import io.github.xeeshan16.enricher.cost.BudgetPeriod;
import io.github.xeeshan16.enricher.cost.BudgetReleaseFeed;
import io.github.xeeshan16.enricher.cost.BudgetStore;
import io.github.xeeshan16.enricher.cost.BudgetUsage;
import io.github.xeeshan16.enricher.cost.PriceTable;
import io.github.xeeshan16.enricher.cost.TenantBudgets;
import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class PostgresBudgetStoreIT {

  @Container
  static final PostgreSQLContainer<?> POSTGRES = new PostgreSQLContainer<>("postgres:16-alpine");

  private static final Instant WINDOW = Instant.parse("2026-10-24T00:00:00Z");

  private static PGSimpleDataSource dataSource;

  private final PostgresBudgetStore store = new PostgresBudgetStore(dataSource);

  @BeforeAll
  static void migrate() {
    dataSource = new PGSimpleDataSource();
    dataSource.setUrl(POSTGRES.getJdbcUrl());
    dataSource.setUser(POSTGRES.getUsername());
    dataSource.setPassword(POSTGRES.getPassword());
    LedgerSchema.migrate(dataSource);
  }

  private static BudgetKey newKey() {
    return new BudgetKey("triage", "tenant-" + UUID.randomUUID(), WINDOW);
  }

  @Test
  void chargesUpToTheCapAndNoFurther() {
    BudgetKey key = newKey();
    BudgetLimit limit = new BudgetLimit(1000, 5000);

    assertThat(store.tryCharge(key, 600, 1000, limit)).isTrue();
    assertThat(store.tryCharge(key, 500, 1000, limit)).isFalse();
    assertThat(store.tryCharge(key, 400, 1000, limit)).isTrue();
    assertThat(store.tryCharge(key, 0, 3001, limit)).isFalse();

    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(1000, 2000, 2));
  }

  @Test
  void firstChargeLargerThanTheCapIsRefused() {
    BudgetKey key = newKey();
    assertThat(store.tryCharge(key, 2000, 0, new BudgetLimit(1000, -1))).isFalse();
    assertThat(store.usage(key)).isEqualTo(BudgetUsage.ZERO);
  }

  @Test
  void adjustSettlesAndNeverGoesNegative() {
    BudgetKey key = newKey();
    store.tryCharge(key, 800, 900, BudgetLimit.UNLIMITED);

    store.adjust(key, -500, -100, 0);
    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(300, 800, 1));

    store.adjust(key, -10_000, -10_000, -5);
    assertThat(store.usage(key)).isEqualTo(BudgetUsage.ZERO);

    BudgetKey fresh = newKey();
    store.adjust(fresh, 50, 60, 0);
    assertThat(store.usage(fresh)).isEqualTo(new BudgetUsage(50, 60, 0));
  }

  @Test
  void concurrentInstancesNeverJointlyOverspend() throws Exception {
    BudgetKey key = newKey();
    BudgetLimit limit = new BudgetLimit(10_000, -1);
    int workers = 16;
    int perWorker = 40;
    CountDownLatch start = new CountDownLatch(1);
    List<Future<Integer>> results = new ArrayList<>();
    try (ExecutorService pool = Executors.newFixedThreadPool(workers)) {
      for (int w = 0; w < workers; w++) {
        PostgresBudgetStore instance = new PostgresBudgetStore(dataSource);
        results.add(
            pool.submit(
                () -> {
                  start.await();
                  int granted = 0;
                  for (int i = 0; i < perWorker; i++) {
                    if (instance.tryCharge(key, 100, 0, limit)) {
                      granted++;
                    }
                  }
                  return granted;
                }));
      }
      start.countDown();
      int granted = 0;
      for (Future<Integer> f : results) {
        granted += f.get();
      }
      System.out.println(
          "budget: workers="
              + workers
              + " attempts="
              + workers * perWorker
              + " granted="
              + granted
              + " tokens="
              + store.usage(key).tokens()
              + " cap="
              + limit.maxTokens());
      assertThat(granted).isEqualTo(100);
    }
    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(10_000, 0, 100));
  }

  @Test
  void tenantBudgetsOnPostgresDenyAcrossInstances() {
    Clock clock = Clock.fixed(Instant.parse("2026-10-24T12:00:00Z"), ZoneOffset.UTC);
    PriceTable prices = new PriceTable(Map.of("m", PriceTable.Price.of("1", "2")));
    String tenant = "acme-" + UUID.randomUUID();
    TenantBudgets a =
        new TenantBudgets(
            new PostgresBudgetStore(dataSource),
            prices,
            BudgetPeriod.DAILY,
            new BudgetLimit(-1, 1000),
            Map.of(),
            clock);
    TenantBudgets b =
        new TenantBudgets(
            new PostgresBudgetStore(dataSource),
            prices,
            BudgetPeriod.DAILY,
            new BudgetLimit(-1, 1000),
            Map.of(),
            clock);

    // 100 * 1 + 300 * 2 = 700 micro-USD reserved by instance a.
    BudgetDecision first = a.reserve("triage", tenant, "m", new TokenUsage(100, 300));
    BudgetDecision second = b.reserve("triage", tenant, "m", new TokenUsage(100, 300));
    assertThat(first).isInstanceOf(BudgetDecision.Granted.class);
    assertThat(second).isInstanceOf(BudgetDecision.Denied.class);

    // Settling a's call to what it really used frees room for b.
    a.settle((BudgetDecision.Granted) first, new TokenUsage(100, 50));
    assertThat(b.reserve("triage", tenant, "m", new TokenUsage(100, 300)))
        .isInstanceOf(BudgetDecision.Granted.class);
    assertThat(b.usage("triage", tenant).costMicros()).isEqualTo(200 + 700);
  }

  /**
   * One instance with 16 workers (the default max-in-flight) drains 300 records of one tenant with
   * a 20,000-token daily cap. A call reserves 612 tokens (100 prompt + 512 output cap) and uses
   * 160, so at most 122 calls fit. Without a contention wait, records are denied while the workers'
   * own worst-case reservations fill the cap; with one, only once it is really spent. A call takes
   * 250 ms: with 20 ms, store round trips on a CI runner took about as long as the calls, few
   * reservations were in flight together and the effect did not show.
   */
  @Test
  void contentionWaitKeepsRecordsThatFitOnPostgres() throws Exception {
    int[] denying = drain(Duration.ZERO);
    int[] waiting = drain(Duration.ofSeconds(10));
    System.out.println(
        "budget: contention wait=0s granted="
            + denying[0]
            + " deferred="
            + denying[1]
            + " tokens="
            + denying[2]
            + "/20000");
    System.out.println(
        "budget: contention wait=10s granted="
            + waiting[0]
            + " deferred="
            + waiting[1]
            + " tokens="
            + waiting[2]
            + "/20000");
    assertThat(waiting[0]).isEqualTo(122);
    assertThat(waiting[2]).isEqualTo(122 * 160);
    assertThat(denying[0]).isLessThanOrEqualTo(waiting[0]);
    assertThat(denying[2]).isLessThanOrEqualTo(20_000);
  }

  /** Returns granted, deferred and tokens spent. */
  private static int[] drain(Duration contentionWait) throws Exception {
    Clock clock = Clock.fixed(Instant.parse("2026-10-24T12:00:00Z"), ZoneOffset.UTC);
    String tenant = "contended-" + UUID.randomUUID();
    TenantBudgets budgets =
        new TenantBudgets(
            new PostgresBudgetStore(dataSource),
            new PriceTable(Map.of()),
            BudgetPeriod.DAILY,
            new BudgetLimit(20_000, -1),
            Map.of(),
            clock,
            contentionWait);
    AtomicInteger next = new AtomicInteger();
    AtomicInteger granted = new AtomicInteger();
    AtomicInteger deferred = new AtomicInteger();
    try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
      List<Future<?>> workers = new ArrayList<>();
      for (int w = 0; w < 16; w++) {
        workers.add(
            pool.submit(
                () -> {
                  while (next.getAndIncrement() < 300) {
                    BudgetDecision d =
                        budgets.reserve("triage", tenant, "m", new TokenUsage(100, 512));
                    if (d instanceof BudgetDecision.Granted g) {
                      granted.incrementAndGet();
                      Thread.sleep(250); // the provider call
                      budgets.settle(g, new TokenUsage(100, 60));
                    } else {
                      deferred.incrementAndGet();
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> f : workers) {
        f.get(120, TimeUnit.SECONDS);
      }
    }
    assertThat(budgets.inFlight()).isZero();
    return new int[] {
      granted.get(), deferred.get(), (int) budgets.usage("triage", tenant).tokens()
    };
  }

  @Test
  void reservationsAreSeenByEveryInstanceUntilSettled() {
    PostgresBudgetStore other = new PostgresBudgetStore(dataSource);
    BudgetKey key = newKey();
    BudgetLimit cap = new BudgetLimit(1000, -1);
    UUID a = UUID.randomUUID();
    UUID b = UUID.randomUUID();
    // The first reservation of a window inserts the counter row in the same statement.
    assertThat(store.tryReserve(key, a, 300, 30, cap, Duration.ofMinutes(1))).isTrue();
    assertThat(store.tryReserve(key, b, 300, 30, cap, Duration.ofMinutes(1))).isTrue();
    assertThat(other.inFlight(key)).contains(new BudgetUsage(600, 60, 2));
    assertThat(other.usage(key)).isEqualTo(new BudgetUsage(600, 60, 2));

    store.settleReservation(key, a, -200, -20, 0);
    assertThat(other.inFlight(key)).contains(new BudgetUsage(300, 30, 1));
    assertThat(other.usage(key)).isEqualTo(new BudgetUsage(400, 40, 2));

    other.settleReservation(key, b, -300, -30, -1); // a refund
    assertThat(store.inFlight(key)).contains(BudgetUsage.ZERO);
    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(100, 10, 1));
  }

  @Test
  void aRefusedReservationRecordsNothing() {
    BudgetKey key = newKey();
    BudgetLimit cap = new BudgetLimit(1000, -1);
    assertThat(store.tryReserve(key, UUID.randomUUID(), 900, 0, cap, Duration.ofMinutes(1)))
        .isTrue();
    assertThat(store.tryReserve(key, UUID.randomUUID(), 200, 0, cap, Duration.ofMinutes(1)))
        .isFalse();
    assertThat(store.inFlight(key)).contains(new BudgetUsage(900, 0, 1));
    assertThat(store.usage(key).calls()).isEqualTo(1);

    BudgetKey empty = newKey();
    assertThat(store.tryReserve(empty, UUID.randomUUID(), 2000, 0, cap, Duration.ofMinutes(1)))
        .isFalse();
    assertThat(store.inFlight(empty)).contains(BudgetUsage.ZERO);
    assertThat(store.usage(empty)).isEqualTo(BudgetUsage.ZERO);
  }

  @Test
  void anExpiredReservationIsNoLongerInFlightButStaysCharged() throws Exception {
    BudgetKey key = newKey();
    UUID id = UUID.randomUUID();
    store.tryReserve(key, id, 300, 0, BudgetLimit.UNLIMITED, Duration.ofMillis(1));
    Thread.sleep(50);

    assertThat(store.inFlight(key)).contains(BudgetUsage.ZERO);
    assertThat(store.usage(key).tokens()).isEqualTo(300);

    // A late settle still corrects the charge.
    store.settleReservation(key, id, -100, 0, 0);
    assertThat(store.usage(key).tokens()).isEqualTo(200);
    assertThat(reservationRows(id)).isZero();
  }

  @Test
  void settlingWithoutADifferenceOnlyEndsTheReservation() throws Exception {
    BudgetKey key = newKey();
    UUID id = UUID.randomUUID();
    store.tryReserve(key, id, 300, 30, BudgetLimit.UNLIMITED, Duration.ofMinutes(1));

    store.settleReservation(key, id, 0, 0, 0);

    assertThat(store.inFlight(key)).contains(BudgetUsage.ZERO);
    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(300, 30, 1));
    assertThat(reservationRows(id)).isZero();
  }

  @Test
  void purgingAWindowDropsItsReservations() throws Exception {
    BudgetKey old =
        new BudgetKey("triage", "t-" + UUID.randomUUID(), Instant.parse("2020-01-01T00:00:00Z"));
    UUID id = UUID.randomUUID();
    store.tryReserve(old, id, 1, 1, BudgetLimit.UNLIMITED, Duration.ofDays(1));
    assertThat(reservationRows(id)).isEqualTo(1);

    assertThat(store.purgeWindowsBefore(Instant.parse("2021-01-01T00:00:00Z"))).isPositive();

    assertThat(reservationRows(id)).isZero();
  }

  /** Shares counters but not reservations, like a custom store written before they existed. */
  private record CountersOnly(BudgetStore counters) implements BudgetStore {
    @Override
    public boolean tryCharge(BudgetKey key, long tokens, long costMicros, BudgetLimit limit) {
      return counters.tryCharge(key, tokens, costMicros, limit);
    }

    @Override
    public void adjust(BudgetKey key, long tokens, long costMicros, long calls) {
      counters.adjust(key, tokens, costMicros, calls);
    }

    @Override
    public BudgetUsage usage(BudgetKey key) {
      return counters.usage(key);
    }
  }

  /**
   * Two replicas on one database drain one tenant's backlog: one with 15 workers, one with 1, the
   * same 20,000-token cap and calls as {@link #contentionWaitKeepsRecordsThatFitOnPostgres}. With
   * reservations in the database the quiet replica waits for the busy one's calls instead of
   * deferring records that fit; with release notices it is woken when they settle instead of
   * polling.
   */
  @Test
  void replicasWaitForEachOthersInFlightCallsOnPostgres() throws Exception {
    Drained countersOnly =
        drainReplicas(() -> new CountersOnly(new PostgresBudgetStore(dataSource, false)));
    System.out.println("budget: replicas, reservations not shared " + countersOnly);
    assertThat(countersOnly.granted()).isLessThanOrEqualTo(122);
    assertThat(countersOnly.tokens()).isLessThanOrEqualTo(20_000);
    // Three runs of each, interleaved, since one run's waits depend on timing.
    for (int run = 1; run <= 3; run++) {
      Drained polling = drainReplicas(() -> new PostgresBudgetStore(dataSource, false));
      Drained notified = drainReplicas(() -> new PostgresBudgetStore(dataSource, true));
      System.out.println("budget: replicas run " + run + ", shared, polling " + polling);
      System.out.println("budget: replicas run " + run + ", shared, release notices " + notified);
      for (Drained shared : List.of(polling, notified)) {
        assertThat(shared.granted()).isEqualTo(122);
        assertThat(shared.tokens()).isEqualTo(122L * 160);
      }
    }
  }

  /**
   * What one drain did: records granted and deferred, tokens spent, reservation attempts made to
   * the store by both replicas, and the waits of the quiet replica's records (in ms) with what the
   * quiet replica was granted.
   */
  private record Drained(
      int granted, int deferred, long tokens, long attempts, int quietGranted, List<Long> waits) {
    @Override
    public String toString() {
      return "granted="
          + granted
          + " deferred="
          + deferred
          + " tokens="
          + tokens
          + "/20000 reserve_attempts="
          + attempts
          + " quiet_granted="
          + quietGranted
          + " quiet_waits_ms="
          + waits;
    }
  }

  /** Counts reservation attempts; everything else is passed through. */
  private record Counting(BudgetStore inner, AtomicLong attempts) implements BudgetStore {
    @Override
    public boolean tryCharge(BudgetKey key, long tokens, long costMicros, BudgetLimit limit) {
      return inner.tryCharge(key, tokens, costMicros, limit);
    }

    @Override
    public boolean tryReserve(
        BudgetKey key, UUID id, long tokens, long costMicros, BudgetLimit limit, Duration ttl) {
      attempts.incrementAndGet();
      return inner.tryReserve(key, id, tokens, costMicros, limit, ttl);
    }

    @Override
    public void settleReservation(
        BudgetKey key, UUID id, long tokens, long costMicros, long calls) {
      inner.settleReservation(key, id, tokens, costMicros, calls);
    }

    @Override
    public Optional<BudgetUsage> inFlight(BudgetKey key) {
      return inner.inFlight(key);
    }

    @Override
    public Optional<BudgetReleaseFeed> releaseFeed() {
      return inner.releaseFeed();
    }

    @Override
    public void adjust(BudgetKey key, long tokens, long costMicros, long calls) {
      inner.adjust(key, tokens, costMicros, calls);
    }

    @Override
    public BudgetUsage usage(BudgetKey key) {
      return inner.usage(key);
    }
  }

  /** Each replica gets its own store object from {@code stores}, as two JVMs would. */
  private static Drained drainReplicas(Supplier<BudgetStore> stores) throws Exception {
    Clock clock = Clock.fixed(Instant.parse("2026-10-24T12:00:00Z"), ZoneOffset.UTC);
    String tenant = "replicas-" + UUID.randomUUID();
    BudgetStore[] own = new BudgetStore[2];
    TenantBudgets[] replicas = new TenantBudgets[2];
    AtomicLong attempts = new AtomicLong();
    for (int i = 0; i < replicas.length; i++) {
      own[i] = stores.get();
      replicas[i] =
          new TenantBudgets(
              new Counting(own[i], attempts),
              new PriceTable(Map.of()),
              BudgetPeriod.DAILY,
              new BudgetLimit(20_000, -1),
              Map.of(),
              clock,
              Duration.ofSeconds(10),
              Duration.ofMinutes(4));
    }
    AtomicInteger next = new AtomicInteger();
    AtomicInteger granted = new AtomicInteger();
    AtomicInteger deferred = new AtomicInteger();
    AtomicInteger quietGranted = new AtomicInteger();
    List<Long> quietWaits = new CopyOnWriteArrayList<>();
    try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
      List<Future<?>> workers = new ArrayList<>();
      for (int w = 0; w < 16; w++) {
        boolean quiet = w == 0;
        TenantBudgets budgets = replicas[quiet ? 1 : 0];
        workers.add(
            pool.submit(
                () -> {
                  while (next.getAndIncrement() < 300) {
                    BudgetDecision d =
                        budgets.reserve("triage", tenant, "m", new TokenUsage(100, 512));
                    if (quiet && d.waited().isPositive()) {
                      quietWaits.add(d.waited().toMillis());
                    }
                    if (d instanceof BudgetDecision.Granted g) {
                      granted.incrementAndGet();
                      if (quiet) {
                        quietGranted.incrementAndGet();
                      }
                      Thread.sleep(250); // the provider call
                      budgets.settle(g, new TokenUsage(100, 60));
                    } else {
                      deferred.incrementAndGet();
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> f : workers) {
        f.get(120, TimeUnit.SECONDS);
      }
    } finally {
      for (BudgetStore s : own) {
        closeQuietly(s);
      }
    }
    assertThat(replicas[0].inFlight() + replicas[1].inFlight()).isZero();
    List<Long> waits = new ArrayList<>(quietWaits);
    Collections.sort(waits);
    return new Drained(
        granted.get(),
        deferred.get(),
        replicas[0].usage("triage", tenant).tokens(),
        attempts.get(),
        quietGranted.get(),
        waits);
  }

  private static void closeQuietly(BudgetStore store) {
    BudgetStore s = store instanceof CountersOnly c ? c.counters() : store;
    if (s instanceof PostgresBudgetStore postgres) {
      postgres.close();
    }
  }

  @Test
  void endedReservationsAreAnnouncedToOtherStores() throws Exception {
    BlockingQueue<String> notices = new LinkedBlockingQueue<>();
    try (PostgresBudgetStore listening = new PostgresBudgetStore(dataSource)) {
      PostgresReleaseFeed feed = (PostgresReleaseFeed) listening.releaseFeed().orElseThrow();
      try (BudgetReleaseFeed.Subscription ignored =
          feed.subscribe(token -> notices.add(token == null ? "*" : token))) {
        // The first notice says "anything may have changed": sent once the LISTEN is in place.
        assertThat(notices.poll(10, TimeUnit.SECONDS)).isEqualTo("*");
        assertThat(feed.live()).isTrue();

        BudgetKey key = newKey();
        BudgetLimit limit = new BudgetLimit(1000, -1);
        UUID settled = UUID.randomUUID();
        UUID ended = UUID.randomUUID();
        assertThat(store.tryReserve(key, settled, 300, 0, limit, Duration.ofMinutes(1))).isTrue();
        assertThat(store.tryReserve(key, ended, 300, 0, limit, Duration.ofMinutes(1))).isTrue();
        // Reserving announces nothing.
        assertThat(notices.poll(200, TimeUnit.MILLISECONDS)).isNull();

        store.settleReservation(key, settled, -200, 0, 0);
        assertThat(notices.poll(5, TimeUnit.SECONDS)).isEqualTo(feed.tokenOf(key));
        assertThat(store.usage(key).tokens()).isEqualTo(400);

        store.settleReservation(key, ended, 0, 0, 0); // ends it without a difference
        assertThat(notices.poll(5, TimeUnit.SECONDS)).isEqualTo(feed.tokenOf(key));
        assertThat(reservationRows(ended)).isZero();

        // Ending it again finds no reservation and announces nothing.
        store.settleReservation(key, ended, 0, 0, 0);
        assertThat(notices.poll(300, TimeUnit.MILLISECONDS)).isNull();
      }
    }
  }

  @Test
  void withoutReleaseNotificationsNothingIsAnnounced() throws Exception {
    BlockingQueue<String> notices = new LinkedBlockingQueue<>();
    try (PostgresBudgetStore listening = new PostgresBudgetStore(dataSource);
        PostgresBudgetStore quiet = new PostgresBudgetStore(dataSource, false)) {
      assertThat(quiet.releaseFeed()).isEmpty();
      listening
          .releaseFeed()
          .orElseThrow()
          .subscribe(token -> notices.add(token == null ? "*" : token));
      assertThat(notices.poll(10, TimeUnit.SECONDS)).isEqualTo("*");

      BudgetKey key = newKey();
      UUID id = UUID.randomUUID();
      assertThat(
              quiet.tryReserve(key, id, 300, 0, new BudgetLimit(1000, -1), Duration.ofMinutes(1)))
          .isTrue();
      quiet.settleReservation(key, id, -200, 0, 0);

      assertThat(notices.poll(500, TimeUnit.MILLISECONDS)).isNull();
      assertThat(reservationRows(id)).isZero();
      assertThat(quiet.usage(key).tokens()).isEqualTo(100);
    }
  }

  @Test
  void tokensDependOnTheWholeKeyAndAgreeAcrossInstances() {
    PostgresReleaseFeed a = new PostgresReleaseFeed(dataSource);
    PostgresReleaseFeed b = new PostgresReleaseFeed(dataSource);
    BudgetKey key = new BudgetKey("triage", "acme", WINDOW);
    assertThat(a.tokenOf(key)).isEqualTo(b.tokenOf(key)).hasSize(32).doesNotContain("acme");
    assertThat(a.tokenOf(new BudgetKey("triage", "acme2", WINDOW))).isNotEqualTo(a.tokenOf(key));
    assertThat(a.tokenOf(new BudgetKey("triage2", "acme", WINDOW))).isNotEqualTo(a.tokenOf(key));
    assertThat(a.tokenOf(new BudgetKey("triage", "acme", WINDOW.plusSeconds(86_400))))
        .isNotEqualTo(a.tokenOf(key));
    // The separator keeps "a" + "bc" apart from "ab" + "c".
    assertThat(a.tokenOf(new BudgetKey("a", "bc", WINDOW)))
        .isNotEqualTo(a.tokenOf(new BudgetKey("ab", "c", WINDOW)));
  }

  /**
   * A record waiting on another replica's call is granted when that call settles, not at its next
   * safety poll: with the feed live the waiter asks the store only every second, so a grant within
   * well under that after the settle came from the notice.
   */
  @Test
  void aWaitingReplicaIsWokenByTheReleaseNotice() throws Exception {
    Clock clock = Clock.fixed(Instant.parse("2026-10-24T12:00:00Z"), ZoneOffset.UTC);
    String tenant = "woken-" + UUID.randomUUID();
    try (PostgresBudgetStore busyStore = new PostgresBudgetStore(dataSource);
        PostgresBudgetStore idleStore = new PostgresBudgetStore(dataSource)) {
      // Make the idle replica's feed live before it waits, as it is in a running service.
      BlockingQueue<String> started = new LinkedBlockingQueue<>();
      idleStore.releaseFeed().orElseThrow().subscribe(t -> started.add(t == null ? "*" : t));
      assertThat(started.poll(10, TimeUnit.SECONDS)).isEqualTo("*");
      TenantBudgets busy = replicaOn(busyStore, clock);
      TenantBudgets idle = replicaOn(idleStore, clock);
      BudgetDecision.Granted held =
          (BudgetDecision.Granted) busy.reserve("triage", tenant, "m", new TokenUsage(100, 800));

      try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
        Future<BudgetDecision> waiting =
            pool.submit(() -> idle.reserve("triage", tenant, "m", new TokenUsage(100, 800)));
        Thread.sleep(1200); // past the first safety poll
        assertThat(waiting).isNotDone();
        long settledAt = System.nanoTime();
        busy.settle(held, new TokenUsage(50, 50)); // 100 used: the waiting 900 fits exactly
        BudgetDecision decision = waiting.get(10, TimeUnit.SECONDS);
        long afterSettleMs = (System.nanoTime() - settledAt) / 1_000_000;
        System.out.println(
            "budget: release notice, granted " + afterSettleMs + " ms after the settle");
        assertThat(decision).isInstanceOf(BudgetDecision.Granted.class);
        assertThat(afterSettleMs).isLessThan(700);
      }
    }
  }

  private static TenantBudgets replicaOn(BudgetStore store, Clock clock) {
    return new TenantBudgets(
        store,
        new PriceTable(Map.of()),
        BudgetPeriod.DAILY,
        new BudgetLimit(1000, -1),
        Map.of(),
        clock,
        Duration.ofSeconds(10),
        Duration.ofMinutes(4));
  }

  private static int reservationRows(UUID id) throws Exception {
    try (Connection c = dataSource.getConnection();
        PreparedStatement ps =
            c.prepareStatement("SELECT count(*) FROM enricher_budget_reservations WHERE id = ?")) {
      ps.setObject(1, id);
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        return rs.getInt(1);
      }
    }
  }

  @Test
  void purgeDropsOldWindows() {
    BudgetKey old =
        new BudgetKey("triage", "t-" + UUID.randomUUID(), Instant.parse("2020-01-01T00:00:00Z"));
    store.adjust(old, 1, 1, 1);
    assertThat(store.purgeWindowsBefore(Instant.parse("2021-01-01T00:00:00Z"))).isPositive();
    assertThat(store.usage(old)).isEqualTo(BudgetUsage.ZERO);
  }
}
