package io.github.xeeshan16.enricher.ledger.postgres;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.xeeshan16.enricher.cost.BudgetDecision;
import io.github.xeeshan16.enricher.cost.BudgetKey;
import io.github.xeeshan16.enricher.cost.BudgetLimit;
import io.github.xeeshan16.enricher.cost.BudgetPeriod;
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
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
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
   * deferring records that fit.
   */
  @Test
  void replicasWaitForEachOthersInFlightCallsOnPostgres() throws Exception {
    int[] countersOnly = drainReplicas(new CountersOnly(new PostgresBudgetStore(dataSource)));
    int[] shared = drainReplicas(new PostgresBudgetStore(dataSource));
    System.out.println(
        "budget: replicas, reservations not shared granted="
            + countersOnly[0]
            + " deferred="
            + countersOnly[1]
            + " tokens="
            + countersOnly[2]
            + "/20000");
    System.out.println(
        "budget: replicas, reservations shared granted="
            + shared[0]
            + " deferred="
            + shared[1]
            + " tokens="
            + shared[2]
            + "/20000");
    assertThat(shared[0]).isEqualTo(122);
    assertThat(shared[2]).isEqualTo(122 * 160);
    assertThat(countersOnly[0]).isLessThanOrEqualTo(shared[0]);
    assertThat(countersOnly[2]).isLessThanOrEqualTo(20_000);
  }

  /** Returns granted, deferred and tokens spent. */
  private static int[] drainReplicas(BudgetStore shared) throws Exception {
    Clock clock = Clock.fixed(Instant.parse("2026-10-24T12:00:00Z"), ZoneOffset.UTC);
    String tenant = "replicas-" + UUID.randomUUID();
    TenantBudgets[] replicas = new TenantBudgets[2];
    for (int i = 0; i < replicas.length; i++) {
      // Each replica is its own instance with its own store object, as in two JVMs.
      replicas[i] =
          new TenantBudgets(
              i == 0 ? shared : copyOf(shared),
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
    try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
      List<Future<?>> workers = new ArrayList<>();
      for (int w = 0; w < 16; w++) {
        TenantBudgets budgets = replicas[w == 0 ? 1 : 0];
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
    assertThat(replicas[0].inFlight() + replicas[1].inFlight()).isZero();
    return new int[] {
      granted.get(), deferred.get(), (int) replicas[0].usage("triage", tenant).tokens()
    };
  }

  private static BudgetStore copyOf(BudgetStore store) {
    return store instanceof CountersOnly
        ? new CountersOnly(new PostgresBudgetStore(dataSource))
        : new PostgresBudgetStore(dataSource);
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
