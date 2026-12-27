package io.github.xeeshan16.enricher.cost;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.github.xeeshan16.enricher.MutableClock;
import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class TenantBudgetsTest {

  private final MutableClock clock = new MutableClock(Instant.parse("2026-10-24T10:00:00Z"));
  private final InMemoryBudgetStore store = new InMemoryBudgetStore();
  private final PriceTable prices = new PriceTable(Map.of("big", PriceTable.Price.of("2", "8")));

  private TenantBudgets budgets(BudgetLimit defaults, Map<String, BudgetLimit> tenants) {
    return new TenantBudgets(store, prices, BudgetPeriod.DAILY, defaults, tenants, clock);
  }

  private TenantBudgets waiting(BudgetLimit defaults, Duration contentionWait) {
    return new TenantBudgets(
        store, prices, BudgetPeriod.DAILY, defaults, Map.of(), clock, contentionWait);
  }

  private static BudgetDecision.Granted grant(BudgetDecision decision) {
    assertThat(decision).isInstanceOf(BudgetDecision.Granted.class);
    return (BudgetDecision.Granted) decision;
  }

  @Test
  void reservesTheEstimateAndSettlesToTheRealUsage() {
    TenantBudgets budgets = budgets(new BudgetLimit(10_000, -1), Map.of());

    BudgetDecision.Granted grant =
        (BudgetDecision.Granted) budgets.reserve("p", "acme", "big", new TokenUsage(300, 500));
    assertThat(budgets.usage("p", "acme")).isEqualTo(new BudgetUsage(800, 600 + 4000, 1));

    budgets.settle(grant, new TokenUsage(300, 40));
    assertThat(budgets.usage("p", "acme")).isEqualTo(new BudgetUsage(340, 600 + 320, 1));
  }

  @Test
  void deniesWhenTheEstimateDoesNotFitAndSaysWhenItResets() {
    TenantBudgets budgets = budgets(new BudgetLimit(1000, -1), Map.of());
    budgets.reserve("p", "acme", "big", new TokenUsage(400, 400));

    BudgetDecision decision = budgets.reserve("p", "acme", "big", new TokenUsage(100, 200));

    assertThat(decision).isInstanceOf(BudgetDecision.Denied.class);
    BudgetDecision.Denied denied = (BudgetDecision.Denied) decision;
    assertThat(denied.resetsAt()).isEqualTo(Instant.parse("2026-10-25T00:00:00Z"));
    assertThat(denied.usage().tokens()).isEqualTo(800);
    assertThat(denied.detail()).contains("acme").contains("1000 tokens");
  }

  @Test
  void costCapsApplyInMicroUsd() {
    // 1 USD cap; each call reserves 100 * 2 + 100_000 * 8 = 800_200 micro-USD.
    TenantBudgets budgets = budgets(new BudgetLimit(-1, 1_000_000), Map.of());
    assertThat(budgets.reserve("p", "t", "big", new TokenUsage(100, 100_000)))
        .isInstanceOf(BudgetDecision.Granted.class);
    assertThat(budgets.reserve("p", "t", "big", new TokenUsage(100, 100_000)))
        .isInstanceOf(BudgetDecision.Denied.class);
  }

  @Test
  void perTenantOverridesAndZeroCutsATenantOff() {
    TenantBudgets budgets =
        budgets(
            new BudgetLimit(100, -1),
            Map.of("vip", BudgetLimit.UNLIMITED, "blocked", new BudgetLimit(0, -1)));

    assertThat(budgets.reserve("p", "vip", "big", new TokenUsage(1_000_000, 0)))
        .isInstanceOf(BudgetDecision.Granted.class);
    assertThat(budgets.reserve("p", "blocked", "big", new TokenUsage(1, 0)))
        .isInstanceOf(BudgetDecision.Denied.class);
    assertThat(budgets.reserve("p", "other", "big", new TokenUsage(101, 0)))
        .isInstanceOf(BudgetDecision.Denied.class);
  }

  @Test
  void refundReturnsTheReservationAndTheCall() {
    TenantBudgets budgets = budgets(new BudgetLimit(1000, -1), Map.of());
    BudgetDecision.Granted grant =
        (BudgetDecision.Granted) budgets.reserve("p", "acme", "big", new TokenUsage(500, 500));

    budgets.refund(grant);

    assertThat(budgets.usage("p", "acme")).isEqualTo(BudgetUsage.ZERO);
    assertThat(budgets.reserve("p", "acme", "big", new TokenUsage(500, 500)))
        .isInstanceOf(BudgetDecision.Granted.class);
  }

  @Test
  void windowsResetAndPipelinesAreSeparate() {
    TenantBudgets budgets = budgets(new BudgetLimit(100, -1), Map.of());
    budgets.reserve("p", "acme", "big", new TokenUsage(100, 0));
    assertThat(budgets.reserve("p", "acme", "big", new TokenUsage(1, 0)))
        .isInstanceOf(BudgetDecision.Denied.class);
    assertThat(budgets.reserve("q", "acme", "big", new TokenUsage(100, 0)))
        .isInstanceOf(BudgetDecision.Granted.class);

    clock.advance(Duration.ofDays(1));
    assertThat(budgets.reserve("p", "acme", "big", new TokenUsage(100, 0)))
        .isInstanceOf(BudgetDecision.Granted.class);
  }

  @Test
  void concurrentReservationsNeverOverspend() throws Exception {
    TenantBudgets budgets = budgets(new BudgetLimit(10_000, -1), Map.of());
    AtomicInteger granted = new AtomicInteger();
    try (ExecutorService pool = Executors.newVirtualThreadPerTaskExecutor()) {
      List<Future<?>> futures = new ArrayList<>();
      for (int i = 0; i < 500; i++) {
        futures.add(
            pool.submit(
                () -> {
                  if (budgets.reserve("p", "acme", "big", new TokenUsage(60, 40))
                      instanceof BudgetDecision.Granted) {
                    granted.incrementAndGet();
                  }
                }));
      }
      for (Future<?> f : futures) {
        f.get(30, TimeUnit.SECONDS);
      }
    }
    assertThat(granted).hasValue(100);
    assertThat(budgets.usage("p", "acme").tokens()).isEqualTo(10_000);
  }

  @Test
  void waitsForItsOwnInFlightCallsInsteadOfDenying() throws Exception {
    TenantBudgets budgets = waiting(new BudgetLimit(1000, -1), Duration.ofSeconds(10));
    // Three calls in flight hold 900 of 1000 tokens at their worst case.
    BudgetDecision.Granted a = grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    BudgetDecision.Granted b = grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    assertThat(budgets.inFlight()).isEqualTo(3);

    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<BudgetDecision> fourth =
          pool.submit(() -> budgets.reserve("p", "acme", "big", new TokenUsage(100, 200)));
      Thread.sleep(150);
      assertThat(fourth).isNotDone();

      // a settles to 120 tokens: 720 used, still no room for another 300.
      budgets.settle(a, new TokenUsage(100, 20));
      Thread.sleep(150);
      assertThat(fourth).isNotDone();

      // b settles too: 540 used, so the fourth call fits.
      budgets.settle(b, new TokenUsage(100, 20));
      BudgetDecision granted = fourth.get(5, TimeUnit.SECONDS);
      assertThat(granted).isInstanceOf(BudgetDecision.Granted.class);
      // It waited through both sleeps above.
      assertThat(granted.waited()).isGreaterThanOrEqualTo(Duration.ofMillis(300));
    }
    assertThat(budgets.usage("p", "acme").tokens()).isEqualTo(120 + 120 + 300 + 300);
    assertThat(budgets.inFlight()).isEqualTo(2);
  }

  @Test
  void aRefundAlsoWakesAWaiter() throws Exception {
    TenantBudgets budgets = waiting(new BudgetLimit(1000, -1), Duration.ofSeconds(10));
    BudgetDecision.Granted held =
        grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 500)));

    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<BudgetDecision> next =
          pool.submit(() -> budgets.reserve("p", "acme", "big", new TokenUsage(100, 500)));
      Thread.sleep(100);
      assertThat(next).isNotDone();
      budgets.refund(held);
      assertThat(next.get(5, TimeUnit.SECONDS)).isInstanceOf(BudgetDecision.Granted.class);
    }
    assertThat(budgets.usage("p", "acme")).isEqualTo(new BudgetUsage(600, 200 + 4000, 1));
  }

  @Test
  void deniesAtOnceWhenTheTenantIsOutEvenWithoutItsInFlightCalls() {
    TenantBudgets budgets = waiting(new BudgetLimit(1000, -1), Duration.ofSeconds(30));
    // 800 tokens really spent, plus one call of 100 in flight.
    BudgetDecision.Granted spent =
        grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    budgets.settle(spent, new TokenUsage(300, 500));
    grant(budgets.reserve("p", "acme", "big", new TokenUsage(50, 50)));

    long start = System.nanoTime();
    BudgetDecision decision = budgets.reserve("p", "acme", "big", new TokenUsage(100, 200));

    assertThat(decision).isInstanceOf(BudgetDecision.Denied.class);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
    assertThat(((BudgetDecision.Denied) decision).usage().tokens()).isEqualTo(900);
    assertThat(decision.waited()).isZero();
  }

  @Test
  void givesUpAfterTheContentionWait() {
    TenantBudgets budgets = waiting(new BudgetLimit(1000, -1), Duration.ofMillis(200));
    grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 500))); // never settles

    long start = System.nanoTime();
    BudgetDecision decision = budgets.reserve("p", "acme", "big", new TokenUsage(100, 500));

    assertThat(decision).isInstanceOf(BudgetDecision.Denied.class);
    assertThat(Duration.ofNanos(System.nanoTime() - start))
        .isGreaterThanOrEqualTo(Duration.ofMillis(200));
    assertThat(decision.waited()).isGreaterThanOrEqualTo(Duration.ofMillis(200));
    assertThat(budgets.usage("p", "acme").tokens()).isEqualTo(600);
  }

  @Test
  void callsOfOtherTenantsAndOtherWindowsAreNotWaitedFor() {
    TenantBudgets budgets = waiting(new BudgetLimit(1000, -1), Duration.ofSeconds(30));
    grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 500))); // yesterday, in flight
    clock.advance(Duration.ofDays(1));
    grant(budgets.reserve("p", "globex", "big", new TokenUsage(100, 500))); // other tenant
    BudgetDecision.Granted today =
        grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 900)));
    budgets.settle(today, new TokenUsage(100, 900)); // today's window is really spent

    long start = System.nanoTime();
    BudgetDecision decision = budgets.reserve("p", "acme", "big", new TokenUsage(100, 500));

    assertThat(decision).isInstanceOf(BudgetDecision.Denied.class);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
    assertThat(budgets.inFlight()).isEqualTo(2);
  }

  @Test
  void rejectsANegativeContentionWait() {
    assertThatThrownBy(() -> waiting(BudgetLimit.UNLIMITED, Duration.ofMillis(-1)))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("contentionWait");
  }

  /** Shares counters but not reservations, like a custom store written before they existed. */
  private static final class CountersOnly implements BudgetStore {
    private final InMemoryBudgetStore counters = new InMemoryBudgetStore();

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

  /** One replica of a pipeline: its own {@link TenantBudgets} on a store shared with others. */
  private TenantBudgets replica(BudgetStore shared, Duration reservationTtl) {
    return new TenantBudgets(
        shared,
        prices,
        BudgetPeriod.DAILY,
        new BudgetLimit(1000, -1),
        Map.of(),
        clock,
        Duration.ofSeconds(10),
        reservationTtl);
  }

  private BudgetKey acmeToday() {
    return new BudgetKey("p", "acme", BudgetPeriod.DAILY.start(clock.instant()));
  }

  @Test
  void waitsForAnotherInstancesInFlightCallsWhenTheStoreSharesThem() throws Exception {
    TenantBudgets busy = replica(store, Duration.ofMinutes(4));
    TenantBudgets idle = replica(store, Duration.ofMinutes(4));
    // Another replica has three calls in flight holding 900 of 1000 tokens; this one has none.
    BudgetDecision.Granted a = grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    BudgetDecision.Granted b = grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    assertThat(idle.inFlight()).isZero();
    assertThat(store.inFlight(acmeToday())).contains(new BudgetUsage(900, 3 * 1800, 3));

    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<BudgetDecision> fromIdle =
          pool.submit(() -> idle.reserve("p", "acme", "big", new TokenUsage(100, 200)));
      Thread.sleep(150);
      assertThat(fromIdle).isNotDone();

      // The other replica's calls settle to 120 tokens each: 540 used, so the call fits.
      busy.settle(a, new TokenUsage(100, 20));
      busy.settle(b, new TokenUsage(100, 20));
      assertThat(fromIdle.get(5, TimeUnit.SECONDS)).isInstanceOf(BudgetDecision.Granted.class);
    }
    assertThat(idle.inFlight()).isEqualTo(1);
    assertThat(store.inFlight(acmeToday()).orElseThrow().calls()).isEqualTo(2);
    assertThat(store.usage(acmeToday()).tokens()).isEqualTo(120 + 120 + 300 + 300);
  }

  @Test
  void anotherInstancesCallsCountAsSpendWhenTheStoreDoesNotShareThem() {
    CountersOnly counters = new CountersOnly();
    TenantBudgets busy = replica(counters, Duration.ofMinutes(4));
    TenantBudgets idle = replica(counters, Duration.ofMinutes(4));
    for (int i = 0; i < 3; i++) {
      grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    }

    long start = System.nanoTime();
    BudgetDecision decision = idle.reserve("p", "acme", "big", new TokenUsage(100, 200));

    // Nothing this replica could wait for: denied at once, as before reservations were shared.
    assertThat(decision).isInstanceOf(BudgetDecision.Denied.class);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
  }

  @Test
  void reservationsOfAnInstanceThatDiedStopHoldingOthersUpAfterTheirTtl() {
    InMemoryBudgetStore shared = new InMemoryBudgetStore(clock);
    TenantBudgets died = replica(shared, Duration.ofMinutes(1));
    for (int i = 0; i < 3; i++) {
      grant(died.reserve("p", "acme", "big", new TokenUsage(100, 200))); // never settled
    }
    TenantBudgets alive = replica(shared, Duration.ofMinutes(1));
    clock.advance(Duration.ofMinutes(2));

    long start = System.nanoTime();
    BudgetDecision decision = alive.reserve("p", "acme", "big", new TokenUsage(100, 200));

    assertThat(decision).isInstanceOf(BudgetDecision.Denied.class);
    assertThat(Duration.ofNanos(System.nanoTime() - start)).isLessThan(Duration.ofSeconds(5));
    // Their worst-case charges stay: the calls may have been made and paid for.
    assertThat(alive.usage("p", "acme").tokens()).isEqualTo(900);
    assertThat(shared.inFlight(acmeToday())).contains(BudgetUsage.ZERO);
  }

  @Test
  void refundEndsTheReservationInTheStore() {
    TenantBudgets budgets = waiting(new BudgetLimit(1000, -1), Duration.ofSeconds(1));
    BudgetDecision.Granted g = grant(budgets.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    assertThat(g.reservation()).isNotNull();

    budgets.refund(g);

    assertThat(store.inFlight(acmeToday())).contains(BudgetUsage.ZERO);
    assertThat(store.usage(acmeToday())).isEqualTo(BudgetUsage.ZERO);
  }

  @Test
  void rejectsANonPositiveReservationTtl() {
    assertThatThrownBy(() -> replica(store, Duration.ZERO))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("reservationTtl");
  }

  /**
   * 16 workers (the default {@code max-in-flight}) drain a backlog of 300 records of one tenant
   * with a 20,000-token cap. Each call reserves 612 tokens (100 prompt + a 512 output cap) and
   * really uses 160. At most 122 calls can ever fit: the last one needs 121 * 160 + 612 <= 20,000.
   */
  @Test
  void inFlightReservationsNoLongerDeferRecordsThatFit() throws Exception {
    Simulation denying = simulate(Duration.ZERO);
    Simulation waiting = simulate(Duration.ofSeconds(10));
    System.out.println("budget-contention: wait=0s " + denying);
    System.out.println("budget-contention: wait=10s " + waiting);

    assertThat(waiting.granted()).isEqualTo(122);
    assertThat(waiting.tokens()).isEqualTo(122 * 160);
    assertThat(denying.granted()).isLessThanOrEqualTo(waiting.granted());
    assertThat(denying.tokens()).isLessThanOrEqualTo(20_000);
  }

  record Simulation(int granted, int deferred, long tokens, long millis) {
    @Override
    public String toString() {
      return "granted="
          + granted
          + " deferred="
          + deferred
          + " tokens="
          + tokens
          + "/20000 elapsed="
          + millis
          + "ms";
    }
  }

  private Simulation simulate(Duration contentionWait) throws Exception {
    TenantBudgets budgets =
        new TenantBudgets(
            new InMemoryBudgetStore(),
            new PriceTable(Map.of()),
            BudgetPeriod.DAILY,
            new BudgetLimit(20_000, -1),
            Map.of(),
            clock,
            contentionWait);
    AtomicInteger next = new AtomicInteger();
    AtomicInteger granted = new AtomicInteger();
    AtomicInteger deferred = new AtomicInteger();
    long start = System.nanoTime();
    try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
      List<Future<?>> workers = new ArrayList<>();
      for (int w = 0; w < 16; w++) {
        workers.add(
            pool.submit(
                () -> {
                  while (next.getAndIncrement() < 300) {
                    BudgetDecision d = budgets.reserve("p", "acme", "m", new TokenUsage(100, 512));
                    if (d instanceof BudgetDecision.Granted g) {
                      granted.incrementAndGet();
                      Thread.sleep(20); // the provider call
                      budgets.settle(g, new TokenUsage(100, 60));
                    } else {
                      deferred.incrementAndGet();
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> f : workers) {
        f.get(60, TimeUnit.SECONDS);
      }
    }
    long millis = (System.nanoTime() - start) / 1_000_000;
    assertThat(budgets.inFlight()).isZero();
    return new Simulation(
        granted.get(), deferred.get(), budgets.usage("p", "acme").tokens(), millis);
  }

  /**
   * The same backlog drained by two replicas sharing one store: one runs 15 workers, the other 1
   * (its partitions are quieter). The quiet replica often has nothing of its own in flight when it
   * asks, so without shared reservations it is denied whenever the busy replica's calls hold the
   * budget, and its records are deferred while the tenant still has room.
   */
  @Test
  void otherInstancesInFlightCallsNoLongerDeferRecordsThatFit() throws Exception {
    Simulation countersOnly = simulateReplicas(new CountersOnly());
    Simulation shared = simulateReplicas(new InMemoryBudgetStore());
    System.out.println("budget-replicas: reservations not shared " + countersOnly);
    System.out.println("budget-replicas: reservations shared " + shared);

    assertThat(shared.granted()).isEqualTo(122);
    assertThat(shared.tokens()).isEqualTo(122 * 160);
    assertThat(countersOnly.granted()).isLessThanOrEqualTo(shared.granted());
    assertThat(countersOnly.tokens()).isLessThanOrEqualTo(20_000);
  }

  private Simulation simulateReplicas(BudgetStore shared) throws Exception {
    TenantBudgets[] replicas = new TenantBudgets[2];
    for (int i = 0; i < replicas.length; i++) {
      replicas[i] =
          new TenantBudgets(
              shared,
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
    long start = System.nanoTime();
    try (ExecutorService pool = Executors.newFixedThreadPool(16)) {
      List<Future<?>> workers = new ArrayList<>();
      for (int w = 0; w < 16; w++) {
        TenantBudgets budgets = replicas[w == 0 ? 1 : 0];
        workers.add(
            pool.submit(
                () -> {
                  while (next.getAndIncrement() < 300) {
                    BudgetDecision d = budgets.reserve("p", "acme", "m", new TokenUsage(100, 512));
                    if (d instanceof BudgetDecision.Granted g) {
                      granted.incrementAndGet();
                      Thread.sleep(20); // the provider call
                      budgets.settle(g, new TokenUsage(100, 60));
                    } else {
                      deferred.incrementAndGet();
                    }
                  }
                  return null;
                }));
      }
      for (Future<?> f : workers) {
        f.get(60, TimeUnit.SECONDS);
      }
    }
    long millis = (System.nanoTime() - start) / 1_000_000;
    assertThat(replicas[0].inFlight() + replicas[1].inFlight()).isZero();
    return new Simulation(
        granted.get(), deferred.get(), replicas[0].usage("p", "acme").tokens(), millis);
  }

  /**
   * A shared in-memory store whose release feed the test drives by hand: notices are published only
   * when the test says so, {@link #live} can be switched off, and every query is counted, so a test
   * can see when a waiter asks the store again.
   */
  private static final class HandFedStore implements BudgetStore {
    final InMemoryBudgetStore inner;
    final ReleaseListeners listeners = new ReleaseListeners();
    final AtomicInteger reserveAttempts = new AtomicInteger();
    volatile boolean live = true;
    final BudgetReleaseFeed feed =
        new BudgetReleaseFeed() {
          @Override
          public String tokenOf(BudgetKey key) {
            return key.tenant();
          }

          @Override
          public Subscription subscribe(Listener listener) {
            return listeners.add(listener);
          }

          @Override
          public boolean live() {
            return live;
          }
        };

    HandFedStore(Clock clock) {
      inner = new InMemoryBudgetStore(clock, false);
    }

    @Override
    public boolean tryCharge(BudgetKey key, long tokens, long costMicros, BudgetLimit limit) {
      return inner.tryCharge(key, tokens, costMicros, limit);
    }

    @Override
    public boolean tryReserve(
        BudgetKey key, UUID id, long t, long c, BudgetLimit limit, Duration ttl) {
      reserveAttempts.incrementAndGet();
      return inner.tryReserve(key, id, t, c, limit, ttl);
    }

    @Override
    public void settleReservation(BudgetKey key, UUID id, long t, long c, long n) {
      inner.settleReservation(key, id, t, c, n);
    }

    @Override
    public Optional<BudgetUsage> inFlight(BudgetKey key) {
      return inner.inFlight(key);
    }

    @Override
    public Optional<BudgetReleaseFeed> releaseFeed() {
      return Optional.of(feed);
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

  @Test
  void aNoticeForItsKeyWakesAWaiterAndOthersDoNot() throws Exception {
    HandFedStore shared = new HandFedStore(clock);
    TenantBudgets busy = replica(shared, Duration.ofMinutes(4));
    TenantBudgets idle = replica(shared, Duration.ofMinutes(4));
    BudgetDecision.Granted held = grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 800)));
    assertThat(shared.listeners.isEmpty()).isTrue(); // nobody waited yet: nothing subscribed

    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<BudgetDecision> waiting =
          pool.submit(() -> idle.reserve("p", "acme", "big", new TokenUsage(100, 800)));
      Thread.sleep(150);
      assertThat(waiting).isNotDone();
      assertThat(shared.listeners.isEmpty()).isFalse();
      // Refused once, watched, refused again; then it sleeps until its safety poll.
      int asked = shared.reserveAttempts.get();
      assertThat(asked).isEqualTo(3);

      shared.listeners.publish("globex"); // another tenant's release
      Thread.sleep(150);
      assertThat(shared.reserveAttempts.get()).isEqualTo(asked);

      shared.listeners.publish("acme"); // freed nothing yet: it asks once and waits again
      Thread.sleep(150);
      assertThat(shared.reserveAttempts.get()).isEqualTo(asked + 1);
      assertThat(waiting).isNotDone();

      // The settle on the other replica is only seen through the notice that follows it.
      shared.settleReservation(
          held.key(), held.reservation(), 100 - held.tokens(), -held.costMicros(), 0);
      long noticeAt = System.nanoTime();
      shared.listeners.publish("acme");
      BudgetDecision decision = waiting.get(5, TimeUnit.SECONDS);
      assertThat(decision).isInstanceOf(BudgetDecision.Granted.class);
      assertThat(Duration.ofNanos(System.nanoTime() - noticeAt))
          .isLessThan(Duration.ofMillis(TenantBudgets.FEED_SAFETY_POLL_MILLIS / 2));
    }
  }

  @Test
  void aWaiterWithALiveFeedStillAsksAtItsSafetyPoll() throws Exception {
    HandFedStore shared = new HandFedStore(clock);
    TenantBudgets busy = replica(shared, Duration.ofMinutes(4));
    TenantBudgets idle = replica(shared, Duration.ofMinutes(4));
    BudgetDecision.Granted held = grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 800)));

    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<BudgetDecision> waiting =
          pool.submit(() -> idle.reserve("p", "acme", "big", new TokenUsage(100, 800)));
      Thread.sleep(150);
      // A release whose notice is lost.
      shared.settleReservation(
          held.key(), held.reservation(), 100 - held.tokens(), -held.costMicros(), 0);
      BudgetDecision decision = waiting.get(5, TimeUnit.SECONDS);
      assertThat(decision).isInstanceOf(BudgetDecision.Granted.class);
      assertThat(decision.waited())
          .isGreaterThanOrEqualTo(Duration.ofMillis(TenantBudgets.FEED_SAFETY_POLL_MILLIS));
    }
  }

  @Test
  void whileTheFeedIsDownAWaiterPolls() throws Exception {
    HandFedStore shared = new HandFedStore(clock);
    shared.live = false;
    TenantBudgets busy = replica(shared, Duration.ofMinutes(4));
    TenantBudgets idle = replica(shared, Duration.ofMinutes(4));
    grant(busy.reserve("p", "acme", "big", new TokenUsage(100, 800)));

    try (ExecutorService pool = Executors.newSingleThreadExecutor()) {
      Future<BudgetDecision> waiting =
          pool.submit(() -> idle.reserve("p", "acme", "big", new TokenUsage(100, 800)));
      Thread.sleep(700);
      // Polls at 20, 40, 80, 160 and 250 ms after the first two attempts: well above the one
      // attempt a live feed would make in that time.
      assertThat(shared.reserveAttempts.get()).isGreaterThanOrEqualTo(6);
      assertThat(waiting).isNotDone();
      waiting.cancel(true);
    }
  }

  @Test
  void anInMemoryStoreSharedByReplicasAnnouncesItsReleases() throws Exception {
    InMemoryBudgetStore shared = new InMemoryBudgetStore(clock);
    BudgetReleaseFeed feed = shared.releaseFeed().orElseThrow();
    List<String> tokens = new CopyOnWriteArrayList<>();
    feed.subscribe(tokens::add);
    TenantBudgets one = replica(shared, Duration.ofMinutes(4));

    BudgetDecision.Granted g = grant(one.reserve("p", "acme", "big", new TokenUsage(100, 200)));
    assertThat(tokens).isEmpty();
    one.settle(g, new TokenUsage(100, 20));

    assertThat(feed.live()).isTrue();
    assertThat(tokens).containsExactly(feed.tokenOf(acmeToday()));
    assertThat(new InMemoryBudgetStore(clock, false).releaseFeed()).isEmpty();
  }
}
