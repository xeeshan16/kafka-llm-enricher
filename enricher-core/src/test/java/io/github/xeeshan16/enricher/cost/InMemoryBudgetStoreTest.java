package io.github.xeeshan16.enricher.cost;

import static org.assertj.core.api.Assertions.assertThat;

import io.github.xeeshan16.enricher.MutableClock;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class InMemoryBudgetStoreTest {

  private final MutableClock clock = new MutableClock(Instant.parse("2026-10-24T10:00:00Z"));
  private final InMemoryBudgetStore store = new InMemoryBudgetStore(clock);
  private final BudgetKey key = new BudgetKey("p", "acme", Instant.parse("2026-10-24T00:00:00Z"));
  private final BudgetLimit cap = new BudgetLimit(1000, -1);

  @Test
  void aReservationIsChargedAndInFlightUntilSettled() {
    UUID a = UUID.randomUUID();
    UUID b = UUID.randomUUID();
    assertThat(store.tryReserve(key, a, 300, 30, cap, Duration.ofMinutes(1))).isTrue();
    assertThat(store.tryReserve(key, b, 300, 30, cap, Duration.ofMinutes(1))).isTrue();
    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(600, 60, 2));
    assertThat(store.inFlight(key)).contains(new BudgetUsage(600, 60, 2));

    store.settleReservation(key, a, -200, -20, 0);

    assertThat(store.usage(key)).isEqualTo(new BudgetUsage(400, 40, 2));
    assertThat(store.inFlight(key)).contains(new BudgetUsage(300, 30, 1));
  }

  @Test
  void aRefusedReservationRecordsNothing() {
    assertThat(store.tryReserve(key, UUID.randomUUID(), 900, 0, cap, Duration.ofMinutes(1)))
        .isTrue();
    assertThat(store.tryReserve(key, UUID.randomUUID(), 200, 0, cap, Duration.ofMinutes(1)))
        .isFalse();
    assertThat(store.inFlight(key).orElseThrow().calls()).isEqualTo(1);
    assertThat(store.usage(key).tokens()).isEqualTo(900);
  }

  @Test
  void anExpiredReservationIsNoLongerInFlightButStaysCharged() {
    store.tryReserve(key, UUID.randomUUID(), 300, 0, cap, Duration.ofSeconds(30));
    clock.advance(Duration.ofSeconds(31));

    assertThat(store.inFlight(key)).contains(BudgetUsage.ZERO);
    assertThat(store.usage(key).tokens()).isEqualTo(300);
  }

  @Test
  void settlingAnUnknownReservationOnlyAdjusts() {
    store.tryCharge(key, 300, 0, cap);
    store.settleReservation(key, UUID.randomUUID(), -100, 0, 0);
    assertThat(store.usage(key).tokens()).isEqualTo(200);
    assertThat(store.inFlight(key)).contains(BudgetUsage.ZERO);
  }

  @Test
  void otherKeysAreNotCounted() {
    BudgetKey other = new BudgetKey("p", "globex", key.periodStart());
    store.tryReserve(other, UUID.randomUUID(), 300, 0, cap, Duration.ofMinutes(1));
    assertThat(store.inFlight(key)).contains(BudgetUsage.ZERO);
    assertThat(store.inFlight(other).orElseThrow().calls()).isEqualTo(1);
  }

  @Test
  void purgingAWindowDropsItsReservations() {
    BudgetKey old = new BudgetKey("p", "acme", Instant.parse("2026-10-01T00:00:00Z"));
    store.tryReserve(old, UUID.randomUUID(), 300, 0, cap, Duration.ofDays(60));
    store.tryReserve(key, UUID.randomUUID(), 300, 0, cap, Duration.ofDays(60));

    assertThat(store.purgeWindowsBefore(Instant.parse("2026-10-24T00:00:00Z"))).isEqualTo(1);

    assertThat(store.inFlight(old)).contains(BudgetUsage.ZERO);
    assertThat(store.inFlight(key).orElseThrow().calls()).isEqualTo(1);
  }
}
