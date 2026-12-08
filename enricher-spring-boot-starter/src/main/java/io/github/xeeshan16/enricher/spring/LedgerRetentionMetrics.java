package io.github.xeeshan16.enricher.spring;

import io.github.xeeshan16.enricher.ledger.LedgerRetention;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Meters for {@link LedgerRetention} runs.
 *
 * <ul>
 *   <li>{@code enricher.ledger.purged} (by {@code kind}: {@code completed_results}, {@code
 *       expired_leases}, {@code budget_windows}): rows removed.
 *   <li>{@code enricher.ledger.purge.failures} (by {@code kind}): purges that failed.
 *   <li>{@code enricher.ledger.purge} (by {@code outcome}: {@code success}, {@code failure}): how
 *       long runs take.
 *   <li>{@code enricher.ledger.purge.last.success}: when the last fully successful run started, in
 *       seconds since the epoch ({@code 0} before the first), to alert on a purge that stopped
 *       working while the tables keep growing.
 * </ul>
 */
public final class LedgerRetentionMetrics implements LedgerRetention.Listener {

  private final MeterRegistry registry;
  private final Map<LedgerRetention.Kind, Counter> purged =
      new EnumMap<>(LedgerRetention.Kind.class);
  private final Map<LedgerRetention.Kind, Counter> failures =
      new EnumMap<>(LedgerRetention.Kind.class);
  private final AtomicLong lastSuccess = new AtomicLong();

  public LedgerRetentionMetrics(MeterRegistry registry) {
    this.registry = Objects.requireNonNull(registry, "registry");
    for (LedgerRetention.Kind kind : LedgerRetention.Kind.values()) {
      purged.put(
          kind,
          Counter.builder("enricher.ledger.purged")
              .description("Rows removed by the ledger retention")
              .tag("kind", kind.tag())
              .register(registry));
      failures.put(
          kind,
          Counter.builder("enricher.ledger.purge.failures")
              .description("Ledger retention purges that failed")
              .tag("kind", kind.tag())
              .register(registry));
    }
    Gauge.builder("enricher.ledger.purge.last.success", lastSuccess, AtomicLong::doubleValue)
        .description("Start of the last ledger retention run without failures")
        .baseUnit("seconds")
        .register(registry);
  }

  @Override
  public void onRun(LedgerRetention.Report report) {
    report.removed().forEach((kind, rows) -> purged.get(kind).increment(rows));
    report.failures().keySet().forEach(kind -> failures.get(kind).increment());
    Timer.builder("enricher.ledger.purge")
        .description("Ledger retention runs")
        .tag("outcome", report.failed() ? "failure" : "success")
        .register(registry)
        .record(report.took());
    if (!report.failed()) {
      lastSuccess.set(report.ranAt().getEpochSecond());
    }
  }
}
