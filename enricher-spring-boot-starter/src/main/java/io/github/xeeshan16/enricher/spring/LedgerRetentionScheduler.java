package io.github.xeeshan16.enricher.spring;

import io.github.xeeshan16.enricher.ledger.LedgerRetention;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.SmartLifecycle;

/**
 * Runs {@link LedgerRetention} on a fixed delay in a daemon thread of its own, from the start of
 * the application context until it closes.
 *
 * <p>It does not rely on {@code @EnableScheduling}, so it works whether or not the application
 * turned on Spring's scheduler. A run that fails is logged and reported to the listeners; the next
 * run happens on schedule. Every instance may run it: purges are idempotent and skip rows other
 * instances are deleting.
 */
public final class LedgerRetentionScheduler implements SmartLifecycle {

  private static final Logger log = LoggerFactory.getLogger(LedgerRetentionScheduler.class);

  private final LedgerRetention retention;
  private final Duration interval;
  private final Duration initialDelay;
  private final Supplier<List<LedgerRetention.Listener>> listeners;
  private final Object lock = new Object();
  private ScheduledExecutorService executor;

  /**
   * @param interval pause between the end of one run and the start of the next
   * @param initialDelay wait before the first run
   * @param listeners resolved on every run, so listeners defined after this bean are included
   */
  public LedgerRetentionScheduler(
      LedgerRetention retention,
      Duration interval,
      Duration initialDelay,
      Supplier<List<LedgerRetention.Listener>> listeners) {
    this.retention = Objects.requireNonNull(retention, "retention");
    this.interval = Objects.requireNonNull(interval, "interval");
    this.initialDelay = Objects.requireNonNull(initialDelay, "initialDelay");
    this.listeners = Objects.requireNonNull(listeners, "listeners");
    if (interval.isNegative() || interval.isZero()) {
      throw new IllegalArgumentException(
          "enricher.ledger.retention.interval must be positive: " + interval);
    }
    if (initialDelay.isNegative()) {
      throw new IllegalArgumentException(
          "enricher.ledger.retention.initial-delay must not be negative: " + initialDelay);
    }
  }

  public LedgerRetention retention() {
    return retention;
  }

  public Duration interval() {
    return interval;
  }

  /** Runs the purge now, on the calling thread, and tells the listeners. */
  public LedgerRetention.Report runOnce() {
    LedgerRetention.Report report = retention.run();
    for (LedgerRetention.Listener listener : listeners.get()) {
      try {
        listener.onRun(report);
      } catch (RuntimeException e) {
        log.warn("ledger retention listener {} failed: {}", listener, e.toString());
      }
    }
    return report;
  }

  private void runScheduled() {
    try {
      runOnce();
    } catch (RuntimeException e) {
      // A scheduled task that throws is never run again; keep the schedule alive.
      log.warn("ledger retention run failed; trying again in {}: {}", interval, e.toString());
    }
  }

  @Override
  public void start() {
    synchronized (lock) {
      if (executor != null) {
        return;
      }
      executor =
          Executors.newSingleThreadScheduledExecutor(
              task -> {
                Thread thread = new Thread(task, "enricher-ledger-retention");
                thread.setDaemon(true);
                return thread;
              });
      executor.scheduleWithFixedDelay(
          this::runScheduled, initialDelay.toMillis(), interval.toMillis(), TimeUnit.MILLISECONDS);
    }
  }

  @Override
  public void stop() {
    ScheduledExecutorService stopping;
    synchronized (lock) {
      stopping = executor;
      executor = null;
    }
    if (stopping == null) {
      return;
    }
    stopping.shutdownNow();
    try {
      if (!stopping.awaitTermination(10, TimeUnit.SECONDS)) {
        log.warn("ledger retention did not stop within 10 s");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  @Override
  public boolean isRunning() {
    synchronized (lock) {
      return executor != null;
    }
  }
}
