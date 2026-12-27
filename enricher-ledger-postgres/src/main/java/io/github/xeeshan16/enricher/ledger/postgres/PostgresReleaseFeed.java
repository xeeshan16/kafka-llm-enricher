package io.github.xeeshan16.enricher.ledger.postgres;

import io.github.xeeshan16.enricher.cost.BudgetKey;
import io.github.xeeshan16.enricher.cost.BudgetReleaseFeed;
import io.github.xeeshan16.enricher.cost.ReleaseListeners;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.HexFormat;
import java.util.Objects;
import javax.sql.DataSource;
import org.postgresql.PGConnection;
import org.postgresql.PGNotification;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link BudgetReleaseFeed} on PostgreSQL {@code LISTEN} / {@code NOTIFY}.
 *
 * <p>{@link PostgresBudgetStore} sends {@code NOTIFY} on channel {@value #CHANNEL} in the same
 * statement that ends a reservation, so the notice is delivered when that statement commits and
 * never before the release is visible. The payload is {@link #tokenOf}: a hash of the budget key,
 * so tenant ids are not broadcast to every session that can {@code LISTEN}.
 *
 * <p>The feed holds one connection from the {@link DataSource} for as long as it runs (with a pool,
 * one of its connections), on a daemon thread started by the first {@link #subscribe}. A lost
 * connection is reopened with a backoff up to {@value #MAX_BACKOFF_MILLIS} ms; meanwhile {@link
 * #live} is false and waiters poll, and after reconnecting every waiter is woken once, since
 * notices sent while nobody listened are gone. An idle connection is checked every {@value
 * #CHECK_MILLIS} ms, so a connection the network dropped without telling anyone is noticed.
 *
 * <p>{@code LISTEN} needs a session of its own: behind PgBouncer in transaction or statement
 * pooling mode it silently receives nothing. Turn the feed off there ({@code
 * enricher.budgets.release-notifications=false}); waiters then poll.
 */
public final class PostgresReleaseFeed implements BudgetReleaseFeed, AutoCloseable {

  /** The channel releases are announced on. */
  public static final String CHANNEL = "enricher_budget_released";

  private static final Logger log = LoggerFactory.getLogger(PostgresReleaseFeed.class);

  static final int RECEIVE_MILLIS = 500;
  static final long CHECK_MILLIS = 30_000;
  static final long MIN_BACKOFF_MILLIS = 100;
  static final long MAX_BACKOFF_MILLIS = 5_000;

  private final DataSource dataSource;
  private final ReleaseListeners listeners = new ReleaseListeners();
  private final Object startLock = new Object();
  private volatile boolean live;
  private volatile boolean closed;
  private Thread thread; // guarded by startLock

  public PostgresReleaseFeed(DataSource dataSource) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
  }

  /** The first 32 hex digits of SHA-256 over pipeline, tenant and window start. */
  @Override
  public String tokenOf(BudgetKey key) {
    String id = key.pipeline() + '\0' + key.tenant() + '\0' + key.periodStart().toEpochMilli();
    try {
      byte[] digest =
          MessageDigest.getInstance("SHA-256").digest(id.getBytes(StandardCharsets.UTF_8));
      return HexFormat.of().formatHex(digest, 0, 16);
    } catch (NoSuchAlgorithmException e) {
      throw new IllegalStateException("SHA-256 is not available", e);
    }
  }

  @Override
  public Subscription subscribe(Listener listener) {
    Subscription subscription = listeners.add(listener);
    synchronized (startLock) {
      if (closed) {
        throw new IllegalStateException("release feed is closed");
      }
      if (thread == null) {
        thread =
            Thread.ofPlatform()
                .daemon()
                .name("enricher-budget-releases")
                .start(this::listenUntilClosed);
      }
    }
    return subscription;
  }

  @Override
  public boolean live() {
    return live && !closed;
  }

  /** Stops listening and closes the connection, within about {@value #RECEIVE_MILLIS} ms. */
  @Override
  public void close() {
    Thread running;
    synchronized (startLock) {
      closed = true;
      running = thread;
    }
    live = false;
    if (running != null && running != Thread.currentThread()) {
      try {
        running.join(4L * RECEIVE_MILLIS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  private void listenUntilClosed() {
    long backoff = MIN_BACKOFF_MILLIS;
    boolean failedBefore = false;
    while (!closed) {
      try (Connection c = dataSource.getConnection()) {
        listen(c);
        if (failedBefore) {
          log.info("budget release notices: listening again on {}", CHANNEL);
          failedBefore = false;
        }
        backoff = MIN_BACKOFF_MILLIS;
        receive(c);
      } catch (SQLException | RuntimeException e) {
        live = false;
        if (closed) {
          break;
        }
        if (failedBefore) {
          log.debug("budget release notices: still not listening ({})", e.toString());
        } else {
          log.warn(
              "budget release notices: not listening on {} ({}); waiting records poll until it is"
                  + " back",
              CHANNEL,
              e.toString());
          failedBefore = true;
        }
        if (!sleep(backoff)) {
          break;
        }
        backoff = Math.min(MAX_BACKOFF_MILLIS, backoff * 2);
      }
    }
    live = false;
  }

  private void listen(Connection c) throws SQLException {
    if (!c.getAutoCommit()) {
      c.setAutoCommit(true);
    }
    try (Statement st = c.createStatement()) {
      st.execute("LISTEN " + CHANNEL);
    }
    live = true;
    // Notices sent while nobody listened are gone: let every waiter look once.
    listeners.publish(null);
  }

  private void receive(Connection c) throws SQLException {
    PGConnection pg = c.unwrap(PGConnection.class);
    long lastCheck = System.nanoTime();
    while (!closed) {
      PGNotification[] notices = pg.getNotifications(RECEIVE_MILLIS);
      if (notices != null && notices.length > 0) {
        for (PGNotification n : notices) {
          if (CHANNEL.equals(n.getName())) {
            listeners.publish(n.getParameter());
          }
        }
        lastCheck = System.nanoTime();
      } else if (System.nanoTime() - lastCheck > CHECK_MILLIS * 1_000_000L) {
        try (Statement st = c.createStatement()) {
          st.setQueryTimeout(5);
          st.execute("SELECT 1");
        }
        lastCheck = System.nanoTime();
      }
    }
  }

  private static boolean sleep(long millis) {
    try {
      Thread.sleep(millis);
      return true;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return false;
    }
  }
}
