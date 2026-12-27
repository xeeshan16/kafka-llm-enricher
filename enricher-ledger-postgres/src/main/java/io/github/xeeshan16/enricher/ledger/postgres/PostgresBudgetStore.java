package io.github.xeeshan16.enricher.ledger.postgres;

import io.github.xeeshan16.enricher.cost.BudgetKey;
import io.github.xeeshan16.enricher.cost.BudgetLimit;
import io.github.xeeshan16.enricher.cost.BudgetReleaseFeed;
import io.github.xeeshan16.enricher.cost.BudgetStore;
import io.github.xeeshan16.enricher.cost.BudgetUsage;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * {@link BudgetStore} on PostgreSQL, so every instance of a pipeline charges the same counters and
 * a tenant's cap holds across replicas.
 *
 * <p>{@link #tryCharge} is one {@code INSERT .. ON CONFLICT DO UPDATE .. WHERE} statement: the row
 * lock taken by the upsert serialises concurrent charges of one tenant, and the {@code WHERE}
 * clause sees the latest committed counters, so a charge that would cross the cap updates nothing.
 * The first charge of a window inserts the row; that case is checked against the cap before the
 * statement runs.
 *
 * <p>Reservations are tracked in {@code enricher_budget_reservations}: {@link #tryReserve} adds the
 * reservation row in the same statement as the charge (a data-modifying CTE), and {@link
 * #settleReservation} deletes it in the same statement as the settle, so no instance ever sees a
 * reservation without its charge. {@link #inFlight} sums the rows of a window that have not
 * expired; expiry is judged by the database clock, so instances with skewed clocks agree.
 *
 * <p>With release notifications on (the default), the statements that end a reservation also send
 * {@code NOTIFY} on {@value PostgresReleaseFeed#CHANNEL}, and {@link #releaseFeed} listens for
 * them, so a record waiting on another replica's calls is woken when they settle instead of polling
 * {@link #inFlight}. {@link #close} stops the listener.
 *
 * <p>Uses the tables created by {@link LedgerSchema#migrate} ({@code V2__tenant_budget_usage.sql},
 * {@code V4__budget_reservations.sql}).
 */
public final class PostgresBudgetStore implements BudgetStore, AutoCloseable {

  private static final String TRY_CHARGE =
      """
      INSERT INTO enricher_budget_usage AS u (pipeline, tenant, period_start, tokens, cost_micros, calls)
      VALUES (?, ?, ?, ?, ?, 1)
      ON CONFLICT (pipeline, tenant, period_start) DO UPDATE
          SET tokens = u.tokens + EXCLUDED.tokens,
              cost_micros = u.cost_micros + EXCLUDED.cost_micros,
              calls = u.calls + 1,
              updated_at = clock_timestamp()
          WHERE (? < 0 OR u.tokens + EXCLUDED.tokens <= ?)
            AND (? < 0 OR u.cost_micros + EXCLUDED.cost_micros <= ?)
      """;

  private static final String TRY_RESERVE =
      """
      WITH charged AS (
          INSERT INTO enricher_budget_usage AS u (pipeline, tenant, period_start, tokens, cost_micros, calls)
          VALUES (?, ?, ?, ?, ?, 1)
          ON CONFLICT (pipeline, tenant, period_start) DO UPDATE
              SET tokens = u.tokens + EXCLUDED.tokens,
                  cost_micros = u.cost_micros + EXCLUDED.cost_micros,
                  calls = u.calls + 1,
                  updated_at = clock_timestamp()
              WHERE (? < 0 OR u.tokens + EXCLUDED.tokens <= ?)
                AND (? < 0 OR u.cost_micros + EXCLUDED.cost_micros <= ?)
          RETURNING pipeline, tenant, period_start
      )
      INSERT INTO enricher_budget_reservations
          (id, pipeline, tenant, period_start, tokens, cost_micros, expires_at)
      SELECT ?, pipeline, tenant, period_start, ?, ?, clock_timestamp() + ? * interval '1 millisecond'
        FROM charged
      """;

  private static final String SETTLE_RESERVATION =
      """
      WITH ended AS (
          DELETE FROM enricher_budget_reservations WHERE id = ?
      )
      INSERT INTO enricher_budget_usage AS u (pipeline, tenant, period_start, tokens, cost_micros, calls)
      VALUES (?, ?, ?, GREATEST(0, ?), GREATEST(0, ?), GREATEST(0, ?))
      ON CONFLICT (pipeline, tenant, period_start) DO UPDATE
          SET tokens = GREATEST(0, u.tokens + ?),
              cost_micros = GREATEST(0, u.cost_micros + ?),
              calls = GREATEST(0, u.calls + ?),
              updated_at = clock_timestamp()
      """;

  private static final String END_RESERVATION =
      "DELETE FROM enricher_budget_reservations WHERE id = ?";

  // The same two statements, announcing the release on PostgresReleaseFeed.CHANNEL in the statement
  // that makes it. pg_notify runs once per statement; the CTEs run whether or not the final SELECT
  // reads them.
  private static final String SETTLE_RESERVATION_NOTIFY =
      """
      WITH ended AS (
          DELETE FROM enricher_budget_reservations WHERE id = ?
      ), settled AS (
          INSERT INTO enricher_budget_usage AS u (pipeline, tenant, period_start, tokens, cost_micros, calls)
          VALUES (?, ?, ?, GREATEST(0, ?), GREATEST(0, ?), GREATEST(0, ?))
          ON CONFLICT (pipeline, tenant, period_start) DO UPDATE
              SET tokens = GREATEST(0, u.tokens + ?),
                  cost_micros = GREATEST(0, u.cost_micros + ?),
                  calls = GREATEST(0, u.calls + ?),
                  updated_at = clock_timestamp()
      )
      SELECT pg_notify('enricher_budget_released', ?)
      """;

  // Only a reservation that still existed is announced.
  private static final String END_RESERVATION_NOTIFY =
      """
      WITH ended AS (
          DELETE FROM enricher_budget_reservations WHERE id = ? RETURNING 1
      )
      SELECT pg_notify('enricher_budget_released', ?) FROM ended
      """;

  private static final String IN_FLIGHT =
      """
      SELECT coalesce(sum(tokens), 0), coalesce(sum(cost_micros), 0), count(*)
        FROM enricher_budget_reservations
       WHERE pipeline = ? AND tenant = ? AND period_start = ? AND expires_at > clock_timestamp()
      """;

  private static final String ADJUST =
      """
      INSERT INTO enricher_budget_usage AS u (pipeline, tenant, period_start, tokens, cost_micros, calls)
      VALUES (?, ?, ?, GREATEST(0, ?), GREATEST(0, ?), GREATEST(0, ?))
      ON CONFLICT (pipeline, tenant, period_start) DO UPDATE
          SET tokens = GREATEST(0, u.tokens + ?),
              cost_micros = GREATEST(0, u.cost_micros + ?),
              calls = GREATEST(0, u.calls + ?),
              updated_at = clock_timestamp()
      """;

  private static final String USAGE =
      """
      SELECT tokens, cost_micros, calls FROM enricher_budget_usage
       WHERE pipeline = ? AND tenant = ? AND period_start = ?
      """;

  private static final String PURGE = "DELETE FROM enricher_budget_usage WHERE period_start < ?";

  private final DataSource dataSource;
  private final PostgresReleaseFeed feed;

  /** A store that announces releases and listens for them. */
  public PostgresBudgetStore(DataSource dataSource) {
    this(dataSource, true);
  }

  /**
   * @param releaseNotifications whether to announce ended reservations with {@code NOTIFY} and
   *     offer a {@link #releaseFeed}; turn it off where sessions cannot {@code LISTEN} (PgBouncer
   *     in transaction pooling mode), and waiting records poll instead
   */
  public PostgresBudgetStore(DataSource dataSource, boolean releaseNotifications) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    this.feed = releaseNotifications ? new PostgresReleaseFeed(dataSource) : null;
  }

  @Override
  public boolean tryCharge(BudgetKey key, long tokens, long costMicros, BudgetLimit limit) {
    if (!limit.allows(tokens, costMicros)) {
      return false; // does not fit even into an empty window
    }
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(TRY_CHARGE)) {
      int i = bindKey(ps, key);
      ps.setLong(i++, tokens);
      ps.setLong(i++, costMicros);
      ps.setLong(i++, limit.maxTokens());
      ps.setLong(i++, limit.maxTokens());
      ps.setLong(i++, limit.maxCostMicros());
      ps.setLong(i, limit.maxCostMicros());
      return ps.executeUpdate() == 1;
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot charge budget " + key, e);
    }
  }

  @Override
  public boolean tryReserve(
      BudgetKey key, UUID id, long tokens, long costMicros, BudgetLimit limit, Duration ttl) {
    Objects.requireNonNull(id, "id");
    if (!limit.allows(tokens, costMicros)) {
      return false; // does not fit even into an empty window
    }
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(TRY_RESERVE)) {
      int i = bindKey(ps, key);
      ps.setLong(i++, tokens);
      ps.setLong(i++, costMicros);
      ps.setLong(i++, limit.maxTokens());
      ps.setLong(i++, limit.maxTokens());
      ps.setLong(i++, limit.maxCostMicros());
      ps.setLong(i++, limit.maxCostMicros());
      ps.setObject(i++, id);
      ps.setLong(i++, tokens);
      ps.setLong(i++, costMicros);
      ps.setLong(i, Math.max(1, ttl.toMillis()));
      return ps.executeUpdate() == 1;
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot reserve budget " + key, e);
    }
  }

  @Override
  public void settleReservation(BudgetKey key, UUID id, long tokens, long costMicros, long calls) {
    boolean adjust = tokens != 0 || costMicros != 0 || calls != 0;
    String sql;
    if (feed == null) {
      sql = adjust ? SETTLE_RESERVATION : END_RESERVATION;
    } else {
      sql = adjust ? SETTLE_RESERVATION_NOTIFY : END_RESERVATION_NOTIFY;
    }
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(sql)) {
      int i = 1;
      ps.setObject(i++, id);
      if (adjust) {
        ps.setString(i++, key.pipeline());
        ps.setString(i++, key.tenant());
        ps.setTimestamp(i++, Timestamp.from(key.periodStart()));
        ps.setLong(i++, tokens);
        ps.setLong(i++, costMicros);
        ps.setLong(i++, calls);
        ps.setLong(i++, tokens);
        ps.setLong(i++, costMicros);
        ps.setLong(i++, calls);
      }
      if (feed != null) {
        ps.setString(i, feed.tokenOf(key));
      }
      ps.execute();
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot settle budget reservation " + id + " of " + key, e);
    }
  }

  @Override
  public Optional<BudgetUsage> inFlight(BudgetKey key) {
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(IN_FLIGHT)) {
      bindKey(ps, key);
      try (ResultSet rs = ps.executeQuery()) {
        rs.next();
        return Optional.of(new BudgetUsage(rs.getLong(1), rs.getLong(2), rs.getLong(3)));
      }
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot read in-flight reservations of " + key, e);
    }
  }

  /** Notices of releases from every instance, unless release notifications are off. */
  @Override
  public Optional<BudgetReleaseFeed> releaseFeed() {
    return Optional.ofNullable(feed);
  }

  /** Stops listening for releases; the store keeps working, and waiting records poll. */
  @Override
  public void close() {
    if (feed != null) {
      feed.close();
    }
  }

  @Override
  public void adjust(BudgetKey key, long tokens, long costMicros, long calls) {
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(ADJUST)) {
      int i = bindKey(ps, key);
      ps.setLong(i++, tokens);
      ps.setLong(i++, costMicros);
      ps.setLong(i++, calls);
      ps.setLong(i++, tokens);
      ps.setLong(i++, costMicros);
      ps.setLong(i, calls);
      ps.executeUpdate();
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot adjust budget " + key, e);
    }
  }

  @Override
  public BudgetUsage usage(BudgetKey key) {
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(USAGE)) {
      bindKey(ps, key);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          return BudgetUsage.ZERO;
        }
        return new BudgetUsage(rs.getLong(1), rs.getLong(2), rs.getLong(3));
      }
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot read budget " + key, e);
    }
  }

  /**
   * Deletes counters of windows that started before {@code periodStartBefore}; their reservations
   * go with them ({@code ON DELETE CASCADE}).
   */
  @Override
  public int purgeWindowsBefore(Instant periodStartBefore) {
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(PURGE)) {
      ps.setTimestamp(1, Timestamp.from(periodStartBefore));
      return ps.executeUpdate();
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot purge budget windows", e);
    }
  }

  private Connection connection() throws SQLException {
    Connection c = dataSource.getConnection();
    if (!c.getAutoCommit()) {
      c.setAutoCommit(true);
    }
    return c;
  }

  private static int bindKey(PreparedStatement ps, BudgetKey key) throws SQLException {
    ps.setString(1, key.pipeline());
    ps.setString(2, key.tenant());
    ps.setTimestamp(3, Timestamp.from(key.periodStart()));
    return 4;
  }
}
