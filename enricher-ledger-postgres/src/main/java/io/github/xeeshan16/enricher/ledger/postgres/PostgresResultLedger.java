package io.github.xeeshan16.enricher.ledger.postgres;

import io.github.xeeshan16.enricher.ledger.Claim;
import io.github.xeeshan16.enricher.ledger.LedgerEntry;
import io.github.xeeshan16.enricher.ledger.LedgerKey;
import io.github.xeeshan16.enricher.ledger.ResultLedger;
import io.github.xeeshan16.enricher.ledger.StoredFailure;
import io.github.xeeshan16.enricher.llm.TokenUsage;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/**
 * {@link ResultLedger} on PostgreSQL, shared by every instance of a pipeline.
 *
 * <p>Every operation is one auto-committed statement, so it is atomic on its own and independent of
 * any Kafka or application transaction: a stored result survives even when the Kafka transaction
 * that was going to publish it aborts, which is exactly what makes the retry free. Lease times use
 * the database clock ({@code clock_timestamp()}), so instances with skewed clocks agree on when a
 * lease lapses.
 *
 * <p>Unusable answers stored with {@link #fail} are {@code FAILED} rows that hold the failure's
 * classification and usage, never the answer text, until {@code retry_after}.
 *
 * <p>Run {@link LedgerSchema#migrate} (or the starter's {@code enricher.ledger.initialize-schema})
 * once to create the table.
 */
public final class PostgresResultLedger implements ResultLedger {

  private static final String CLAIM =
      """
      INSERT INTO enricher_result_ledger AS l
          (pipeline, prompt_version, model, input_hash, status,
           lease_token, lease_owner, lease_expires_at, attempts)
      VALUES (?, ?, ?, ?, 'IN_FLIGHT', ?, ?, clock_timestamp() + make_interval(secs => ?), 1)
      ON CONFLICT (pipeline, prompt_version, model, input_hash) DO UPDATE
          SET status = 'IN_FLIGHT',
              lease_token = EXCLUDED.lease_token,
              lease_owner = EXCLUDED.lease_owner,
              lease_expires_at = EXCLUDED.lease_expires_at,
              attempts = l.attempts + 1,
              failure_reason = NULL,
              failure_detail = NULL,
              failed_at = NULL,
              retry_after = NULL
          WHERE (l.status = 'IN_FLIGHT' AND l.lease_expires_at <= clock_timestamp())
             OR (l.status = 'FAILED' AND l.retry_after <= clock_timestamp())
      RETURNING l.lease_token
      """;

  private static final String HIT =
      """
      UPDATE enricher_result_ledger
         SET hits = hits + 1, last_hit_at = clock_timestamp()
       WHERE pipeline = ? AND prompt_version = ? AND model = ? AND input_hash = ?
         AND status = 'COMPLETED'
      RETURNING result_json, response_model, input_tokens, output_tokens
      """;

  private static final String FAILURE_HIT =
      """
      UPDATE enricher_result_ledger
         SET hits = hits + 1, last_hit_at = clock_timestamp()
       WHERE pipeline = ? AND prompt_version = ? AND model = ? AND input_hash = ?
         AND status = 'FAILED' AND retry_after > clock_timestamp()
      RETURNING failure_reason, failure_detail, response_model, input_tokens, output_tokens,
                retry_after
      """;

  // Only the lease holder may store a failure, and never over a completed result.
  private static final String FAIL =
      """
      UPDATE enricher_result_ledger
         SET status = 'FAILED',
             failure_reason = ?,
             failure_detail = ?,
             response_model = ?,
             input_tokens = ?,
             output_tokens = ?,
             failed_at = clock_timestamp(),
             retry_after = clock_timestamp() + make_interval(secs => ?),
             lease_token = NULL,
             lease_owner = NULL,
             lease_expires_at = NULL
       WHERE pipeline = ? AND prompt_version = ? AND model = ? AND input_hash = ?
         AND status = 'IN_FLIGHT' AND lease_token = ?
      """;

  private static final String LEASE =
      """
      SELECT lease_owner, lease_expires_at FROM enricher_result_ledger
       WHERE pipeline = ? AND prompt_version = ? AND model = ? AND input_hash = ?
         AND status = 'IN_FLIGHT'
      """;

  private static final String COMPLETE =
      """
      INSERT INTO enricher_result_ledger AS l
          (pipeline, prompt_version, model, input_hash, status,
           result_json, response_model, input_tokens, output_tokens, completed_at)
      VALUES (?, ?, ?, ?, 'COMPLETED', ?, ?, ?, ?, clock_timestamp())
      ON CONFLICT (pipeline, prompt_version, model, input_hash) DO UPDATE
          SET status = 'COMPLETED',
              result_json = EXCLUDED.result_json,
              response_model = EXCLUDED.response_model,
              input_tokens = EXCLUDED.input_tokens,
              output_tokens = EXCLUDED.output_tokens,
              completed_at = EXCLUDED.completed_at,
              lease_token = NULL,
              lease_owner = NULL,
              lease_expires_at = NULL,
              failure_reason = NULL,
              failure_detail = NULL,
              failed_at = NULL,
              retry_after = NULL
          WHERE l.status IN ('IN_FLIGHT', 'FAILED')
      RETURNING l.result_json
      """;

  private static final String STORED =
      """
      SELECT result_json, response_model, input_tokens, output_tokens FROM enricher_result_ledger
       WHERE pipeline = ? AND prompt_version = ? AND model = ? AND input_hash = ?
         AND status = 'COMPLETED'
      """;

  private static final String RELEASE =
      """
      DELETE FROM enricher_result_ledger
       WHERE pipeline = ? AND prompt_version = ? AND model = ? AND input_hash = ?
         AND status = 'IN_FLIGHT' AND lease_token = ?
      """;

  // Purges delete in batches of short, auto-committed statements so that a large backlog never
  // holds locks for long. SKIP LOCKED leaves rows that a worker is touching right now (a hit, a
  // late completion) for the next run instead of waiting for them.
  private static final String PURGE_COMPLETED =
      """
      DELETE FROM enricher_result_ledger
       WHERE ctid = ANY (ARRAY(
             SELECT ctid FROM enricher_result_ledger
              WHERE status = 'COMPLETED' AND completed_at < ?
              LIMIT ?
              FOR UPDATE SKIP LOCKED))
      """;

  private static final String PURGE_EXPIRED_LEASES =
      """
      DELETE FROM enricher_result_ledger
       WHERE ctid = ANY (ARRAY(
             SELECT ctid FROM enricher_result_ledger
              WHERE status = 'IN_FLIGHT' AND lease_expires_at < ?
              LIMIT ?
              FOR UPDATE SKIP LOCKED))
      """;

  private static final String PURGE_EXPIRED_FAILURES =
      """
      DELETE FROM enricher_result_ledger
       WHERE ctid = ANY (ARRAY(
             SELECT ctid FROM enricher_result_ledger
              WHERE status = 'FAILED' AND retry_after < ?
              LIMIT ?
              FOR UPDATE SKIP LOCKED))
      """;

  /** Rows deleted per purge statement unless configured otherwise. */
  public static final int DEFAULT_PURGE_BATCH_SIZE = 1000;

  /** Claim, hit and lease lookups race with other workers; retry the sequence a few times. */
  private static final int CLAIM_ROUNDS = 5;

  private final DataSource dataSource;
  private final String owner;
  private final int purgeBatchSize;

  /**
   * @param dataSource connections to the database holding {@code enricher_result_ledger}
   * @param owner name of this instance, stored with its leases for diagnostics (for example the pod
   *     name)
   */
  public PostgresResultLedger(DataSource dataSource, String owner) {
    this(dataSource, owner, DEFAULT_PURGE_BATCH_SIZE);
  }

  /**
   * @param purgeBatchSize rows deleted per statement by the purge methods, which repeat the
   *     statement until a batch comes back short
   */
  public PostgresResultLedger(DataSource dataSource, String owner, int purgeBatchSize) {
    this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    this.owner = Objects.requireNonNull(owner, "owner");
    if (purgeBatchSize < 1) {
      throw new IllegalArgumentException("purgeBatchSize must be positive: " + purgeBatchSize);
    }
    this.purgeBatchSize = purgeBatchSize;
  }

  @Override
  public Claim claim(LedgerKey key, Duration leaseTtl) {
    double seconds = leaseTtl.toMillis() / 1000.0;
    try (Connection c = connection()) {
      for (int round = 0; round < CLAIM_ROUNDS; round++) {
        String token = UUID.randomUUID().toString();
        try (PreparedStatement ps = c.prepareStatement(CLAIM)) {
          int i = bindKey(ps, key);
          ps.setString(i++, token);
          ps.setString(i++, owner);
          ps.setDouble(i, seconds);
          try (ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
              return new Claim.Acquired(rs.getString(1));
            }
          }
        }
        LedgerEntry stored = query(c, HIT, key);
        if (stored != null) {
          return new Claim.Hit(stored);
        }
        Claim.Failure failure = failure(c, key);
        if (failure != null) {
          return failure;
        }
        try (PreparedStatement ps = c.prepareStatement(LEASE)) {
          bindKey(ps, key);
          try (ResultSet rs = ps.executeQuery()) {
            if (rs.next()) {
              Timestamp expires = rs.getTimestamp(2);
              return new Claim.Busy(rs.getString(1), expires == null ? null : expires.toInstant());
            }
          }
        }
        // The row changed between the statements (released or purged); try again.
      }
      throw new IllegalStateException("ledger key " + key + " kept changing while being claimed");
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot claim ledger key " + key, e);
    }
  }

  @Override
  public LedgerEntry complete(LedgerKey key, LedgerEntry entry) {
    Objects.requireNonNull(entry, "entry");
    try (Connection c = connection()) {
      try (PreparedStatement ps = c.prepareStatement(COMPLETE)) {
        int i = bindKey(ps, key);
        ps.setString(i++, entry.enrichmentJson());
        ps.setString(i++, entry.responseModel());
        ps.setLong(i++, entry.usage().inputTokens());
        ps.setLong(i, entry.usage().outputTokens());
        try (ResultSet rs = ps.executeQuery()) {
          if (rs.next()) {
            return entry;
          }
        }
      }
      LedgerEntry stored = query(c, STORED, key);
      if (stored == null) {
        throw new IllegalStateException("ledger key " + key + " is neither stored nor writable");
      }
      return stored;
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot complete ledger key " + key, e);
    }
  }

  @Override
  public void fail(LedgerKey key, String token, StoredFailure failure, Duration ttl) {
    Objects.requireNonNull(failure, "failure");
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(FAIL)) {
      ps.setString(1, failure.reason());
      ps.setString(2, failure.detail());
      ps.setString(3, failure.responseModel());
      ps.setLong(4, failure.usage().inputTokens());
      ps.setLong(5, failure.usage().outputTokens());
      ps.setDouble(6, ttl.toMillis() / 1000.0);
      ps.setString(7, key.pipeline());
      ps.setString(8, key.promptVersion());
      ps.setString(9, key.model());
      ps.setString(10, key.inputHash());
      ps.setString(11, token);
      ps.executeUpdate();
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot store the failure for ledger key " + key, e);
    }
  }

  @Override
  public void release(LedgerKey key, String token) {
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(RELEASE)) {
      int i = bindKey(ps, key);
      ps.setString(i, token);
      ps.executeUpdate();
    } catch (SQLException e) {
      throw new LedgerStoreException("cannot release ledger key " + key, e);
    }
  }

  @Override
  public int purgeCompletedBefore(Instant completedBefore) {
    return purgeInBatches(PURGE_COMPLETED, completedBefore, "completed results");
  }

  @Override
  public int purgeExpiredLeasesBefore(Instant expiredBefore) {
    return purgeInBatches(PURGE_EXPIRED_LEASES, expiredBefore, "expired leases")
        + purgeInBatches(PURGE_EXPIRED_FAILURES, expiredBefore, "expired failures");
  }

  private int purgeInBatches(String sql, Instant before, String what) {
    int removed = 0;
    try (Connection c = connection();
        PreparedStatement ps = c.prepareStatement(sql)) {
      ps.setTimestamp(1, Timestamp.from(before));
      ps.setInt(2, purgeBatchSize);
      while (true) {
        int batch = ps.executeUpdate();
        removed += batch;
        if (batch < purgeBatchSize) {
          return removed;
        }
      }
    } catch (SQLException e) {
      throw new LedgerStoreException(
          "cannot purge " + what + " from the result ledger (" + removed + " removed before)", e);
    }
  }

  private Connection connection() throws SQLException {
    Connection c = dataSource.getConnection();
    if (!c.getAutoCommit()) {
      c.setAutoCommit(true);
    }
    return c;
  }

  private static LedgerEntry query(Connection c, String sql, LedgerKey key) throws SQLException {
    try (PreparedStatement ps = c.prepareStatement(sql)) {
      bindKey(ps, key);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          return null;
        }
        return new LedgerEntry(
            rs.getString(1), rs.getString(2), new TokenUsage(rs.getLong(3), rs.getLong(4)));
      }
    }
  }

  private static Claim.Failure failure(Connection c, LedgerKey key) throws SQLException {
    try (PreparedStatement ps = c.prepareStatement(FAILURE_HIT)) {
      bindKey(ps, key);
      try (ResultSet rs = ps.executeQuery()) {
        if (!rs.next()) {
          return null;
        }
        StoredFailure failure =
            new StoredFailure(
                rs.getString(1),
                rs.getString(2),
                rs.getString(3),
                new TokenUsage(rs.getLong(4), rs.getLong(5)));
        return new Claim.Failure(failure, rs.getTimestamp(6).toInstant());
      }
    }
  }

  /** Binds the four key columns and returns the next parameter index. */
  private static int bindKey(PreparedStatement ps, LedgerKey key) throws SQLException {
    ps.setString(1, key.pipeline());
    ps.setString(2, key.promptVersion());
    ps.setString(3, key.model());
    ps.setString(4, key.inputHash());
    return 5;
  }
}
