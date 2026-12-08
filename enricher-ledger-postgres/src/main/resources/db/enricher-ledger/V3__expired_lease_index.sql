-- Retention purges find abandoned leases by expiry. Only IN_FLIGHT rows are indexed, and there are
-- few of them (one per record being enriched right now, plus leases whose worker died), so the
-- index stays small however many completed results the ledger holds.
--
-- Building it reads the whole table once while blocking writes. On a very large ledger, create it
-- beforehand without blocking and this migration then does nothing:
--   CREATE INDEX CONCURRENTLY IF NOT EXISTS enricher_result_ledger_lease_expires_at_idx
--       ON enricher_result_ledger (lease_expires_at) WHERE status = 'IN_FLIGHT';
CREATE INDEX IF NOT EXISTS enricher_result_ledger_lease_expires_at_idx
    ON enricher_result_ledger (lease_expires_at)
    WHERE status = 'IN_FLIGHT';
