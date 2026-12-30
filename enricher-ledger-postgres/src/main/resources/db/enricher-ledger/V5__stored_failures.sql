-- Stored failures (opt-in, enricher.ledger.failed-answer-ttl): an unusable answer is kept as a
-- FAILED row until retry_after, so replaying a dead-lettered record does not pay the model again.
-- Only the classification is stored (reason, detail, model, tokens), never the answer text.
-- A FAILED row whose retry_after has passed can be claimed again like a lapsed lease, and a usable
-- answer completed later replaces it.
ALTER TABLE enricher_result_ledger
    DROP CONSTRAINT enricher_result_ledger_status_check,
    ADD CONSTRAINT enricher_result_ledger_status_check
        CHECK (status IN ('IN_FLIGHT', 'COMPLETED', 'FAILED')),
    ADD COLUMN failure_reason text,
    ADD COLUMN failure_detail text,
    ADD COLUMN failed_at      timestamptz,
    ADD COLUMN retry_after    timestamptz,
    ADD CONSTRAINT enricher_result_ledger_failed_has_reason
        CHECK (status <> 'FAILED' OR (failure_reason IS NOT NULL AND retry_after IS NOT NULL));

-- Retention removes expired failures with the lapsed leases. Only FAILED rows are indexed.
CREATE INDEX IF NOT EXISTS enricher_result_ledger_retry_after_idx
    ON enricher_result_ledger (retry_after)
    WHERE status = 'FAILED';
