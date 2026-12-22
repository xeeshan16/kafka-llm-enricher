-- Budget reservations still in flight: one row per paid call between its worst-case charge and its
-- settle or refund. The charge itself stays in enricher_budget_usage; this table only says which
-- part of it may still be given back, so every instance can tell a tenant whose budget is held by
-- in-flight calls from one that has really spent it (ADR 0008).
--
-- A row is inserted in the same statement as its charge and deleted in the same statement as its
-- settle. Rows of workers that died stay until expires_at and are ignored after it; their charge
-- counts as spend. Purging a budget window removes its reservations with it.
CREATE TABLE enricher_budget_reservations (
    id            uuid        PRIMARY KEY,
    pipeline      text        NOT NULL,
    tenant        text        NOT NULL,
    period_start  timestamptz NOT NULL,
    tokens        bigint      NOT NULL CHECK (tokens >= 0),
    cost_micros   bigint      NOT NULL CHECK (cost_micros >= 0),
    expires_at    timestamptz NOT NULL,
    FOREIGN KEY (pipeline, tenant, period_start)
        REFERENCES enricher_budget_usage (pipeline, tenant, period_start) ON DELETE CASCADE
);

-- Summing a tenant's in-flight reservations, and the cascade when a window is purged.
CREATE INDEX enricher_budget_reservations_window_idx
    ON enricher_budget_reservations (pipeline, tenant, period_start, expires_at);

COMMENT ON TABLE enricher_budget_reservations IS
    'kafka-llm-enricher tenant budgets: worst-case reservations of provider calls still in flight';
