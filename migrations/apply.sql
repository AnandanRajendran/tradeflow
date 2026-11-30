BEGIN;

-- Serialize concurrent migration runs for this database.
SELECT pg_advisory_xact_lock(hashtext('tradeflow:schema-migrations'));

CREATE TABLE IF NOT EXISTS schema_migrations (
    version text PRIMARY KEY,
    applied_at timestamptz NOT NULL DEFAULT now()
);

SELECT NOT EXISTS (
    SELECT 1 FROM schema_migrations WHERE version = '001'
) AS apply_001 \gset

\if :apply_001
    \ir 001_create_trades.sql
    INSERT INTO schema_migrations (version) VALUES ('001');
\endif

COMMIT;
