-- Published summary statistics (see src/stats.js). Idempotent: applied to D1 and to rebuilds.
CREATE TABLE IF NOT EXISTS stats_snapshot (retrieved_at TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS dte_summary (
    retrieved_at TEXT PRIMARY KEY,
    date_generated TEXT,             -- when Kubra generated the file
    total_cust_s INTEGER,            -- customers served
    total_cust_a INTEGER,            -- customers affected
    total_percent_cust_a REAL, total_percent_cust_active REAL,
    total_outages INTEGER,
    page_mode TEXT,                  -- BLUESKY, or a storm mode
    overwritten_ca INTEGER, overwritten_etr INTEGER
);
