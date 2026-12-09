-- Published summary statistics (see src/stats.js). Idempotent: applied to D1 and to rebuilds.
CREATE TABLE IF NOT EXISTS stats_snapshot (retrieved_at TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS area_stats (
    id INTEGER PRIMARY KEY,
    level TEXT NOT NULL,             -- district (ELECDISTWHQ), county, town (post office)
    name TEXT NOT NULL,
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    customer_count INTEGER, outage_count INTEGER, pct_customers_out REAL,
    interruption_count INTEGER, priority_count INTEGER, critical_count INTEGER,
    crewassigned_count INTEGER, assigned_count INTEGER, wiredown_count INTEGER,
    hazard_count INTEGER, unsecured_count INTEGER, otherhazard_count INTEGER
);
CREATE INDEX IF NOT EXISTS area_stats_area_idx ON area_stats(level, name, id);
CREATE INDEX IF NOT EXISTS area_stats_time_idx ON area_stats(first_seen, last_seen);
