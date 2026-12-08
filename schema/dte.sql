CREATE TABLE snapshot (
    retrieved_at TEXT PRIMARY KEY,   -- UTC ISO 8601
    n_records INTEGER, n_outages INTEGER, n_customers INTEGER,
    error TEXT
);
CREATE TABLE outage (
    id INTEGER PRIMARY KEY,
    start_time TEXT NOT NULL,
    lat REAL, lon REAL,              -- first known location
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    max_customers INTEGER,
    ever_clustered INTEGER NOT NULL DEFAULT 0,
    current_state_id INTEGER          -- the latest outage_state row
);
CREATE TABLE outage_state (
    id INTEGER PRIMARY KEY,
    outage_id INTEGER NOT NULL REFERENCES outage(id),
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    in_cluster INTEGER NOT NULL,     -- shown only as part of a cluster
    customers INTEGER, customers_masked INTEGER,
    etr TEXT, etr_confidence TEXT,
    cause TEXT, cause_label TEXT,
    crew_status TEXT, crew_icon INTEGER,
    comments TEXT, inc_id TEXT,
    lat REAL, lon REAL, point TEXT,  -- encoded polyline, as served
    area_id INTEGER REFERENCES area(id)
);
CREATE TABLE area (id INTEGER PRIMARY KEY, sha1 TEXT NOT NULL UNIQUE, polylines TEXT NOT NULL);
CREATE INDEX outage_start_idx ON outage(start_time);
CREATE INDEX outage_last_seen_idx ON outage(last_seen);
CREATE INDEX state_outage_idx ON outage_state(outage_id);
CREATE INDEX state_time_idx ON outage_state(first_seen, last_seen);
