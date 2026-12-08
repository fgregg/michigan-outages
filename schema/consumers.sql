CREATE TABLE snapshot (
    retrieved_at TEXT PRIMARY KEY, n_outages INTEGER, n_customers INTEGER, error TEXT
);
CREATE TABLE outage (
    id INTEGER PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE,
    outage_time TEXT,
    lat REAL, lon REAL,
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    max_customers INTEGER,
    current_state_id INTEGER          -- the latest outage_state row
);
CREATE TABLE outage_state (
    id INTEGER PRIMARY KEY,
    outage_id INTEGER NOT NULL REFERENCES outage(id),
    first_seen TEXT NOT NULL, last_seen TEXT NOT NULL,
    customers INTEGER, crew_assigned INTEGER, group_level INTEGER,
    est_restoration TEXT, est_etr TEXT, cause_cd TEXT, cause_desc TEXT,
    storm_messaging TEXT, headquarter TEXT,
    lat REAL, lon REAL,
    geometry_id INTEGER REFERENCES geometry(id)
);
CREATE TABLE geometry (id INTEGER PRIMARY KEY, sha1 TEXT NOT NULL UNIQUE, geojson TEXT NOT NULL);
CREATE INDEX state_outage_idx ON outage_state(outage_id);
CREATE INDEX state_time_idx ON outage_state(first_seen, last_seen);
CREATE INDEX outage_last_seen_idx ON outage(last_seen);
