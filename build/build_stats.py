"""Rebuild the summary-statistics tables from the stats tarballs (mirrors src/stats.js).

usage: python build/build_stats.py {dte|consumers} OUT.db STATS.tar.gz [...]

Adds the tables in schema/stats_{utility}.sql to OUT.db (which may already hold the
clean outage database) and fills them.
"""

import json
import pathlib
import re
import sqlite3
import sys
import tarfile

SCHEMA = pathlib.Path(__file__).resolve().parent.parent / "schema"

DTE_COLUMNS = ["date_generated", "total_cust_s", "total_cust_a", "total_percent_cust_a",
               "total_percent_cust_active", "total_outages", "page_mode", "overwritten_ca", "overwritten_etr"]

LEVELS = ["district", "county", "town"]
NAME_FIELD = {"district": "ELECDISTWHQ", "county": "COUNTY_NAME", "town": "POSTAL_OFFICE"}
VALUE_FIELDS = {
    "customer_count": "CUSTOMER_COUNT", "outage_count": "OUTAGE_COUNT", "pct_customers_out": "PCT_CUSTOMERS_OUT",
    "interruption_count": "INTERRUPTION_COUNT", "priority_count": "PRIORITY_COUNT", "critical_count": "CRITICAL_COUNT",
    "crewassigned_count": "CREWASSIGNED_COUNT", "assigned_count": "ASSIGNED_COUNT", "wiredown_count": "WIREDOWN_COUNT",
    "hazard_count": "HAZARD_COUNT", "unsecured_count": "UNSECURED_COUNT", "otherhazard_count": "OTHERHAZARD_COUNT",
}
AREA_COLUMNS = list(VALUE_FIELDS)


def stamp(name):
    y, mo, d, h, mi, s = re.search(r"(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})\.json$", name).groups()
    return f"{y}-{mo}-{d}T{h}:{mi}:{s}+00:00"


def dte_row(raw):
    s = raw["summaryFileData"]
    t = s["totals"][0]

    def val(x):
        return x.get("val") if isinstance(x, dict) else x

    def flag(x):
        return None if x is None else int(bool(x))

    return {
        "date_generated": s.get("date_generated"),
        "total_cust_s": val(t.get("total_cust_s")), "total_cust_a": val(t.get("total_cust_a")),
        "total_percent_cust_a": val(t.get("total_percent_cust_a")),
        "total_percent_cust_active": val(t.get("total_percent_cust_active")),
        "total_outages": val(t.get("total_outages")), "page_mode": (s.get("page_mode") or {}).get("mode"),
        "overwritten_ca": flag(s.get("overwritten_ca")), "overwritten_etr": flag(s.get("overwritten_etr")),
    }


def consumers_rows(raw):
    rows, seen = [], set()
    for level in LEVELS:
        for feature in raw[level]["features"]:
            a = feature["attributes"]
            name = a.get(NAME_FIELD[level])
            if name is None or (level, name) in seen:
                continue
            seen.add((level, name))
            rows.append({"level": level, "name": str(name), **{c: a.get(f) for c, f in VALUE_FIELDS.items()}})
    return rows


def main():
    utility, out, *tarballs = sys.argv[1:]
    conn = sqlite3.connect(out)
    conn.executescript((SCHEMA / f"stats_{utility}.sql").read_text())
    current = {}  # (level, name) -> (id, values)
    next_id = 1
    n = 0
    for path in sorted(tarballs):
        with tarfile.open(path) as tar:
            for member in sorted(tar.getmembers(), key=lambda m: m.name):
                at = stamp(member.name)
                raw = json.loads(tar.extractfile(member).read())
                with conn:
                    conn.execute("INSERT INTO stats_snapshot (retrieved_at) VALUES (?)", (at,))
                    if utility == "dte":
                        row = dte_row(raw)
                        conn.execute(
                            f"INSERT INTO dte_summary (retrieved_at, {', '.join(DTE_COLUMNS)}) "
                            f"VALUES (?{', ?' * len(DTE_COLUMNS)})", [at, *(row[c] for c in DTE_COLUMNS)])
                    else:
                        for row in consumers_rows(raw):
                            key = (row["level"], row["name"])
                            values = tuple(row[c] for c in AREA_COLUMNS)
                            prior = current.get(key)
                            if prior and prior[1] == values:
                                conn.execute("UPDATE area_stats SET last_seen = ? WHERE id = ?", (at, prior[0]))
                            else:
                                conn.execute(
                                    f"INSERT INTO area_stats (id, level, name, first_seen, last_seen, "
                                    f"{', '.join(AREA_COLUMNS)}) VALUES (?, ?, ?, ?, ?{', ?' * len(AREA_COLUMNS)})",
                                    [next_id, *key, at, at, *values])
                                current[key] = (next_id, values)
                                next_id += 1
                n += 1
        print(path, n, file=sys.stderr)


if __name__ == "__main__":
    main()
