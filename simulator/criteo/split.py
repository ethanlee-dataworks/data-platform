"""Split the merged Criteo rows back into what each source would send, one file per day.

Impressions and clicks come from the ad server, conversions from the advertiser. What is only
known later (the conversion and which clicks led to it) is left out of impressions and clicks.
"""

from __future__ import annotations

import argparse
import os
import uuid
from datetime import date, timedelta
from pathlib import Path

import duckdb

# timestamp 0 in the dataset. Fixed, so every run produces the same dates.
EPOCH = date(2024, 1, 1)
LAST_IMPRESSION_DATE = date(2024, 1, 31)
LAST_DATE = date(2024, 3, 1)
DAY_SECONDS = 86_400

ID_NAMESPACE = uuid.uuid5(uuid.NAMESPACE_URL, "https://huggingface.co/datasets/criteo/criteo-attribution-dataset")

MACROS = f"""
CREATE MACRO to_ts(seconds) AS TIMESTAMPTZ '{EPOCH} 00:00:00+00' + to_seconds(seconds);
-- DuckDB has no UUIDv5: SHA-1 of namespace + name, with the version and variant bits set.
CREATE MACRO uuid5(name) AS (
    WITH h AS (SELECT sha1(unhex('{ID_NAMESPACE.hex}') || encode(name)) AS s)
    SELECT concat_ws('-',
        s[1:8], s[9:12], '5' || s[14:16],
        substr('89ab', (('0x' || s[17])::INT & 3) + 1, 1) || s[18:20],
        s[21:32]
    ) FROM h
);
CREATE MACRO impression_id(ts, uid, campaign) AS uuid5(concat_ws(':', ts, uid, campaign));
"""

IMPRESSIONS = """
SELECT
    impression_id("timestamp", uid, campaign) AS impression_id,
    to_ts("timestamp") AS event_ts,
    uid AS user_id,
    campaign AS campaign_id,
    cost,
    cpo,
    time_since_last_click,
    cat1, cat2, cat3, cat4, cat5, cat6, cat7, cat8, cat9
FROM criteo
WHERE "timestamp" >= {start} AND "timestamp" < {end}
ORDER BY "timestamp", uid, campaign
"""

# The dataset has no click time, so a click gets the time of its impression.
CLICKS = """
SELECT
    uuid5(impression_id("timestamp", uid, campaign) || ':click') AS click_id,
    impression_id("timestamp", uid, campaign) AS impression_id,
    to_ts("timestamp") AS event_ts,
    uid AS user_id,
    campaign AS campaign_id
FROM criteo
WHERE click = 1 AND "timestamp" >= {start} AND "timestamp" < {end}
ORDER BY "timestamp", uid, campaign
"""

# Different users share a conversion_id, so one conversion is (conversion_id, uid).
CONVERSIONS = """
SELECT
    conversion_id,
    uid AS user_id,
    any_value(campaign) AS campaign_id,
    to_ts(any_value(conversion_timestamp)) AS conversion_ts,
    any_value(attribution)::INT AS criteo_attributed
FROM criteo
WHERE conversion_id <> -1 AND conversion_timestamp >= {start} AND conversion_timestamp < {end}
GROUP BY conversion_id, uid
ORDER BY conversion_ts, conversion_id, user_id
"""

CHECKS = {
    "impressions with the same (timestamp, uid, campaign)": """
        SELECT count(*) FROM (
            SELECT 1 FROM criteo GROUP BY "timestamp", uid, campaign HAVING count(*) > 1
        )
    """,
    "conversions with conflicting values for one (conversion_id, uid)": """
        SELECT count(*) FROM (
            SELECT 1 FROM criteo WHERE conversion_id <> -1 GROUP BY conversion_id, uid
            HAVING count(DISTINCT (campaign, conversion_timestamp, attribution)) > 1
        )
    """,
    "rows outside the expected dates": f"""
        SELECT count(*) FROM criteo
        WHERE "timestamp" < 0 OR "timestamp" >= {((LAST_IMPRESSION_DATE - EPOCH).days + 1) * DAY_SECONDS}
            OR conversion_timestamp >= {((LAST_DATE - EPOCH).days + 1) * DAY_SECONDS}
    """,
}


def connect(source: str) -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(MACROS)
    con.execute(f"CREATE VIEW criteo AS SELECT * FROM '{source}'")
    return con


def use_s3(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute(f"""
        CREATE SECRET (
            TYPE s3, URL_STYLE path, REGION 'us-east-1',
            ENDPOINT '{os.environ["S3_ENDPOINT"]}', USE_SSL {os.environ.get("S3_USE_SSL", "true")},
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}', SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}'
        )
    """)


def check_source(con: duckdb.DuckDBPyConnection) -> None:
    """Fail when the data breaks an assumption the split relies on."""
    for problem, sql in CHECKS.items():
        [(count,)] = con.execute(sql).fetchall()
        if count:
            raise ValueError(f"{count} {problem}")


def split_day(con: duckdb.DuckDBPyConnection, out: str, day: date) -> dict[str, int]:
    """Write one day. The same day always goes to the same files, so a rerun replaces them."""
    start = (day - EPOCH).days * DAY_SECONDS
    window = {"start": start, "end": start + DAY_SECONDS}
    rows = {"impressions": 0, "clicks": 0}

    # No ads run after the last impression date: the day is complete (_SUCCESS) but has no data.
    if day <= LAST_IMPRESSION_DATE:
        rows["impressions"] = _write(con, IMPRESSIONS.format(**window), f"{out}/impressions/dt={day}/part-0.parquet")
        rows["clicks"] = _write(con, CLICKS.format(**window), f"{out}/clicks/dt={day}/part-0.parquet")
    for table in ("impressions", "clicks"):
        _write(con, "SELECT '' WHERE false", f"{out}/{table}/dt={day}/_SUCCESS", "FORMAT csv, HEADER false")

    rows["conversions"] = _write(con, CONVERSIONS.format(**window), f"{out}/conversions/dt={day}/conversions.parquet")
    return rows


def _write(
    con: duckdb.DuckDBPyConnection, sql: str, path: str, options: str = "FORMAT parquet, COMPRESSION zstd"
) -> int:
    if "://" not in path:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
    [(count,)] = con.execute(f"COPY ({sql}) TO '{path}' ({options})").fetchall()
    return count


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--source", default="data/criteo/criteo.parquet")
    parser.add_argument("--out", required=True, help="directory or s3://bucket/prefix")
    parser.add_argument("--start", type=date.fromisoformat, default=EPOCH)
    parser.add_argument("--end", type=date.fromisoformat, default=LAST_DATE, help="inclusive")
    args = parser.parse_args()
    if not EPOCH <= args.start <= args.end <= LAST_DATE:
        parser.error(f"dates must be between {EPOCH} and {LAST_DATE}")

    con = connect(args.source)
    if args.out.startswith("s3://"):
        use_s3(con)
    check_source(con)

    total = {"impressions": 0, "clicks": 0, "conversions": 0}
    for offset in range((args.end - args.start).days + 1):
        day = args.start + timedelta(days=offset)
        rows = split_day(con, args.out.rstrip("/"), day)
        total = {table: total[table] + rows[table] for table in total}
        print(day, rows, flush=True)
    print("total", total)


if __name__ == "__main__":
    main()
