"""Let DuckDB read and write s3:// paths."""

from __future__ import annotations

import os

import duckdb


def is_s3(path: str) -> bool:
    return path.startswith("s3://")


def use_s3(con: duckdb.DuckDBPyConnection) -> None:
    """Connection settings come from S3_ENDPOINT, S3_USE_SSL, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY."""
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    con.execute(f"""
        CREATE OR REPLACE SECRET files (
            TYPE s3, URL_STYLE path, REGION 'us-east-1',
            ENDPOINT '{os.environ["S3_ENDPOINT"]}', USE_SSL {os.environ.get("S3_USE_SSL", "true")},
            KEY_ID '{os.environ["AWS_ACCESS_KEY_ID"]}', SECRET '{os.environ["AWS_SECRET_ACCESS_KEY"]}'
        )
    """)
