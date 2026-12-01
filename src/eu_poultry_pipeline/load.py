"""Load: save Silver and Gold so that loading the same batch twice changes nothing."""

import sqlite3
from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import date
from pathlib import Path

import polars as pl
import psycopg

from eu_poultry_pipeline.transform import build_features

sqlite3.register_adapter(date, date.isoformat)  # Store dates as YYYY-MM-DD text in SQLite.

TABLES = """
CREATE TABLE IF NOT EXISTS poultry_prices (
    member_state_code TEXT NOT NULL,
    member_state_name TEXT NOT NULL,
    begin_date DATE NOT NULL,
    end_date DATE NOT NULL,
    price_eur DOUBLE PRECISION NOT NULL,
    unit TEXT NOT NULL,
    week_number BIGINT NOT NULL,
    product_name TEXT NOT NULL,
    price_type TEXT NOT NULL,
    loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (member_state_code, product_name, price_type, begin_date, end_date)
);
CREATE TABLE IF NOT EXISTS poultry_features (
    member_state_code TEXT NOT NULL,
    product_name TEXT NOT NULL,
    price_type TEXT NOT NULL,
    begin_date DATE NOT NULL,
    end_date DATE NOT NULL,
    price_lag_1w_eur DOUBLE PRECISION,
    price_change_1w_eur DOUBLE PRECISION,
    price_4w_avg_eur DOUBLE PRECISION,
    eu_avg_price_eur DOUBLE PRECISION NOT NULL,
    eu_price_spread_eur DOUBLE PRECISION NOT NULL,
    eu_price_spread_pct DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (member_state_code, product_name, price_type, begin_date, end_date)
);
"""
# {p} becomes the driver's placeholder: ? for SQLite (and %s for PostgreSQL in Lab 9).
UPSERT_SILVER = """
INSERT INTO poultry_prices (
    member_state_code,
    member_state_name,
    begin_date,
    end_date,
    price_eur,
    unit,
    week_number,
    product_name,
    price_type
)
VALUES ({p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p})
ON CONFLICT (member_state_code, product_name, price_type, begin_date, end_date) DO UPDATE SET
    member_state_name = excluded.member_state_name,
    price_eur = excluded.price_eur,
    unit = excluded.unit,
    week_number = excluded.week_number,
    loaded_at = CURRENT_TIMESTAMP
"""
UPSERT_GOLD = """
INSERT INTO poultry_features (
    member_state_code,
    product_name,
    price_type,
    begin_date,
    end_date,
    price_lag_1w_eur,
    price_change_1w_eur,
    price_4w_avg_eur,
    eu_avg_price_eur,
    eu_price_spread_eur,
    eu_price_spread_pct
)
VALUES ({p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p}, {p})
ON CONFLICT (member_state_code, product_name, price_type, begin_date, end_date) DO UPDATE SET
    price_lag_1w_eur = excluded.price_lag_1w_eur,
    price_change_1w_eur = excluded.price_change_1w_eur,
    price_4w_avg_eur = excluded.price_4w_avg_eur,
    eu_avg_price_eur = excluded.eu_avg_price_eur,
    eu_price_spread_eur = excluded.eu_price_spread_eur,
    eu_price_spread_pct = excluded.eu_price_spread_pct
"""
SILVER_COLUMNS = [
    "member_state_code",
    "member_state_name",
    "begin_date",
    "end_date",
    "price_eur",
    "unit",
    "week_number",
    "product_name",
    "price_type",
]
GOLD_COLUMNS = [
    "member_state_code",
    "product_name",
    "price_type",
    "begin_date",
    "end_date",
    "price_lag_1w_eur",
    "price_change_1w_eur",
    "price_4w_avg_eur",
    "eu_avg_price_eur",
    "eu_price_spread_eur",
    "eu_price_spread_pct",
]


@contextmanager
def open_database(database: str) -> Iterator[tuple[sqlite3.Cursor | psycopg.Cursor, str]]:
    """Open the database, create the tables, and commit only if everything succeeds."""
    if database.startswith(("postgresql://", "postgres://")):
        with psycopg.connect(database, connect_timeout=10) as connection:  # Commits on success.
            connection.execute(TABLES)
            with connection.cursor() as cursor:
                yield cursor, "%s"
        return
    Path(database).parent.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(database)) as connection:
        connection.executescript(TABLES)
        with connection:  # Commits on success, rolls back on any error.
            yield connection.cursor(), "?"


def save(database: str, silver: pl.DataFrame) -> int:
    """Upsert Silver, rebuild Gold from all stored Silver, and commit both together.

    Returns:
        The number of Gold rows written.
    """
    with open_database(database) as (cursor, p):
        if silver.is_empty():
            return 0
        cursor.executemany(
            UPSERT_SILVER.format(p=p),
            silver.select(SILVER_COLUMNS).rows(),
        )
        cursor.execute(f"SELECT {', '.join(SILVER_COLUMNS)} FROM poultry_prices")
        history = cursor.fetchall()
        stored = pl.DataFrame(history, schema=SILVER_COLUMNS, orient="row").with_columns(
            pl.col("begin_date", "end_date").cast(pl.String).str.to_date()
        )
        gold = build_features(stored)
        cursor.executemany(
            UPSERT_GOLD.format(p=p),
            gold.select(GOLD_COLUMNS).rows(),
        )
    return gold.height


def latest_date(database: str, member_state_code: str | None = None) -> date | None:
    """Return the newest stored begin_date (overall or for one Member State): the watermark."""
    with open_database(database) as (cursor, p):
        if member_state_code is None:
            cursor.execute("SELECT MAX(begin_date) FROM poultry_prices")
        else:
            cursor.execute(
                f"SELECT MAX(begin_date) FROM poultry_prices WHERE member_state_code = {p}",
                (member_state_code,),
            )
        (latest,) = cursor.fetchone()
    return date.fromisoformat(str(latest)) if latest else None


def count_rows(database: str) -> dict[str, int]:
    """Count the rows in each table: a quick check that reruns add nothing."""
    with open_database(database) as (cursor, _):
        counts = {}
        for table in ("poultry_prices", "poultry_features"):
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            counts[table] = cursor.fetchone()[0]
    return counts
