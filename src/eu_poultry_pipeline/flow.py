"""Orchestrate: wire the steps into a Prefect flow with retries, catch-up and backfill."""

import argparse
from datetime import UTC, date, datetime, timedelta

import polars as pl
from prefect import flow, get_run_logger, task
from prefect.blocks.system import Secret

from eu_poultry_pipeline import config, extract, load
from eu_poultry_pipeline.validate import validate_poultry_prices, unexpected_fields


def is_temporary(task, task_run, state) -> bool:
    """Tell Prefect to retry only errors that might go away on their own."""
    return isinstance(
        state.result(raise_on_failure=False),
        extract.TemporarySourceError,
    )


@task(retries=3, retry_delay_seconds=[5, 30, 60], retry_condition_fn=is_temporary)
def fetch(
    start: date,
    end: date,
    member_state_codes: list[str] | None = None,
) -> list[dict]:
    return extract.get_poultry_prices(
        member_state_codes=member_state_codes,
        products=config.PRODUCTS,
        price_types=config.PRICE_TYPES,
        begin_date=start,
        end_date=end,
        base_url=config.BASE_URL,
        timeout=config.HTTP_TIMEOUT,
    )


@task
def keep_bronze(
    payload: list[dict],
    member_state_codes: list[str] | None = None,
) -> None:
    path = extract.save_bronze(
        payload,
        config.BRONZE_DIR,
        member_state_codes=member_state_codes,
        source_url=config.BASE_URL,
    )
    get_run_logger().info("Bronze copy saved to %s", path)


@task
def check(payload: list[dict], member_state: str = "ALL") -> pl.DataFrame:
    extra = unexpected_fields(payload)
    if extra:
        get_run_logger().warning(
            "Schema drift: the source sent new fields %s. Silver ignores them until you "
            "add them to the contract.",
            extra,
        )
    return validate_poultry_prices(payload, member_state)


@task
def store(database: str, silver: pl.DataFrame) -> int:
    return load.save(database, silver)


@flow(name="poultry-pipeline", log_prints=True)
def poultry_pipeline(
    start: date | None = None,
    end: date | None = None,
    member_state_codes: list[str] | None = None,
    write_bronze: bool = True,
    database_secret: str | None = None,
) -> None:
    """Load weekly EU poultry prices across Member States.

    With no dates, the flow catches up: it starts OVERLAP_DAYS before the newest
    stored begin_date (the watermark) and stops at yesterday. Give start and end
    to backfill an explicit range.
    Set database_secret to the name of a Prefect Secret block that holds a PostgreSQL URL.
    """
    # In Prefect Cloud the URL comes from a Secret block. Locally it comes from config (.env).
    database = Secret.load(database_secret).get() if database_secret else config.DATABASE
    codes = member_state_codes if member_state_codes is not None else config.MEMBER_STATE_CODES
    scope = "-".join(sorted(code.upper() for code in codes)) if codes else "ALL"

    end = end or datetime.now(UTC).date() - timedelta(days=1)
    if start is None:
        if codes:
            watermarks = [load.latest_date(database, code.upper()) for code in codes]
            valid_dates = [d for d in watermarks if d is not None]
            latest = min(valid_dates) if len(valid_dates) == len(watermarks) else None
        else:
            latest = load.latest_date(database)

        if latest is None:
            start = end - timedelta(days=config.FIRST_LOAD_DAYS)
        else:
            start = latest - timedelta(days=config.OVERLAP_DAYS)

    if start > end:
        raise ValueError(f"start {start} is after end {end}.")
    print(f"Loading {scope} poultry prices from {start} to {end}.")

    payload = fetch(start, end, member_state_codes=codes)
    if write_bronze:
        keep_bronze(payload, member_state_codes=codes)
    silver = check(payload, scope)
    gold_rows = store(database, silver)
    print(f"Saved {silver.height} Silver rows and refreshed {gold_rows} Gold rows.")


def main() -> None:
    """Command line: run once, backfill a range, or serve on a weekly schedule."""
    parser = argparse.ArgumentParser(description="Load weekly EU poultry prices into the database.")
    parser.add_argument(
        "--member-states",
        nargs="+",
        help="Optional EU ISO2 codes (e.g. PT ES); omit for all Member States",
    )
    parser.add_argument("--start", type=date.fromisoformat, help="First day, YYYY-MM-DD")
    parser.add_argument("--end", type=date.fromisoformat, help="Last day, YYYY-MM-DD")
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Run every Thursday at 08:00 UTC",
    )
    args = parser.parse_args()
    if args.serve:
        poultry_pipeline.serve(
            name="weekly",
            cron="0 8 * * 4",
            parameters={"member_state_codes": args.member_states},
        )
    else:
        poultry_pipeline(
            start=args.start,
            end=args.end,
            member_state_codes=args.member_states,
        )
    print(load.count_rows(config.DATABASE))
