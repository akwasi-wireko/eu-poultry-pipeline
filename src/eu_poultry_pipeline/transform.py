"""Transform: compute Gold features from the full Silver history."""

import polars as pl

KEY = ["member_state_code", "product_name", "price_type", "begin_date", "end_date"]
SERIES_KEY = ["member_state_code", "product_name", "price_type"]
WEEK_KEY = ["product_name", "price_type", "begin_date", "end_date"]


def build_features(silver: pl.DataFrame) -> pl.DataFrame:
    """Add forecasting and EU benchmark features from the full Silver history.

    Pass the whole stored Silver history across all weeks and Member States, not one
    batch, so rolling windows see prior weeks and EU averages include every country.
    """
    prev_price = pl.col("price_eur").shift(1).over(SERIES_KEY)
    eu_avg = pl.col("price_eur").mean().over(WEEK_KEY)

    return (
        silver.sort(KEY)
        .with_columns(
            prev_price.round(2).alias("price_lag_1w_eur"),
            (pl.col("price_eur") - prev_price).round(2).alias("price_change_1w_eur"),
            pl.col("price_eur").rolling_mean(4).over(SERIES_KEY).round(2).alias("price_4w_avg_eur"),
            eu_avg.round(2).alias("eu_avg_price_eur"),
            (pl.col("price_eur") - eu_avg).round(2).alias("eu_price_spread_eur"),
            ((pl.col("price_eur") - eu_avg) / eu_avg * 100).round(2).alias("eu_price_spread_pct"),
        )
        .select(
            *KEY,
            "price_lag_1w_eur",
            "price_change_1w_eur",
            "price_4w_avg_eur",
            "eu_avg_price_eur",
            "eu_price_spread_eur",
            "eu_price_spread_pct",
        )
    )
