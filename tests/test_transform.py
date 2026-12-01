import polars as pl
from conftest import make_payload

from eu_poultry_pipeline.transform import build_features
from eu_poultry_pipeline.validate import validate_poultry_prices


def test_features_are_computed_per_row():
    gold = build_features(validate_poultry_prices(make_payload(), "ALL"))

    assert gold["eu_avg_price_eur"].to_list() == [247.08] * 5
    assert gold["eu_price_spread_eur"].to_list() == [
        8.02,
        -25.08,
        13.42,
        2.72,
        0.92,
    ]
    assert gold["eu_price_spread_pct"].to_list() == [
        3.25,
        -10.15,
        5.43,
        1.1,
        0.37,
    ]
    # Each of the 5 rows is a different country, so lags must not bleed across states.
    assert gold["price_lag_1w_eur"].to_list() == [None] * 5


def test_the_4_week_average_waits_for_4_weeks():
    weeks = [
        ("06/01/2025", "12/01/2025", 2, "€200.00"),
        ("13/01/2025", "19/01/2025", 3, "€210.00"),
        ("20/01/2025", "26/01/2025", 4, "€220.00"),
        ("27/01/2025", "02/02/2025", 5, "€230.00"),
        ("03/02/2025", "09/02/2025", 6, "€250.00"),
    ]
    payload = [
        make_payload(
            rows=1,
            beginDate=begin,
            endDate=end,
            weekNumber=week,
            price=price,
        )[0]
        for begin, end, week, price in weeks
    ]

    gold = build_features(validate_poultry_prices(payload, "PT"))
    averages = gold["price_4w_avg_eur"].to_list()

    assert gold["price_lag_1w_eur"].to_list() == [None, 200.0, 210.0, 220.0, 230.0]
    assert gold["price_change_1w_eur"].to_list() == [None, 10.0, 10.0, 10.0, 20.0]
    assert averages[:3] == [None] * 3
    assert averages[3] == 215.0  # mean of 200, 210, 220, 230
    assert averages[4] == 227.5  # mean of 210, 220, 230, 250
    assert gold.filter(pl.col("price_4w_avg_eur").is_not_null()).height == 2
