from datetime import date

import polars as pl
import pytest
from conftest import make_payload

from eu_poultry_pipeline.validate import unexpected_fields, validate_poultry_prices


def test_a_good_batch_becomes_typed_silver_rows():
    silver = validate_poultry_prices(make_payload(), "ALL")

    assert silver.height == 5
    assert silver.columns == [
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
    assert silver["member_state_code"].to_list() == ["DE", "ES", "FR", "IT", "PT"]
    assert silver["price_eur"].to_list() == [255.10, 222.00, 260.50, 249.80, 248.00]
    assert silver["begin_date"].to_list() == [date(2024, 12, 30)] * 5
    assert silver.schema["begin_date"] == pl.Date
    assert silver.schema["price_eur"] == pl.Float64
    assert silver.schema["week_number"] == pl.Int64


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"price": "not-a-number"}, "missing or has the wrong type"),
        ({"memberStateCode": "PRT"}, "not a 2-letter uppercase ISO code"),
        ({"beginDate": "06/01/2025", "endDate": "05/01/2025"}, "begin_date is after end_date"),
        ({"price": "€0.00"}, "price_eur is not positive"),
        ({"weekNumber": 54}, "week_number is outside 1 to 53"),
        ({"productName": "   "}, "product_name is empty"),
        ({"priceType": "Wholesale guess"}, "not an allowed price type"),
        ({"memberStateCode": "ES", "memberStateName": "Spain"}, "duplicate record"),
    ],
)
def test_one_bad_row_rejects_the_whole_batch(changes, message):
    with pytest.raises(ValueError, match=message):
        validate_poultry_prices(make_payload(**changes), "ALL")


def test_a_missing_field_is_named():
    payload = make_payload()
    del payload[0]["price"]
    with pytest.raises(ValueError, match="missing fields: price"):
        validate_poultry_prices(payload, "ALL")


def test_cross_year_dual_week_numbers_collapse_to_week_one():
    row_w53 = make_payload(
        rows=1,
        beginDate="29/12/2025",
        endDate="04/01/2026",
        weekNumber=53,
    )[0]
    row_w1 = {**row_w53, "weekNumber": 1}

    silver = validate_poultry_prices([row_w53, row_w1], "PT")

    assert silver.height == 1
    assert silver["week_number"].to_list() == [1]


def test_new_source_fields_are_noticed_but_dont_break_the_batch():
    payload = make_payload(farmingMethod="Free range")
    assert unexpected_fields(payload) == ["farmingMethod"]
    assert validate_poultry_prices(payload, "ALL").height == 5
