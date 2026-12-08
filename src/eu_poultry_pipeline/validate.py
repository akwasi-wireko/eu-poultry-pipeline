"""Validate: turn the raw response into a typed Silver table, or reject the whole batch."""

import polars as pl

FIELDS = {
    "memberStateCode": "member_state_code",
    "memberStateName": "member_state_name",
    "beginDate": "begin_date",
    "endDate": "end_date",
    "price": "price_eur",
    "unit": "unit",
    "weekNumber": "week_number",
    "productName": "product_name",
    "priceType": "price_type",
}
KEY = ["member_state_code", "product_name", "price_type", "begin_date", "end_date"]

ALLOWED_PRICE_TYPES = [
    "Selling price",
    "Retail buying prices",
    "Non-retail buying prices",
]


def validate_poultry_prices(
    payload: list[dict],
    member_state: str = "ALL",
) -> pl.DataFrame:
    """Check the data contract and return clean Silver rows.

    Raises:
        ValueError: A field is missing or any row breaks a rule. One bad row rejects the batch.
    """
    if not isinstance(payload, list) or not all(isinstance(r, dict) for r in payload):
        raise ValueError(f"{member_state}: missing fields: {', '.join(sorted(FIELDS))}.")

    if not payload:
        return pl.DataFrame(
            schema={
                "member_state_code": pl.String,
                "member_state_name": pl.String,
                "begin_date": pl.Date,
                "end_date": pl.Date,
                "price_eur": pl.Float64,
                "unit": pl.String,
                "week_number": pl.Int64,
                "product_name": pl.String,
                "price_type": pl.String,
            }
        )

    missing = sorted({field for row in payload for field in FIELDS.keys() - row.keys()})
    if missing:
        raise ValueError(f"{member_state}: missing fields: {', '.join(missing)}.")

    raw = pl.DataFrame(
        {name: [row[name] for row in payload] for name in FIELDS},
        strict=False,
    )

    silver = raw.select(
        pl.col("memberStateCode")
        .cast(pl.String, strict=False)
        .str.strip_chars()
        .alias("member_state_code"),
        pl.col("memberStateName")
        .cast(pl.String, strict=False)
        .str.strip_chars()
        .alias("member_state_name"),
        pl.col("beginDate")
        .cast(pl.String, strict=False)
        .str.strip_chars()
        .str.to_date("%d/%m/%Y", strict=False)
        .alias("begin_date"),
        pl.col("endDate")
        .cast(pl.String, strict=False)
        .str.strip_chars()
        .str.to_date("%d/%m/%Y", strict=False)
        .alias("end_date"),
        pl.col("price")
        .cast(pl.String, strict=False)
        .str.replace_all(r"[€\s]", "")
        .str.replace(",", ".", literal=True)
        .cast(pl.Float64, strict=False)
        .alias("price_eur"),
        pl.col("unit").cast(pl.String, strict=False).str.strip_chars().alias("unit"),
        pl.col("weekNumber").cast(pl.Int64, strict=False).alias("week_number"),
        pl.col("productName").cast(pl.String, strict=False).str.strip_chars().alias("product_name"),
        pl.col("priceType").cast(pl.String, strict=False).str.strip_chars().alias("price_type"),
    )

    # The EU API returns New Year boundary weeks (e.g. 29/12/2025–04/01/2026)
    # twice with identical prices: once as week 52/53 and once as ISO week 1.
    same_observation = [*KEY, "member_state_name", "price_eur", "unit"]
    is_year_end_echo = (
        (pl.col("begin_date").dt.year() < pl.col("end_date").dt.year())
        & pl.col("week_number").is_between(1, 53)
        & (pl.col("week_number") > pl.col("week_number").min().over(same_observation))
    )
    silver = silver.filter(~is_year_end_echo.fill_null(False))

    rules = {
        "a value is missing or has the wrong type": pl.any_horizontal(pl.all().is_null()),
        "member_state_code is not a 2-letter uppercase ISO code": ~pl.col(
            "member_state_code"
        ).str.contains(r"^[A-Z]{2}$"),
        "begin_date is after end_date": pl.col("begin_date") > pl.col("end_date"),
        "price_eur is not positive": pl.col("price_eur") <= 0,
        "week_number is outside 1 to 53": ~pl.col("week_number").is_between(1, 53),
        "product_name is empty": pl.col("product_name") == "",
        "price_type is not an allowed price type": ~pl.col("price_type").is_in(ALLOWED_PRICE_TYPES),
        "duplicate record for the same state, product, price type, and dates": pl.struct(
            KEY
        ).is_duplicated(),
    }

    for problem, broken in rules.items():
        bad_rows = silver.filter(broken)
        if bad_rows.height:
            examples = bad_rows["begin_date"].head(3).to_list()
            raise ValueError(
                f"{member_state}: {problem} in {bad_rows.height} row(s), e.g. {examples}."
            )

    return silver.sort(KEY)

def unexpected_fields(payload: list[dict]) -> list[str]:
    """List fields the source sent that the contract doesn't use: an early sign of drift."""
    if not isinstance(payload, list):
        return []
    extra = {
        field
        for row in payload
        if isinstance(row, dict)
        for field in row.keys() - FIELDS.keys()
    }
    return sorted(extra)
