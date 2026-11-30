"""Shared test setup."""

import pytest
from prefect.testing.utilities import prefect_test_harness


@pytest.fixture(scope="session", autouse=True)
def prefect_for_tests():
    """Run flows in tests against a throwaway Prefect database."""
    with prefect_test_harness(server_startup_timeout=90):
        yield


def make_payload(rows: int = 5, **first_row_changes) -> list[dict]:
    """Build a 5-row response shaped like the EU Poultry API, optionally altering row 1."""
    states = [
        ("PT", "Portugal", "€248.00"),
        ("ES", "Spain", "€222.00"),
        ("FR", "France", "€260.50"),
        ("DE", "Germany", "€255.10"),
        ("IT", "Italy", "€249.80"),
    ]
    payload = [
        {
            "memberStateCode": code,
            "memberStateName": name,
            "beginDate": "30/12/2024",
            "endDate": "05/01/2025",
            "price": price,
            "unit": "national currency/100kg",
            "weekNumber": 1,
            "productName": "Whole broiler (65%)",
            "priceType": "Selling price",
        }
        for code, name, price in states[:rows]
    ]
    if payload and first_row_changes:
        payload[0].update(first_row_changes)
    return payload
