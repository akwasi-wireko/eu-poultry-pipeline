import pytest
from conftest import make_payload

from eu_poultry_pipeline import load
from eu_poultry_pipeline.validate import validate_poultry_prices


def test_loading_the_same_batch_twice_changes_nothing(tmp_path):
    database = str(tmp_path / "test.sqlite3")
    silver = validate_poultry_prices(make_payload(), "ALL")

    load.save(database, silver)
    load.save(database, silver)

    assert load.count_rows(database) == {
        "poultry_prices": 5,
        "poultry_features": 5,
    }
    assert str(load.latest_date(database)) == "2024-12-30"
    assert str(load.latest_date(database, "PT")) == "2024-12-30"


def test_a_failure_halfway_through_save_rolls_back_silver(tmp_path, monkeypatch):
    database = str(tmp_path / "test.sqlite3")
    initial = validate_poultry_prices(make_payload(rows=1), "PT")
    load.save(database, initial)

    def boom(_stored):
        raise RuntimeError("boom")

    monkeypatch.setattr(load, "build_features", boom)
    bigger_batch = validate_poultry_prices(make_payload(rows=5), "ALL")

    with pytest.raises(RuntimeError, match="boom"):
        load.save(database, bigger_batch)

    assert load.count_rows(database) == {
        "poultry_prices": 1,
        "poultry_features": 1,
    }
