from datetime import date

from conftest import make_payload

from eu_poultry_pipeline import config, extract, load
from eu_poultry_pipeline.flow import poultry_pipeline


def test_the_flow_runs_end_to_end_without_the_internet(tmp_path, monkeypatch):
    database = str(tmp_path / "test.sqlite3")
    monkeypatch.setattr(config, "DATABASE", database)
    monkeypatch.setattr(config, "BRONZE_DIR", str(tmp_path / "bronze"))
    monkeypatch.setattr(extract, "get_poultry_prices", lambda *args, **kwargs: make_payload())

    poultry_pipeline(start=date(2024, 12, 30), end=date(2025, 1, 5))

    assert load.count_rows(database) == {"poultry_prices": 5, "poultry_features": 5}
    assert len(list((tmp_path / "bronze").rglob("*.json"))) == 1


def test_a_temporary_failure_is_retried(tmp_path, monkeypatch):
    from eu_poultry_pipeline import flow as flow_module

    calls = []

    def flaky_fetch(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise extract.TemporarySourceError("Simulated timeout")

        return make_payload()

    monkeypatch.setattr(config, "DATABASE", str(tmp_path / "test.sqlite3"))
    monkeypatch.setattr(extract, "get_poultry_prices", flaky_fetch)
    # Don't wait between retries in a test.
    monkeypatch.setattr(flow_module, "fetch", flow_module.fetch.with_options(retry_delay_seconds=0))

    poultry_pipeline(start=date(2024, 12, 30), end=date(2025, 1, 5), write_bronze=False)

    assert len(calls) == 2


def test_new_source_fields_log_a_schema_drift_warning(tmp_path, monkeypatch):
    from eu_poultry_pipeline import flow as flow_module

    warnings = []

    class FakeLogger:
        def info(self, msg, *args):
            pass

        def warning(self, msg, *args):
            warnings.append(msg % args if args else msg)

    database = str(tmp_path / "test.sqlite3")
    monkeypatch.setattr(config, "DATABASE", database)
    monkeypatch.setattr(
        extract,
        "get_poultry_prices",
        lambda *args, **kwargs: make_payload(farmingMethod="Free range"),
    )
    monkeypatch.setattr(flow_module, "get_run_logger", lambda: FakeLogger())

    poultry_pipeline(start=date(2024, 12, 30), end=date(2025, 1, 5), write_bronze=False)

    assert len(warnings) == 1
    assert "['farmingMethod']" in warnings[0]
    assert load.count_rows(database) == {"poultry_prices": 5, "poultry_features": 5}
