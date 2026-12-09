"""Offline tests for the TWSE order/trade record readers (no network, no NFS)."""
import datetime as dt

import pandas as pd
import polars as pl
import pytest

from data_sdk.wrappers.tw_microdata_wrapper import (
    get_microdata_broker_mapping,
    get_microdata_orders,
    get_microdata_trades,
)

READERS = [(get_microdata_orders, "orders"), (get_microdata_trades, "trades")]


@pytest.fixture
def base(tmp_path, monkeypatch):
    monkeypatch.setenv("DATA_SDK_TW_MICRODATA_PATH", str(tmp_path))
    return tmp_path


def _write_day(base, kind):
    df = pl.DataFrame({
        "date": [dt.date(2025, 4, 30)] * 3,
        "code": ["2330", "0050", "2330"],
        "order_no1_broker": ["780U", "0425", "0425"],
    })
    path = base / kind / "year=2025" / "month=04" / "date=20250430" / "part-0.parquet"
    path.parent.mkdir(parents=True)
    df.write_parquet(path)
    return df


@pytest.mark.parametrize("reader,kind", READERS, ids=[k for _, k in READERS])
def test_reads_the_day_file_as_stored_in_either_date_form(base, reader, kind):
    df = _write_day(base, kind)
    assert reader("2025-04-30", lazy=True).collect().equals(df)
    assert reader("20250430", lazy=True).collect().equals(df)


@pytest.mark.parametrize("reader,kind", READERS, ids=[k for _, k in READERS])
def test_sid_filters_on_code_and_the_default_is_pandas(base, reader, kind):
    _write_day(base, kind)
    out = reader("2025-04-30", sid="2330")
    assert isinstance(out, pd.DataFrame)
    assert out["code"].tolist() == ["2330", "2330"]


@pytest.mark.parametrize("reader,kind", READERS, ids=[k for _, k in READERS])
def test_missing_day_raises_at_the_call_even_when_lazy(base, reader, kind):
    with pytest.raises(FileNotFoundError, match="date=20250430"):
        reader("2025-04-30", lazy=True)


def test_broker_mapping(base):
    with pytest.raises(FileNotFoundError):
        get_microdata_broker_mapping()
    df = pl.DataFrame({"enc_code": ["0425", "862M"], "broker_id": ["9268", None], "status": ["matched", "enc_unmatched"]})
    (base / "broker_mapping").mkdir()
    df.write_parquet(base / "broker_mapping" / "broker_mapping.parquet")
    assert get_microdata_broker_mapping(lazy=True).collect().equals(df)
    assert get_microdata_broker_mapping()["enc_code"].tolist() == ["0425", "862M"]
