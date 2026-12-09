from pathlib import Path
from typing import Optional, Union

import pandas as pd
import polars as pl

from .paths import env_path


def _microdata_base_path() -> Path:
    return env_path("DATA_SDK_TW_MICRODATA_PATH")


def _existing(path: Path) -> Path:
    if not path.exists():
        raise FileNotFoundError(path)
    return path


def _read_day(kind: str, day: str, sid: Optional[str], lazy: bool) -> Union[pd.DataFrame, pl.LazyFrame]:
    d = day.replace("-", "")
    path = _microdata_base_path() / kind / f"year={d[:4]}" / f"month={d[4:6]}" / f"date={d}" / "part-0.parquet"
    df_lazy = pl.scan_parquet(str(_existing(path)))
    if sid is not None:
        df_lazy = df_lazy.filter(pl.col("code") == sid)
    if lazy:
        return df_lazy
    return df_lazy.collect().to_pandas()


def get_microdata_orders(
    day: str,
    sid: Optional[str] = None,
    lazy: bool = False,
) -> Union[pd.DataFrame, pl.LazyFrame]:
    """Load TWSE order records (委託檔) for a given day, optionally filtered by stock.

    Path is taken from DATA_SDK_TW_MICRODATA_PATH (e.g. /mnt/nfs/backup/tw_microdata);
    files are orders/year=YYYY/month=MM/date=YYYYMMDD/part-0.parquet, 2022-04-01 .. 2025-04-30.
    `order_no1_broker` is an anonymised broker code: join it to `enc_code` of
    get_microdata_broker_mapping() for the broker. A missing day raises FileNotFoundError.

    Args:
        day: Trading day, e.g. "2025-04-30" or "20250430".
        sid: Stock code (`code` column). If None, returns the entire day for all stocks.
        lazy: If True, return a polars LazyFrame; otherwise collect and return pandas DataFrame.
    """
    return _read_day("orders", day, sid, lazy)


def get_microdata_trades(
    day: str,
    sid: Optional[str] = None,
    lazy: bool = False,
) -> Union[pd.DataFrame, pl.LazyFrame]:
    """Load TWSE trade records (成交檔) for a given day, optionally filtered by stock.

    Files are trades/year=YYYY/month=MM/date=YYYYMMDD/part-0.parquet under
    DATA_SDK_TW_MICRODATA_PATH; otherwise as get_microdata_orders().
    """
    return _read_day("trades", day, sid, lazy)


def get_microdata_broker_mapping(lazy: bool = False) -> Union[pd.DataFrame, pl.LazyFrame]:
    """Load the broker code table, broker_mapping/broker_mapping.parquet under DATA_SDK_TW_MICRODATA_PATH.

    `enc_code` is the `order_no1_broker` code of the order and trade records; `broker_id` and
    `broker_name` are null where `status` is "enc_unmatched", and "real_unmatched" rows have no `enc_code`.
    """
    df_lazy = pl.scan_parquet(str(_existing(_microdata_base_path() / "broker_mapping" / "broker_mapping.parquet")))
    if lazy:
        return df_lazy
    return df_lazy.collect().to_pandas()
