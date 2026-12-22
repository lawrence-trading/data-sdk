# Order books

`match_time` comes back as `"HH:MM:SS.ffffff"`. That column is computed, so a filter on it
cannot reach the parquet's row-group statistics and forces a full scan. Pass
`format_match_time=False` to keep the on-disk `Int64` (`HHMMSSffffff`) and let the predicate
push down, which is what you want when scanning a whole day for a narrow time window.

```python
import polars as pl

pre_open = (
    get_order_book_stocks("2026-01-02", is_twse=True, lazy=True, format_match_time=False)
    .filter(pl.col("match_time") < 90_000_000_000)
    .collect()
)
```

`get_order_book_stocks` reads two sources of the same Format 6 feed, chosen with `mode`:

- `mode="native"`: our own capture in `DATA_SDK_ORDER_BOOK_PARQUET_PATH` (from 2025-06-02).
- `mode="tej"`: the TEJ conversion in `DATA_SDK_TEJ_ORDER_BOOK_PARQUET_PATH` (2020-06-01 to 2026-06-30). `timestamp` is null.
- `mode="merged"` (default): the TEJ file when the day has one, otherwise the native file. A day in neither raises `FileNotFoundError`.

One parquet is read in every mode, so filters on the returned `LazyFrame` push down to it.

```python
native = get_order_book_stocks("2026-01-02", is_twse=True, mode="native")
tej    = get_order_book_stocks("2022-03-01", is_twse=False, mode="tej")
```

## Use LazyFrame for parquet reads (recommended)

When reading order-book parquet files, prefer `lazy=True` so the SDK returns a Polars `LazyFrame`.
This is recommended because it can significantly reduce parquet I/O by pushing filters/projections down to the parquet scan before materialization.

```python
from data_sdk import get_order_book_stocks
import polars as pl

# Return LazyFrame instead of eager pandas DataFrame
lf = get_order_book_stocks("2026-01-02", is_twse=True, lazy=True)

# Apply additional filters/columns lazily, then collect only when needed
df = (
    lf.filter(
        (pl.col("stock_code") == "2330")
        & (pl.col("match_time") > "13:25:00.00000")
    )
      .select(["match_time", "stock_code", "bid_price", "ask_price"])
      .collect()
      .to_pandas()
)
```

If you already know the stock id, you can also pass `sid` directly to reduce scanned data:

```python
lf = get_order_book_stocks("2026-01-02", is_twse=True, sid="2330", lazy=True)
df = lf.collect().to_pandas()
```

## Odd lots

`get_order_book_odd_lots` returns the intraday odd-lot (盤中零股) feed, one row per exchange message.

- Trial matches: rows with `status_note & 128` set are trial matches (試撮), and their deal fields are hypothetical. Filter on this bit rather than on the time: since 2026-12-07 trial matches start at 08:30 and, for stocks whose opening is delayed, last until about 09:02.
- Session times: since 2026-12-07 the first match is at 09:00; before that, trial matches started at 09:00 and the first match was at 09:10.
- End of day: the last row of each day is a marker with `stock_code` `"000000"`, not a stock.
- A null bid or ask price and volume means that level is not shown; it is not zero.
- A row with `deal_price` set and `deal_volume` 0 is a postponed match; the price is the last trade's.
- Volumes are in shares. Use `cumulative_volume` for a stock's volume so far; summing `deal_volume` comes up short on the days with missing messages listed in the appendix.
- 00636K, 00657K, 00668K and 00687C trade in units of 100 shares; other securities trade in units of 1,000 shares.
- Securities without price limits can trade at extreme prices (for example bond ETFs at 0.01 or 9,999.95). These are real trades.
- `timestamp` is the recorder's clock at capture and can be minutes or hours off. Use `match_time` for the exchange's time.
- `checksum` and `terminal_code` are not filled and are always 0.
- Odd-lot reference and limit prices (exchange Format 22) are not stored.
- A file dated on a day without trading comes from an exchange test session, not from trading.

## Appendix: incomplete odd-lot days

> [!WARNING]
> Some odd-lot days are missing or incomplete because messages were lost before they were recorded.

<details>
<summary>Missing days and messages</summary>

| Date | Market | Problem |
|---|---|---|
| 2025-10-21 | TWSE | No data |
| 2025-10-21 | TPEx | No data |
| 2025-12-22 | TWSE | 189 messages missing |

Days with missing messages. `cumulative_volume` is still correct on these days; summing `deal_volume` is not.

| Date | Market | Missing messages |
|---|---|---|
| 2025-08-28 | TWSE | 1 |
| 2025-09-01 | TPEx | 10 |
| 2025-09-04 | TPEx | 7 |
| 2025-09-04 | TWSE | 1 |
| 2025-09-12 | TWSE | 1 |
| 2025-09-15 | TPEx | 8 |
| 2025-09-24 | TPEx | 2 |
| 2025-09-24 | TWSE | 8 |
| 2025-09-26 | TPEx | 13 |
| 2025-09-26 | TWSE | 25 |
| 2025-10-03 | TWSE | 3 |
| 2025-10-09 | TWSE | 4 |
| 2025-10-13 | TPEx | 22 |
| 2025-10-13 | TWSE | 51 |
| 2025-10-15 | TPEx | 4 |
| 2025-10-15 | TWSE | 7 |
| 2025-10-17 | TWSE | 6 |
| 2025-10-29 | TPEx | 5 |
| 2025-10-29 | TWSE | 1 |
| 2025-10-30 | TPEx | 8 |
| 2025-10-30 | TWSE | 16 |
| 2025-10-31 | TPEx | 4 |
| 2025-11-03 | TWSE | 12 |
| 2025-11-05 | TPEx | 4 |
| 2025-11-05 | TWSE | 13 |
| 2025-11-06 | TPEx | 1 |
| 2025-11-06 | TWSE | 5 |
| 2025-11-10 | TWSE | 2 |
| 2025-11-14 | TPEx | 3 |
| 2025-11-17 | TWSE | 2 |
| 2025-12-01 | TPEx | 6 |
| 2025-12-01 | TWSE | 8 |
| 2025-12-02 | TWSE | 3 |
| 2025-12-16 | TWSE | 1 |
| 2025-12-18 | TWSE | 1 |
| 2025-12-19 | TPEx | 4 |
| 2025-12-26 | TWSE | 1 |
| 2025-12-29 | TWSE | 2 |
| 2026-01-02 | TPEx | 3 |
| 2026-01-02 | TWSE | 6 |
| 2026-01-05 | TWSE | 4 |
| 2026-01-07 | TPEx | 16 |
| 2026-01-07 | TWSE | 7 |
| 2026-01-08 | TWSE | 3 |
| 2026-01-09 | TPEx | 1 |
| 2026-01-09 | TWSE | 7 |
| 2026-01-12 | TWSE | 2 |
| 2026-01-13 | TPEx | 12 |
| 2026-01-13 | TWSE | 20 |
| 2026-01-15 | TWSE | 1 |
| 2026-01-16 | TWSE | 11 |
| 2026-01-19 | TWSE | 9 |
| 2026-01-20 | TWSE | 1 |
| 2026-01-23 | TWSE | 7 |
| 2026-01-27 | TPEx | 10 |
| 2026-01-27 | TWSE | 14 |
| 2026-01-28 | TWSE | 3 |
| 2026-01-29 | TPEx | 12 |
| 2026-01-29 | TWSE | 19 |
| 2026-01-30 | TPEx | 3 |
| 2026-01-30 | TWSE | 8 |
| 2026-02-02 | TPEx | 4 |
| 2026-02-02 | TWSE | 12 |
| 2026-02-03 | TWSE | 1 |
| 2026-02-04 | TWSE | 2 |
| 2026-02-05 | TPEx | 3 |
| 2026-02-05 | TWSE | 7 |
| 2026-02-06 | TPEx | 48 |
| 2026-02-06 | TWSE | 52 |
| 2026-02-09 | TPEx | 14 |
| 2026-02-09 | TWSE | 8 |
| 2026-02-10 | TPEx | 1 |
| 2026-02-10 | TWSE | 2 |
| 2026-02-23 | TPEx | 3 |
| 2026-02-25 | TWSE | 1 |
| 2026-02-26 | TWSE | 7 |
| 2026-03-02 | TPEx | 23 |
| 2026-03-02 | TWSE | 61 |
| 2026-03-03 | TPEx | 18 |
| 2026-03-03 | TWSE | 64 |
| 2026-03-04 | TPEx | 95 |
| 2026-03-04 | TWSE | 230 |
| 2026-03-05 | TWSE | 1 |
| 2026-03-06 | TPEx | 1 |
| 2026-03-06 | TWSE | 5 |
| 2026-03-09 | TPEx | 11 |
| 2026-03-09 | TWSE | 8 |
| 2026-03-10 | TPEx | 9 |
| 2026-03-12 | TPEx | 3 |
| 2026-03-12 | TWSE | 3 |
| 2026-03-13 | TWSE | 4 |
| 2026-03-16 | TPEx | 1 |
| 2026-03-16 | TWSE | 1 |
| 2026-03-17 | TWSE | 4 |
| 2026-03-18 | TPEx | 2 |
| 2026-03-18 | TWSE | 1 |
| 2026-03-19 | TWSE | 9 |
| 2026-03-20 | TPEx | 4 |
| 2026-03-20 | TWSE | 43 |
| 2026-03-23 | TPEx | 9 |
| 2026-03-23 | TWSE | 21 |
| 2026-03-24 | TWSE | 5 |
| 2026-03-26 | TWSE | 6 |
| 2026-03-30 | TWSE | 4 |
| 2026-03-31 | TWSE | 6 |
| 2026-04-01 | TWSE | 1 |
| 2026-04-02 | TPEx | 17 |
| 2026-04-02 | TWSE | 19 |
| 2026-05-06 | TWSE | 2 |
| 2026-06-26 | TPEx | 12 |
| 2026-06-26 | TWSE | 30 |

</details>
