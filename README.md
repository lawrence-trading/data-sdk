# data-sdk

## Integration w/ Jupyter

In your first block, you are required to install this repo via pip.
```
!pip install git+https://github.com/lawrence910426/data-sdk.git --force-reinstall
```

Then, you may now import the classes and use the data.
```python
from data_sdk import (
    FinMindWrapper,
    ShioajiWrapper,
    TEJWrapper,
    get_fop_order_book,
    get_fop_parquet,
    get_order_book_odd_lots,
    get_order_book_stocks,
    get_order_book_warrant,
)

shioaji_wrapper = ShioajiWrapper()
finmind_wrapper = FinMindWrapper()

df_ob = get_order_book_stocks("2026-01-02", is_twse=True, sid="2330")
df_odd = get_order_book_odd_lots("2026-01-02", is_twse=True, sid="2330")
df_warrant = get_order_book_warrant("2026-01-02", is_twse=True)
df_w_sid   = get_order_book_warrant("2026-01-02", is_twse=True, sid="700339")
```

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

## Installation

1.  Clone the repository:
    ```bash
    git clone https://github.com/lawrence910426/data-sdk.git
    cd data-sdk
    ```

2.  Install dependencies:
    ```bash
    pip install -r requirements.txt
    ```

3.  Install the package:
    ```bash
    pip install .
    ```

## Configuration

Set the following environment variables to configure the SDK:

### Cache Storage Paths
These variables govern where downloaded data is cached and read from.
If one is not set, it defaults to the current working directory and a
warning is printed to stderr.

```bash
export DATA_SDK_FINMIND_BROKER_PATH="/mnt/nfs/backup/finmind_broker"
export DATA_SDK_FINMIND_BROKER_WARRANT_PATH="/mnt/nfs/backup/finmind_broker/warrant_daily"
export DATA_SDK_SHIOAJI_TICKS_PATH="/mnt/nfs/backup/shioaji_ticks"
export DATA_SDK_SHIOAJI_FUTURES_TICKS_PATH="/mnt/nfs/backup/shioaji_futures_ticks"
export DATA_SDK_ORDER_BOOK_PARQUET_PATH="/mnt/nfs/backup/native_parquets"
export DATA_SDK_TEJ_ORDER_BOOK_PARQUET_PATH="/mnt/nfs/backup/tej_parquets"
export DATA_SDK_TEJ_CACHE_PATH="/mnt/nfs/backup/tej_cache"
export DATA_SDK_FOP_PARQUET_PATH="/mnt/nfs/backup/fop_parquets"
export DATA_SDK_VIX_PARQUET_PATH="/mnt/nfs/backup/taifex_vix/parquet"
export DATA_SDK_WARRANT_HISTORY_PATH="/mnt/nfs/backup/warrant_history"
export DATA_SDK_TW_MICRODATA_PATH="/mnt/nfs/backup/tw_microdata"
```

### API Keys
Required for fetching data from FinMind and Shioaji. TEJ reads need no key.

```bash
export FINMIND_API_TOKEN=your_token
export SHIOAJI_API_KEY=your_api_key
export SHIOAJI_SECRET_KEY=your_secret_key
```

### FinMind Rate Limiting
FinMind answers HTTP 402 once the hourly quota is gone, and its async client
drops the failed requests silently. Every FinMind caller draws from one token
bucket in a flock-guarded ledger, so separate processes share one budget.

```bash
export DATA_SDK_FINMIND_RATE_LIMIT=6000   # hourly quota; defaults to the account limit, else 600
export DATA_SDK_FINMIND_RATE_MARGIN=0.7   # fraction of the quota actually used
```

## Usage

### Wrappers

```python
from data_sdk import (
    FinMindWrapper,
    ShioajiWrapper,
    TEJWrapper,
    get_fop_order_book,
    get_fop_parquet,
    get_order_book_odd_lots,
    get_order_book_stocks,
    get_order_book_warrant,
)

# Read FinMind broker data. Reads never download: the archive is filled by a
# scheduled writer, and a missing day raises FileNotFoundError.
finmind = FinMindWrapper()
df = finmind.get_broker("2024-01-02", "2330")
day = finmind.get_broker_day("2024-01-02", sids=["2330", "2317"])

# Filling the archive is not part of this SDK: the scheduled writer lives in
# sysadmin-utils (finmind_wrapper/broker_writer.py) and runs as galileo.

# Warrant branch report (TaiwanStockWarrantTradingDailyReport, from 2023-06-21):
# same layout and columns, one file per day under DATA_SDK_FINMIND_BROKER_WARRANT_PATH.
# Reads are pure; filter by warrant code and/or branch code.
wide = finmind.get_broker("2026-08-06", sid="700448", warrant=True)      # one warrant, every branch
desk = finmind.get_broker("2026-08-06", trader_id="9227", warrant=True)  # one branch, every warrant
day  = finmind.get_broker_day("2026-08-06", warrant=True)


# Get Shioaji order book data (downloads if missing)
shioaji = ShioajiWrapper()
df_ticks = shioaji.get_order_book("2024-01-02", "2330")

# Get Shioaji futures ticks (downloads if missing; code = product, continuous
# near-month alias, or month symbol)
df_fut = shioaji.get_futures_ticks("2024-08-01", "CDFR1")
df_contracts = shioaji.get_futures_contracts()  # currently-listed contracts only

# TEJ monthly revenue announcements (TWN/EWSALE), read from the shared CSV
# cache in DATA_SDK_TEJ_CACHE_PATH; no token, no TEJ call. The cache is
# refreshed by sysadmin-utils' tej_wrapper/refresh_ewsale.py (datacron).
# Columns: coid, mdate (revenue month), annd_s (announcement date),
# d0001/d0002/d0003 (revenue, prior-year revenue, YoY %)
tej = TEJWrapper()
df_rev = tej.get_ewsale()

# Order book from parquet (requires DATA_SDK_ORDER_BOOK_PARQUET_PATH)
df_ob = get_order_book_stocks("2026-01-02", is_twse=True, sid="2330")
df_ob_day = get_order_book_stocks("2026-01-02", is_twse=True)  # entire day, TEJ if present else native
df_ob_native = get_order_book_stocks("2026-01-02", is_twse=True, mode="native")  # own capture only
df_ob_tej = get_order_book_stocks("2021-06-29", is_twse=True, mode="tej")        # TEJ only
df_odd = get_order_book_odd_lots("2026-01-02", is_twse=True, sid="2330")
df_warrant = get_order_book_warrant("2026-01-02", is_twse=True)           # all warrants
df_w_sid   = get_order_book_warrant("2026-01-02", is_twse=True, sid="700339")  # single warrant
```

### TWSE order and trade records (委託檔 / 成交檔)

TWSE order and trade records, one file per day from 2022-04-01 to 2025-04-30
(requires `DATA_SDK_TW_MICRODATA_PATH`). `order_no1_broker` is an anonymised broker code;
the broker code table maps it (`enc_code`) to `broker_id` / `broker_name`. Codes it could not
match (`status` = `enc_unmatched`) have no broker: about 40% of orders and 4% of trades on 2025-04-30, varying by stock.

```python
from data_sdk import get_microdata_broker_mapping, get_microdata_orders, get_microdata_trades

orders = get_microdata_orders("2025-04-30", sid="2330")
trades = get_microdata_trades("2025-04-30", lazy=True)  # entire day as a LazyFrame
brokers = get_microdata_broker_mapping()
orders = orders.merge(brokers[["enc_code", "broker_id", "broker_name"]],
                      left_on="order_no1_broker", right_on="enc_code", how="left")
```

Columns and codes follow the exchange's file layouts:
[ORD 委託檔](https://eshop.tpex.org.tw/uploadFile/upload/product/2c92e0139984eab70199894255d7000c.pdf),
[MTH 成交檔](https://eshop.tpex.org.tw/uploadFile/upload/product/2c92e0139984eab70199892f7fcf0005.pdf).

Columns in both files:

| column | type | meaning |
|---|---|---|
| `date` | date | trading day |
| `code` | str | stock code |
| `buy_sell` | cat | `B` buy, `S` sell |
| `trade_type` | u8 | `0` regular board lot, `1` block trade (鉅額), `2` odd lot (零股) |
| `price_type` | u8 | `1` market, `2` limit |
| `time_restriction` | u8 | `0` ROD, `3` IOC, `4` FOK |
| `order_type` | u8 | `0` cash, `1` margin buy (證金), `2` short sale (證金), `3` margin buy (broker), `4` short sale (broker), `5` securities-lending sale, `6` securities-lending sale (hedge) |
| `investor_type` | cat | `I` individual, `J` other institution, `F` foreign, `M` investment trust fund |
| `order_no1_broker` | str | anonymised broker code |
| `order_no2` | str | the broker's order ticket number (委託書編號) |

Order records (`get_microdata_orders`), one row per order event:

| column | type | meaning |
|---|---|---|
| `order_time` | time | time of the event |
| `changed_trade_code` | u8 | `1` new buy, `2` reduce buy, `3` cancel buy, `4` new sell, `5` reduce sell, `6` cancel sell, `7` price change (buy), `8` price change (sell) |
| `order_price` | decimal(10,2) | `0` = market order; on a price change, the new price |
| `changed_volume` | i32 | shares, signed: + new quantity, − quantity reduced or cancelled; on a price change, the quantity still open |
| `order_channel` | cat | `1` normal, `2` automated, `3` DMA, `4` internet, `5` voice, `6` API; `''`, `A`, `D`, `I`, `V`, `P` are the same six from another protocol |
| `order_data_type` | cat | `B` entered by the broker, `A` generated by the system, `''` after-hours fixed-price order (14:00–14:30; not in the exchange's layout) |

Trade records (`get_microdata_trades`), one row per side of a fill:

| column | type | meaning |
|---|---|---|
| `trade_time` | time | time of the fill |
| `trade_no` | u32 | fill number, unique across the market for the day |
| `trade_price` | decimal(10,2) | fill price |
| `trade_volume` | i64 | shares filled |

- One order is (`code`, `order_no1_broker`, `order_no2`): its order rows are its events in time order, and its fills carry the same three columns. Some fills have no order, because the exchange adjusted trades for broker errors and omnibus accounts.
- When summing `changed_volume` over an order's rows, leave out codes 7 and 8: they repeat the open quantity instead of changing it. Fills are not order rows; they are in the trade records.
- Most fills have a buy row and a sell row with the same `trade_no`; some have only one side.
- A fill's `order_type` can differ from its order's (about 2% of fills, mostly margin vs cash).

### Use LazyFrame for parquet reads (recommended)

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

### Crawlers

```python
from data_sdk.crawlers import get_intraday_lending_info

df_combined = get_intraday_lending_info("2024-01-02")
```

See `examples/example_crawler.py` for a complete example.

# More features

- [TAIFEX](docs/taifex/README.md): intraday VIX, futures/options market-data parquets and the order book rebuilt from them.
