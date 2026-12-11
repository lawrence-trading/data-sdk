# Broker codes (`order_no1_broker`)

`order_no1_broker` is a broker branch code (券商分點代號) with each character replaced through a fixed table.
Decoded, it is the `securities_trader_id` of FinMind's branch data (`FinMindWrapper.get_broker`).
The table is the same on every day of the data, and each code is one branch.

## Branch codes

A branch code has four characters: the first three identify the broker, the fourth the unit.

| fourth character | unit | example |
|---|---|---|
| `0` | head office | `9800` 元大 |
| `T` | proprietary desk (自營) | `980T` 元大自營 |
| any other digit or letter, upper or lower case | branch | `918B` 群益板橋, `592o` 元富新興 |

Brokers with many branches use several prefixes: every 元大 code starts with `98` (`9800` 元大, `9801` 元大城東, `9889` 元大員林).

## Decoding

| position | characters | rule |
|---|---|---|
| 1st, 3rd | digits | digit table |
| 2nd | a digit, or `A` (永豐金 `9A…`) | digit table; `A` stays `A` |
| 4th | a digit, `A`–`Z` or `a`–`z` | digit table; a letter goes through the letter table and keeps its case |

```
digit table   code  0123456789
              ID    8467502913

letter table  code  ABCDEFGHIJKLMNOPQRSTUVWXYZ
              ID    DHYKFXPCUZNSTAQVWLGJBMOERI
```

Codes and branch IDs are case-sensitive: `476U` is `592B` 元富永和, and `476u` is `592b` 元富板橋.
Keep the case when decoding and joining.

| `order_no1_broker` | branch ID | FinMind name |
|---|---|---|
| `0425` | `8560` | 新光 |
| `780U` | `918B` | 群益板橋 |
| `476w` | `592o` | 元富新興 |
| `705M` | `980T` | 元大自營 |
| `7A5M` | `9A0T` | 永豐金自營 |

```python
DIGITS = dict(zip("0123456789", "8467502913"))
LETTERS = dict(zip("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "DHYKFXPCUZNSTAQVWLGJBMOERI"))

def branch_id(code: str) -> str:
    """order_no1_broker -> branch ID (FinMind securities_trader_id)."""
    return "".join(
        DIGITS[c] if c.isdigit()
        else c if i < 3
        else LETTERS[c] if c.isupper()
        else LETTERS[c.upper()].lower()
        for i, c in enumerate(code)
    )
```

## Proprietary desks

Codes ending in `M` decode to IDs ending in `T`: the brokers' proprietary desks (33 codes, not all active every day).
Their `investor_type` is always `J`. On every day checked, their fills (all trade types) add up, per stock and side,
to the dealer (自營商, 自行買賣 + 避險) shares in TWSE's T86 report (三大法人買賣超日報).

## Hidden branches (隱藏分點)

Seven codes decode to IDs that have no name and no row of their own in FinMind's branch data for TWSE stocks.
FinMind counts their volume in another code of the same broker:

| `order_no1_broker` | branch ID | FinMind counts it in |
|---|---|---|
| `7003` | `9887` | `9800` 元大 |
| `7277` | `9699` | `9600` 富邦 |
| `7A74` | `9A95` | `9A00` 永豐金 |
| `7806` | `9182` | `9100` 群益 |
| `7659` | `9203` | `9200` 凱基 |
| `0007` | `8889` | `8888` 國泰敦南, a branch (國泰's head office is `8880`) |
| `490R` | `538L` | `5380` 第一金證 |

They carry far more volume than the head-office codes. In FinMind's `9800` 元大 for TWSE stocks, `9887` is 55–84% of the
volume depending on the day, `980T` most of the rest, and `9800` itself about 1% or less.

## Comparing with FinMind's branch data

FinMind's branch data for TWSE stocks has no rows for proprietary desks or hidden branches, and leaves out block trades.
Map each code to the FinMind ID that holds its volume, and drop `trade_type` 1:

```python
HIDDEN = {"9887": "9800", "9699": "9600", "9A95": "9A00", "9182": "9100",
          "9203": "9200", "8889": "8888", "538L": "5380"}

def finmind_id(code: str) -> str:
    """order_no1_broker -> the FinMind securities_trader_id that holds its volume."""
    b = branch_id(code)
    return b[:3] + "0" if b[3] == "T" else HIDDEN.get(b, b)
```

Summed per FinMind ID, stock and side, the fills then equal FinMind's shares exactly for about 98% or more of
(ID, stock, side) pairs, against 94–97% when codes are only decoded. Most of the rest differ by less than one board lot.

## Changes over time

A code appears or disappears only when its branch opens, closes or merges.
When 富邦 absorbed 日盛, 日盛's `116x` codes ended by 2023-04-07 and 富邦's new `961x`–`963x` codes started on 2023-04-10.
`A` is the only second-position letter in the data, so how other letters there are replaced
(台新's `9B…` codes, used from 2026) is unknown.
