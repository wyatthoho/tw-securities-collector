# TW Securities Collector

Crawls TWSE-listed securities, their daily trading bars, and corporate action events (ex-rights/ex-dividend, ETF splits, par value changes, capital reductions) into PostgreSQL.

## Data Sources

All data comes from the Taiwan Stock Exchange (TWSE). Each collector calls the endpoint behind a public TWSE page; the page path shows where to see the same data in a browser.

| Data | Table | TWSE page | Endpoint |
|---|---|---|---|
| Securities | `securities` | 產品與服務 > 證券編碼 > 證券編碼查詢 > 證券編碼 單筆/多筆查詢 | `https://isin.twse.com.tw/isin/single_main.jsp?` |
| Daily bars | `daily_bars` | 交易資訊 > 盤後資訊 > 個股日成交資訊 | `https://www.twse.com.tw/exchangeReport/STOCK_DAY` |
| Ex-rights/ex-dividend | `ex_rights_events` | 市場公告 > 除權除息 > 計算結果表 | `https://www.twse.com.tw/rwd/zh/exRight/TWT49U` |
| ETF splits/reverse splits | `etf_split_events` | 市場公告 > ETF分割(反分割) > ETF分割(反分割)恢復買賣參考價格 | `https://www.twse.com.tw/rwd/zh/split/TWTCAU` |
| Par value changes | `par_value_change_events` | 市場公告 > 變更股票面額 > 變更股票面額恢復買賣參考價格 | `https://www.twse.com.tw/rwd/zh/change/TWTB8U` |
| Capital reductions | `capital_reduction_events` | 市場公告 > 普通股減資 > 股票減資恢復買賣參考價格 | `https://www.twse.com.tw/rwd/zh/reducation/TWTAUU` |

- **Daily bars:** the page itself now calls `/rwd/zh/afterTrading/STOCK_DAY`. The older `/exchangeReport/STOCK_DAY` used here returned identical data when checked in December 2026. TWSE provides this data from 2010-01-04 onward.
- **Ex-rights/ex-dividend:** TWSE rejects queries that start before 2003-05-05.
- **Capital reductions:** TWSE rejects queries that start before 2011-01-01, and "reducation" is TWSE's own spelling in the URL. The source lists a few events twice under a company's old and new names; the primary key keeps one. In two events (3536 on 2015-03-20, 3312 on 2018-04-10), a 除權 took effect on the same day; the table stores the reduction's reference price, not the combined 除權參考價.

### About the securities URL

The 證券編碼 單筆/多筆查詢 form (`single_i.jsp`) submits to `single_main.jsp` with a security code (`owncode`) or a name (`stockname`), and its JavaScript refuses an empty search. The collector calls `single_main.jsp` with no parameters, and the server then returns every security it knows: about 78,000 rows across all markets, including futures, options and warrants. The collector keeps only TWSE-listed (上市) stocks and ETFs.

## Requirements
- Python >= 3.12
- PostgreSQL

## Installation

```bash
pip install -e .
```

## Configuration

Set `POSTGRES_URL` in a `.env` file:

```
POSTGRES_URL=postgresql://user:password@host:port/dbname
```

## Database Setup

The collectors don't create tables. Run these statements once on a new database, for example in the Neon SQL Editor, before the first run.

```sql
CREATE TABLE securities (
    security_code     text PRIMARY KEY,
    isin_code         text,
    security_name     text,
    market_type       text,
    security_type     text,
    industry_category text,
    listing_date      date,
    cfi_code          text,
    note              text
);

CREATE TABLE daily_bars (
    security_code text NOT NULL REFERENCES securities (security_code),
    trade_date    date NOT NULL,
    opening_price numeric,
    closing_price numeric,
    lowest_price  numeric,
    highest_price numeric,
    price_change  text,
    trade_count   bigint,
    trade_shares  bigint,
    trade_value   bigint,
    note          text,
    PRIMARY KEY (security_code, trade_date)
);

CREATE INDEX idx_daily_bars_trade_date ON daily_bars (trade_date);

-- Ex-rights/ex-dividend events (除權息).
CREATE TABLE ex_rights_events (
    security_code       text NOT NULL,
    event_date          date NOT NULL,
    prior_closing_price numeric NOT NULL,
    reference_price     numeric NOT NULL,
    PRIMARY KEY (security_code, event_date)
);

-- ETF splits/reverse splits (分割/反分割).
CREATE TABLE etf_split_events (
    security_code       text NOT NULL,
    event_date          date NOT NULL,
    prior_closing_price numeric NOT NULL,
    reference_price     numeric NOT NULL,
    PRIMARY KEY (security_code, event_date)
);

-- Stock par value changes (變更面額), the way stocks split in Taiwan.
CREATE TABLE par_value_change_events (
    security_code       text NOT NULL,
    event_date          date NOT NULL,
    prior_closing_price numeric NOT NULL,
    reference_price     numeric NOT NULL,
    PRIMARY KEY (security_code, event_date)
);

-- Capital reductions (普通股減資); reason is 退還股款 or 彌補虧損.
CREATE TABLE capital_reduction_events (
    security_code       text NOT NULL,
    event_date          date NOT NULL,
    prior_closing_price numeric NOT NULL,
    reference_price     numeric NOT NULL,
    reason              text NOT NULL,
    PRIMARY KEY (security_code, event_date)
);
```

The event tables have no foreign key to `securities`, because TWSE also reports events for securities that `trading-collector` doesn't track.

## Usage

```bash
trading-collector    # securities + daily trading bars
events-collector     # corporate action events: ex-rights/ex-dividend, ETF splits, par value changes, capital reductions
```

## GitHub Actions

- `trading-collector` runs daily via [.github/workflows/trading.yml](.github/workflows/trading.yml).
- `events-collector` runs daily via [.github/workflows/events.yml](.github/workflows/events.yml).

Both workflows read `POSTGRES_URL` from a repository secret:

Settings > Secrets and variables > Actions > New repository secret
