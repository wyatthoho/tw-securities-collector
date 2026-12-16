# TW Securities Collector

Crawls TWSE-listed securities, their daily trading bars, and corporate action events (ex-rights/ex-dividend, stock splits) into PostgreSQL.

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

-- ETF splits/reverse splits (分割/反分割) and stock par value changes (變更面額).
CREATE TABLE split_events (
    security_code       text NOT NULL,
    event_date          date NOT NULL,
    prior_closing_price numeric NOT NULL,
    reference_price     numeric NOT NULL,
    PRIMARY KEY (security_code, event_date)
);
```

The event tables have no foreign key to `securities`, because TWSE also reports events for securities that `trading-collector` doesn't track.

## Usage

```bash
trading-collector    # securities + daily trading bars
events-collector     # corporate action events: ex-rights/ex-dividend + splits
```

## GitHub Actions

- `trading-collector` runs daily via [.github/workflows/trading.yml](.github/workflows/trading.yml).
- `events-collector` runs daily via [.github/workflows/events.yml](.github/workflows/events.yml).

Both workflows read `POSTGRES_URL` from a repository secret:

Settings > Secrets and variables > Actions > New repository secret
