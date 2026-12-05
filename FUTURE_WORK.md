# InsiderWatch: future improvements

Ideas we decided not to build now, to mention in the report's "Future work" section.

## Beta-adjusted (market model) abnormal returns

Today we use **market-adjusted** abnormal returns: stock return minus SPY return over the same window (Phase 3).

This assumes every stock moves one-for-one with the market. In reality some stocks move more (e.g. tech, beta around 1.5) and some less (e.g. utilities, beta around 0.6).

Improvement: estimate each stock's beta (and alpha) from a pre-event window, e.g. trading days -250 to -30, and compute

    abnormal return = stock return - (alpha + beta * SPY return)

This is the standard "market model" used in event studies, and it would make abnormal returns more accurate for high- and low-beta stocks.

## Size-matched benchmark

Phase 3 shows negative median abnormal returns for almost everything (e.g. median 20-day return after 8-Ks is -1.1%, and after insider trades -1.2%). Part of this is a benchmark mismatch: many filers are small caps, which lagged the large-cap SPY over 2021-2025.

Improvement: compare each stock to a benchmark of similar size (e.g. Russell 2000 ETF IWM for small caps, or size-decile portfolios) instead of SPY for every stock.

## Second price source

Stooq's bulk file has no prices for delisted or acquired companies and is missing some active tickers (e.g. EA, CFLT). About 16% of insider trades and 46% of 8-Ks get no return, and results lean toward companies that survived (survivorship bias). A second source (e.g. CRSP via WRDS, or per-ticker downloads) would close this gap.
