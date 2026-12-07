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

## Placebo test: control for price path (momentum)

The Phase 5c placebo moves each trade to a random date but keeps the same insider, company and direction. It does not match on what the stock was doing before the trade. Some of the insiders' edge could therefore come from reading the stock's trend (e.g. selling after a big run-up, buying after a big drop) rather than from private information.

Improvement: draw placebo dates only from days with a similar prior return (e.g. same decile of the stock's past 20- and 60-day return). If the edge survives this matching, it is much harder to explain as momentum or contrarian timing.

## 10b5-1 plans before vs after the 2023 SEC rule

Phase 5c found that 10b5-1 plan trades still beat the placebo (+11.2 pp), even though plan trades are supposed to be pre-scheduled and "blind". In 2023 the SEC added a cooling-off period (roughly 90 days for officers and directors between adopting a plan and the first trade), effective April 1, 2023.

Improvement: split plan trades into before and after April 2023 and rerun the placebo on each half. If the edge shrinks after the rule, that supports the idea that some plans were adopted or changed shortly before news. (Planned as part of Phase 5d; keep it here if it does not make the final report.)

## Joint-filing deduplication

Some trades are reported on several Form 4s at once (e.g. a 10% owner and its affiliated funds, as in the Carvana filings). Counting each filing separately can double-count one economic trade. Improvement: collapse joint filings into one trade by (issuer, date, shares, price) before scoring and statistics.
