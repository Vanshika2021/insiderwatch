# Phase 6: can we predict, at trade time, which trades are followed by big news?

## Summary in plain English

- **The question.** When a Form 4 is filed, can we tell whether the company will file a *material* 8-K within the next 30 trading days that moves the stock in the insider's favor (up after a buy, down after a sale)? We used only information available on the filing date.
- **Yes, somewhat better than chance, but mostly for reasons that have nothing to do with the insider.**
  - On the 2023–2025 test set, 5.8% of trades are followed by such news.
  - The gradient-boosted trees model (GBT) ranks trades with **ROC-AUC 0.79** and **PR-AUC 0.17**.
  - Among its top 5% of trades, **24.7%** are followed by such news, about **4×** the base rate.
- **Why it works.** The strongest features describe the *stock and the company's news calendar*, not the insider:
  - how volatile the stock was over the last 60 days;
  - how low the share price is;
  - how many other Form 4s were just filed (insiders trade in the open window right after earnings);
  - how long since the last earnings 8-K;
  - how often the company's past 8-Ks were material.

  Role, trade size and routine/opportunistic history add almost nothing. This matches Phases 5a and 5b.
- **The trade-level top 1% is misleading for GBT.** It is 57% MicroStrategy sale lots, none of them followed by such news, so its top-1% precision is only 9.2%. If each (issuer, day, buy/sell) cluster is counted once, GBT is steady: **24.9% precision in the top 1%** and **22.4% in the top 5%** (about 4× the base rate), with ROC-AUC 0.81.
- **rule_score and ml_score look far better (PR-AUC 0.71 and 0.30), but the comparison is not fair.** Both use the linked 8-K itself, which happens *after* the trade. rule_score's 40-point event part is almost the label. With only the parts of rule_score known at trade time (size, role, history, 10b5-1), it is **no better than chance** (ROC-AUC 0.48).
- **Leakage fixed:**
  - The material cutoff is now computed from 2015–2021 8-Ks only: **14.13%** instead of the all-years 16.58%.
  - Trades whose 30-day label window crosses into the next split were dropped.
  - Every feature is known at filing time (list below).
- **What it means for InsiderWatch.**
  - The model is a **"news is likely soon" prior**: it says when a material 8-K is likely, not whether the insider knew about it.
  - It could set the order of a review queue, but it is not an alert on its own.
  - A high score is not evidence of wrongdoing.

Scripts:
- `jobs/analysis/phase6_model.py` (features, label, models, metrics)
- `jobs/analysis/phase6_check.py` (concentration and clustered metrics)
- `jobs/analysis/phase6_chart.py` (chart)
- driver: `scripts/run_phase6.sh`

Unit tests: `tests/test_phase6.py` (label rule, the 1–30-day window, 8-K history counted only from day +6, price features ending on day −1).

Run on 2026-12-09 on YARN (`IW_RUN=full`, 4 executors × 4g): the model job took **601 s**. Local outputs on the master are in `~/iw_phase6/`.

| Output (new paths) | Contents |
|---|---|
| `shared/full/gold/phase6/features` | One row per sampled trade: keys, split, `purged`, labels, all features, baseline scores (partitioned by `split`) |
| `shared/full/gold/phase6/predictions` | Keys, split, `purged`, `label`, `label_orig`, `p_lr`, `p_gbt`, `rule_score_v1`, `rule_score`, `ml_score`, `rule_tradetime` |
| `shared/full/gold/phase6/models/lr`, `models/gbt` | Fitted Spark ML models |

No existing table was changed.

## Method

**Sample.** Every trade in `full/gold/alerts_v2` (so `price_outlier` and `value_outlier` are already excluded) that also has a close on its trade date (`price_flag != no_close`). That keeps it to issuers with prices, so 8-K materiality is mostly known.

**Label.** A trade is positive (label = 1) when both hold:
- **Same link as Phase 4:** the issuer files an 8-K or 8-K/A 1–30 trading days after the trade. The nearest *material* one is kept (otherwise the nearest one), with ties going to the lower accession number.
- **Material and on the insider's side:** that 8-K has |ar_5| ≥ the cutoff and moves the right way (P and ar_5 > 0, or S and ar_5 < 0). ar_5 is raw, not winsorized.

**Leakage fixes.**
1. **Cutoff from training years only.** The cutoff is the 90th percentile of |ar_5| over 8-Ks filed in **2015–2021**: **14.13%**. `event_returns.material` uses all years (16.58%), so later, more volatile years were setting the bar for earlier ones. The old definition is kept as `label_orig` for a sensitivity check.
2. **Purge at split edges.** A trade is used only if its whole 30-day label window ends inside its own split. Train labels therefore never look at 2022 8-Ks, and validation labels never look at 2023. Test trades whose window runs past the end of the data were also dropped, because their label is incomplete.
3. **Features known at filing time only** (table below). Nothing from the linked 8-K, the trade's later returns, `rule_score` or `ml_score` goes into the model. A unit test checks that list.

**Split** (by year of `trans_date`):

| Split | Years | Trades used | Purged | Positives | Base rate | `label_orig` positives | No priced 8-K in window (counted as 0) |
|---|---|---:|---:|---:|---:|---:|---:|
| train | 2015–2021 | 525,265 | 14,696 | 22,451 | 4.27% | 17,030 | 10,676 |
| validate | 2022 | 70,485 | 10,687 | 4,837 | 6.86% | 3,751 | 1,094 |
| test | 2023–2025 | 254,996 | 12,411 | 14,897 | 5.84% | 11,698 | 1,944 |

- **Why the base rate isn't Phase 4's 3.9%.** Phase 4's figure was over 2021–2025 trades with the all-years cutoff, and included unpriced trades. A lower cutoff and a priced-only sample give more positives.
- **The last column** counts trades whose window holds only 8-Ks with no ar_5. Their label is unknown and they are treated as negatives: 2.0% of train trades, 0.8% of test.

**Models** (Spark ML, trained on train only; settings picked by validation PR-AUC; test scored once):

| Model | Settings tried (validation PR-AUC) | Chosen |
|---|---|---|
| Logistic regression (standardized, L2) | regParam 0: 0.113 · 0.001: 0.114 · **0.01: 0.115** | regParam 0.01 |
| Gradient-boosted trees (subsample 0.8, step 0.1) | **depth 4, 60 trees: 0.191** · depth 6, 100 trees: 0.165 | depth 4, 60 trees |

**Baselines.**
- `rule_score_v1` (= `gold/alerts.rule_score`) and `rule_score` (v2).
- `ml_score`. Trades under $10k have no `ml_score` and are ranked last.
- `rule_tradetime` = `rs_size + rs_role + rs_history + rs_10b5_1`: the parts of rule_score known at trade time.

**Metrics.**
- ROC-AUC and PR-AUC.
- **Precision at top k%:** the share of positives among the top k% of trades by score. Ties are broken by a fixed hash of the trade key.

## Features (all known when the Form 4 is filed)

| Feature | Why it is known at trade time |
|---|---|
| `log_value` | log10(value + 1); shares and price are on the Form 4 |
| `log_price` | log10(trade price); on the Form 4 |
| `log2_vs_median` | log2(value / the insider's median value over earlier-dated trades), clipped to ±6; 0 with no history |
| `has_history` | 1 if the insider has earlier-dated trades |
| `is_purchase` | Trade code P vs S; on the Form 4 |
| `is_officer`, `is_director`, `is_ten_pct` | Role; on the Form 4 |
| `is_routine`, `is_opportunistic` | Routine label for year Y, built from years Y−1..Y−3 only |
| `plan` | 10b5-1 checkbox or plan footnote / REMARKS; text of this filing |
| `young_plan` | Plan adopted < 90 days before the trade; dates from this filing's footnotes |
| `plan_age_known` | 1 if an adoption date was parsed from this filing |
| `log_plan_age` | log1p(plan age in days) when known, else 0 |
| `filing_lag` | filing_date − trans_date in days, clipped to 0..60 |
| `n_lots_filing` | Number of lots on this Form 4 |
| `filings_same_dir_20` | Form 4 filings for this issuer and direction filed in the 20 trading days before this filing's day |
| `ret_pre_5`, `ret_pre_20`, `ret_pre_60` | Stock return up to the close of day −1 (the day before the trade) |
| `vol_60` | Std of daily returns over trading days −60..−1 (null with < 40 returns) |
| `has_px_hist` | 1 if that 60-day history exists |
| `n_8k_252` | The issuer's 8-Ks filed in the 252 trading days before the trade day |
| `mat_rate_504`, `n_priced_504` | Share of the issuer's priced 8-Ks in the prior 504 trading days that were material (train cutoff), and how many there were. An 8-K counts only from its day +6, after its ar_5 window has closed |
| `days_since_202` | Trading days since the issuer's last earnings 8-K (item 2.02) before the trade day, capped at 300 |
| `has_202` | 1 if there was an earlier earnings 8-K |

**Two caveats on timing:**
- **Earlier-dated trades:** the insider's median and `has_history` use trades *dated* earlier. A rare earlier-dated trade filed late, after this filing, could slip in.
- **8-Ks on the trade day:** an 8-K filed on the trade day itself is not counted, even though it may be public before the Form 4 is filed. That is the conservative choice.

**Left out on purpose.**
- `aff_10b5_1` (the checkbox) is null before 2023, so it would be all-zero in training. `plan` covers all years instead.
- Note that `plan_age_known` shifts over time: dates are found for about 43% of pre-2023 plan sales and about 90% from 2024 (Phase 5e). The flag lets the model tell "no date" from "old plan".

## Results: test set 2023–2025

**Per trade (lot)**, 254,996 trades, base rate 5.84%:

| Score | ROC-AUC | PR-AUC | Precision top 1% | Precision top 5% | Lift top 1% / 5% |
|---|---:|---:|---:|---:|---|
| **GBT** (trade-time) | **0.789** | **0.171** | 9.2% | 24.7% | 1.6× / 4.2× |
| **Logistic** (trade-time) | 0.750 | 0.164 | 22.6% | 25.9% | 3.9× / 4.4× |
| `rule_score`, trade-time parts | 0.479 | 0.053 | 3.4% | 3.2% | 0.6× / 0.5× |
| `ml_score` (uses the 8-K) | 0.745 | 0.297 | 51.6% | 39.3% | 8.8× / 6.7× |
| `rule_score_v1` (uses the 8-K) | 0.897 | 0.708 | 98.0% | 73.8% | 16.8× / 12.6× |
| `rule_score` v2 (uses the 8-K) | 0.896 | 0.707 | 98.0% | 73.4% | 16.8× / 12.6× |

**Per cluster** (one row per issuer, trade date and P/S; max score; positive if any lot is), 109,310 clusters, base rate 5.69%:

| Score | ROC-AUC | PR-AUC | Precision top 1% | Precision top 5% | Lift top 1% / 5% |
|---|---:|---:|---:|---:|---|
| **GBT** | **0.809** | **0.178** | **24.9%** | 22.4% | 4.4× / 3.9× |
| **Logistic** | 0.774 | 0.156 | 22.9% | 21.2% | 4.0× / 3.7× |
| `rule_score`, trade-time parts | 0.459 | 0.050 | 4.0% | 3.1% | 0.7× / 0.6× |
| `ml_score` (uses the 8-K) | 0.762 | 0.314 | 53.1% | 41.6% | 9.3× / 7.3× |
| `rule_score_v1` (uses the 8-K) | 0.890 | 0.702 | 98.5% | 71.7% | 17.3× / 12.6× |

![Precision among the top k% of test trades](phase6_chart.png)

**How to read the baselines.**
- **They answer a different question.** `rule_score` and `ml_score` are computed *after* the 8-K, from its materiality, direction and timing. They describe what happened rather than predict it. rule_score's top ranks are nearly 100% positive by construction: the 40-point event part *is* a direction-matched material 8-K.
- **The fair trade-time comparison is `rule_tradetime`,** and it does worse than random. Larger, opportunistic, officer trades are not more likely to precede big favorable news.

**Why GBT's trade-level top 1% is weak: a few issuers fill it.**

| Top slice | Rows | Issuers | Clusters | Largest issuers (share of rows, precision) |
|---|---:|---:|---:|---|
| GBT top 1% | 2,550 | 38 | 191 | MicroStrategy 56.8% (0.0%), Atlassian 8.4% (0.0%), Carvana 7.9% (0.0%), CoreWeave 5.2% (100%), American Resources 3.5% (0.0%) |
| GBT top 5% | 12,750 | 586 | 3,813 | MicroStrategy 15.0% (0.2%), CoreWeave 9.6% (89.7%), Carvana 8.1% (0.0%), Atlassian 4.5% (0.0%), Ginkgo Bioworks 3.3% (26.0%) |
| Logistic top 1% | 2,550 | 261 | 1,201 | Eastside Distilling 8.3% (10.4%), Cumberland Pharma 7.8% (56.3%), American Resources 5.3% (0.0%), OneMedNet 2.4% (12.9%), Pineapple Financial 2.0% (2.0%) |
| Logistic top 5% | 12,750 | 602 | 5,076 | CoreWeave 12.4% (73.6%), MicroStrategy 6.8% (2.5%), Carvana 5.9% (0.0%), Cumberland Pharma 4.1% (25.0%), Reddit 2.6% (13.0%) |

- **Why these issuers rank high (likely, not tested):** they have many lots per filing and many filings, on volatile stocks. Those are the model's top features.
- **Why GBT is hit harder than logistic:** GBT gives these clusters its highest scores and puts thousands of lots in a few cells. Logistic spreads its top 1% over 261 issuers.
- **Clustering fixes it:** counting each cluster once (second table) brings GBT's top 1% to 24.9%. The per-trade numbers are dominated by a few big sellers. This is the same lot-weighting issue as in Phase 5c.

**Stability by test year** (per trade):

| Year | Base rate | GBT ROC / PR / P@1% / P@5% | Logistic ROC / PR / P@1% / P@5% | rule trade-time ROC |
|---|---:|---|---|---:|
| 2023 | 5.51% | 0.760 / 0.169 / 17.9% / 24.7% | 0.733 / 0.141 / 21.5% / 21.3% | 0.468 |
| 2024 | 5.23% | 0.765 / 0.112 / 2.2% / 12.2% | 0.723 / 0.114 / 19.7% / 15.1% | 0.505 |
| 2025 | 6.87% | 0.835 / 0.276 / 31.0% / 41.8% | 0.789 / 0.235 / 24.4% / 41.5% | 0.476 |

- **ROC-AUC holds every year.**
- **GBT's top-1% problem is a 2024 effect:** precision 2.2%. We did not break the 2024 top 1% down by issuer, so we haven't confirmed that the same few sellers cause it.

**Sensitivity checks.**
- **Old label** (`label_orig`: all-years cutoff and the Phase 4 link; test base rate 4.59%): GBT ROC 0.786 / PR 0.143, logistic 0.753 / 0.144. The ranking quality is about the same; the model doesn't depend on the cutoff choice.
- **ML-scored trades only** (value ≥ $10k): GBT ROC 0.798 / PR 0.165, logistic 0.754 / 0.159, `ml_score` 0.884 / 0.352 (still using the 8-K).
- **Validation (2022), for comparison:** GBT ROC 0.791 / PR 0.191 / P@1% 31.2% / P@5% 25.6%; logistic 0.660 / 0.115. Test results for GBT are close to validation, so there is no sign the model was overfit to the validation year.

## Feature importances

GBT: share of total split gain. Logistic: coefficient × training standard deviation, i.e. the change in log-odds for a 1-SD move in the feature. Sorted by GBT.

| Feature | GBT importance | Logistic, per 1 SD |
|---|---:|---:|
| `vol_60` | 0.198 | +0.191 |
| `filings_same_dir_20` | 0.154 | −0.202 |
| `log_price` | 0.142 | −0.159 |
| `days_since_202` | 0.103 | +0.163 |
| `mat_rate_504` | 0.078 | +0.289 |
| `n_8k_252` | 0.065 | +0.138 |
| `ret_pre_60` | 0.058 | +0.103 |
| `n_lots_filing` | 0.046 | +0.158 |
| `n_priced_504` | 0.039 | +0.041 |
| `log_plan_age` | 0.022 | +0.062 |
| `ret_pre_20` | 0.019 | −0.063 |
| `ret_pre_5` | 0.017 | −0.029 |
| `log_value` | 0.014 | +0.011 |
| `is_ten_pct` | 0.010 | +0.085 |
| `young_plan` | 0.008 | +0.023 |
| `plan` | 0.006 | +0.079 |
| `filing_lag` | 0.006 | +0.014 |
| `has_px_hist` | 0.006 | −0.130 |
| `is_director` | 0.005 | −0.036 |
| `is_purchase` | 0.002 | +0.129 |
| `is_routine` | 0.001 | +0.053 |
| `is_opportunistic` | 0.000 | +0.002 |
| `log2_vs_median` | 0.000 | −0.016 |
| `has_history` | 0.000 | +0.049 |
| `is_officer` | 0.000 | −0.026 |
| `plan_age_known` | 0.000 | +0.072 |
| `has_202` | 0.000 | +0.085 |

**What the model learned:**
1. **Volatile, low-priced stocks** (`vol_60` up, `log_price` down) and **companies whose 8-Ks were often material** (`mat_rate_504`) are more likely to have a big 8-K move soon. These describe the stock, not the trade.
2. **The earnings calendar.**
   - The longer since the last earnings 8-K (`days_since_202`), the closer the next one, so a material 8-K is more likely within 30 days.
   - Many other recent Form 4s for the issuer (`filings_same_dir_20`) mean the trade is in the post-earnings open window, far from the next report, so it is *less* likely.
   - This is the blackout-window pattern from Phase 5c.
3. **Insider features barely matter.** Role, trade size vs the insider's usual, and the routine/opportunistic label have importance ≈ 0. The plan features contribute a little.

## Takeaways

1. **A trade-time model works, modestly:** ROC-AUC about 0.79–0.81 and roughly 4× precision in the top 1–5% of clusters. It needs no information from after the trade.
2. **It mostly predicts the news calendar and stock volatility, not insider knowledge.** It flags trades that came shortly before a likely 8-K, using public information. That is useful for ordering a review queue, but a high score says nothing about wrongdoing.
3. **rule_score and ml_score are not trade-time predictors.** Their strong numbers here come from using the 8-K itself. The trade-time part of rule_score has no predictive value for this label.
4. **Evaluate per cluster as well as per lot.** A few heavy multi-lot sellers (MicroStrategy, Carvana, Atlassian) can dominate trade-level top lists.
5. **Next steps (not done):**
   - add an issuer-level cap or per-cluster training weights;
   - try issuer features such as market cap or the date of the next scheduled earnings report, if a source is available;
   - check whether `p_gbt` combined with `rule_score` changes the strong-alert list.
