"""InsiderWatch dashboard (Task C).

  streamlit run dashboard/app.py          # or: dashboard/run.sh

Pages: Overview, Search (company or insider -> trades with scores), Company timeline (price, 8-Ks and insider
trades on one chart), Top alerts, Timing test (Phase 5c placebo). Data: the export from jobs/export_dashboard.py
in dashboard/data/ (or IW_DASH_DATA), read as Parquet, or from MongoDB with IW_BACKEND=mongo.

Alerts mean "worth review". They are never evidence of illegal trading.
"""
import os

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

import store

REPO = os.path.dirname(store.HERE)
RUNS = os.path.join(REPO, "runs")
DISCLAIMER = ("Alerts mark trades that are **worth review**: unusual size, timing or role around later company news. "
              "They are not evidence of illegal trading, and most have ordinary explanations.")
PARTS = {"rs_event": "Material 8-K after the trade", "rs_proximity": "8-K soon after the trade",
         "rs_size": "Large vs insider's usual size", "rs_role": "Role (officer / director / 10% owner)",
         "rs_history": "Trading pattern (opportunistic / routine)", "rs_10b5_1": "10b5-1 plan discount",
         "rs_young_plan": "Young 10b5-1 plan (< 90 days)"}
TRADE_VIEW = {  # column -> label for the trade tables
    "trans_date": "Trade date", "filing_date": "Filed", "ticker": "Ticker", "issuer_name": "Company",
    "owner_name": "Insider", "owner_role": "Role", "trans_code": "P/S", "shares": "Shares", "price": "Price",
    "value": "Value ($)", "pct_of_holdings": "% of holdings", "plan": "10b5-1 plan", "plan_age_days": "Plan age (d)",
    "label": "Pattern", "rule_score": "Rule score", "ml_score": "ML score", "review": "Status",
    "event_filing_date": "Next 8-K", "event_items": "8-K items", "event_ar_5": "8-K 5-day move",
    "direction_match": "Right side?", "ar_20": "Stock 20d after (vs SPY)"}
ITEM_NAMES = {"1.01": "agreement", "2.02": "earnings", "5.02": "exec change", "8.01": "other event",
              "7.01": "Reg FD", "9.01": "exhibits", "5.07": "shareholder vote", "2.01": "acquisition",
              "1.03": "bankruptcy", "4.02": "restatement", "3.01": "delisting notice"}

st.set_page_config(page_title="InsiderWatch", page_icon="🔎", layout="wide")


# ---------- data ----------
@st.cache_resource(show_spinner="Loading the InsiderWatch export…")
def get_store():
    return store.open_store()


@st.cache_data(show_spinner=False)
def companies():
    return get_store().companies()


@st.cache_data(show_spinner=False)
def insiders():
    return get_store().insiders()


@st.cache_data(show_spinner=False)
def stats():
    return get_store().stats()


def flag(v):
    """True for True / numpy.bool_(True); False for False, None and NaN."""
    return bool(v) if v is not None and not (isinstance(v, float) and pd.isna(v)) else False


def review_label(row):
    if row.get("strong_alert"):
        return "⚑ Worth review (strong)"
    if flag(row.get("review_young_plan")):
        return "Review: young plan + large campaign"
    if row.get("rule_score", 0) >= 70:
        return "Worth a look (rule)"
    return ""


def items_text(items):
    if not isinstance(items, str) or not items:
        return ""
    return ", ".join(f"{c} {ITEM_NAMES[c]}" if c in ITEM_NAMES else c for c in items.split(",") if c != "9.01") or items


def trade_table(df, key, height=420):
    """Trade table with formatting; returns the selected row (or None)."""
    if df.empty:
        st.info("No trades match.")
        return None
    d = df.copy()
    d["review"] = d.apply(review_label, axis=1)
    d["event_items"] = d["event_items"].map(items_text)
    cols = [c for c in TRADE_VIEW if c in d.columns]
    pct = st.column_config.NumberColumn
    ev = st.dataframe(
        d[cols], key=key, height=height, hide_index=True, use_container_width=True,
        on_select="rerun", selection_mode="single-row",
        column_config={
            **{c: st.column_config.Column(TRADE_VIEW[c]) for c in cols},
            "trans_date": st.column_config.DateColumn("Trade date", format="YYYY-MM-DD"),
            "filing_date": st.column_config.DateColumn("Filed", format="YYYY-MM-DD"),
            "event_filing_date": st.column_config.DateColumn("Next 8-K", format="YYYY-MM-DD"),
            "shares": pct("Shares", format="%,.0f"), "price": pct("Price", format="$%.2f"),
            "value": pct("Value ($)", format="$%,.0f"),
            "pct_of_holdings": pct("% of holdings", format="percent"),
            "event_ar_5": pct("8-K 5-day move", format="percent", help="8-K's 5-day abnormal return vs SPY"),
            "ar_20": pct("Stock 20d after (vs SPY)", format="percent"),
            "rule_score": st.column_config.ProgressColumn("Rule score", min_value=0, max_value=100, format="%.0f"),
            "ml_score": st.column_config.ProgressColumn("ML score", min_value=0, max_value=100, format="%.0f"),
        })
    rows = ev.selection.rows if ev and ev.selection else []
    return d.iloc[rows[0]] if rows else None


def score_breakdown(row):
    """Explain one trade: rule_score parts as a bar chart plus the linked 8-K."""
    c1, c2 = st.columns([3, 2])
    with c1:
        parts = {PARTS[k]: float(row[k]) for k in PARTS if k in row and pd.notna(row[k])}
        fig = go.Figure(go.Bar(x=list(parts.values()), y=list(parts.keys()), orientation="h",
                               marker_color=["#2a9d8f" if v >= 0 else "#e76f51" for v in parts.values()]))
        fig.update_layout(height=280, margin=dict(l=10, r=10, t=30, b=10),
                          title=f"Rule score {row['rule_score']:.0f} / 100 — how it adds up", xaxis_title="points")
        st.plotly_chart(fig, use_container_width=True)
    with c2:
        st.markdown(f"**{row['owner_name']}** ({row['owner_role']}) — "
                    f"{'bought' if row['trans_code'] == 'P' else 'sold'} {row['shares']:,.0f} shares of "
                    f"**{row['ticker']}** at ${row['price']:,.2f} on {row['trans_date']:%Y-%m-%d} "
                    f"(${row['value']:,.0f}).")
        ml = "not scored (< $10k)" if pd.isna(row.get("ml_score")) else f"{row['ml_score']:.0f} / 100"
        st.markdown(f"- ML (Isolation Forest) unusualness: **{ml}**\n"
                    f"- 10b5-1 plan: **{'yes' if row.get('plan') else 'no'}**"
                    + (f", plan age {row['plan_age_days']:.0f} days" if pd.notna(row.get("plan_age_days")) else "")
                    + f"\n- Trading pattern label: **{row.get('label', '')}**")
        if pd.notna(row.get("event_filing_date")):
            mv = row.get("event_ar_5")
            mv_txt = "unknown (no prices)" if pd.isna(mv) else f"{mv:+.1%} vs SPY over 5 days"
            st.markdown(f"- Next 8-K: **{row['event_filing_date']:%Y-%m-%d}** ({row['days_to_event']:.0f} trading days "
                        f"later), items {items_text(row['event_items']) or '–'}; move {mv_txt}; "
                        f"{'material' if row.get('event_material') else 'not material'}"
                        + ("; trade was on the **right side**" if row.get("direction_match") else ""))
        else:
            st.markdown("- No 8-K in the 30 trading days after the trade.")
        if pd.notna(row.get("campaign_value")):
            st.markdown(f"- Part of a campaign of **{row['campaign_lots']:.0f} lots, ${row['campaign_value']:,.0f}** "
                        "(same insider, company and direction, gaps under 30 days)")
        if row.get("strong_alert"):
            st.warning("Strong alert: rule score ≥ 70 and ML score ≥ 95. Worth review — not proof of wrongdoing.")
        if flag(row.get("review_young_plan")):
            st.info("Compliance review flag (Phase 5f): a 10b5-1 plan traded within 30 days of adoption, in a campaign "
                    "above the 95th percentile of size. This is a pattern to check, not a sign of better timing.")


# ---------- charts ----------
def timeline_chart(ticker, prices, events, trades, title):
    fig = go.Figure()
    if not prices.empty:
        freq = "weekly" if (prices["freq"] == "W").all() else "daily"
        fig.add_trace(go.Scatter(x=prices["date"], y=prices["close"], mode="lines", name=f"{ticker} close ({freq})",
                                 line=dict(color="#264653", width=1.4)))
        ymax = prices["close"].max()
    else:
        ymax = trades["price"].max() if not trades.empty else 1
    if not events.empty:
        y_ev = ymax * 1.08
        mat = events["material"].fillna(False).astype(bool)
        for sel, name, color, size in [(~mat, "8-K", "#b0b0b0", 7), (mat, "8-K, material move", "#e9c46a", 12)]:
            e = events[sel]
            if e.empty:
                continue
            fig.add_trace(go.Scatter(
                x=e["filing_date"], y=[y_ev] * len(e), mode="markers", name=name,
                marker=dict(symbol="diamond", size=size, color=color, line=dict(width=1, color="#555")),
                customdata=list(zip(e["items"].map(items_text), e["ar_5"])),
                hovertemplate="%{x|%Y-%m-%d} 8-K<br>items: %{customdata[0]}<br>5-day move vs SPY: %{customdata[1]:+.1%}<extra></extra>"))
    if not trades.empty:
        t = trades.copy()
        t["y"] = t["price"].where(t["price"] > 0)
        size = (t["value"].clip(lower=1).pipe(lambda v: (v.rank(pct=True) * 14 + 5)))
        for code, name, symbol in [("P", "Insider buy", "triangle-up"), ("S", "Insider sell", "triangle-down")]:
            s = t[t["trans_code"] == code]
            if s.empty:
                continue
            fig.add_trace(go.Scatter(
                x=s["trans_date"], y=s["y"], mode="markers", name=name,
                marker=dict(symbol=symbol, size=size[s.index], color=s["rule_score"], colorscale="RdYlGn_r", cmin=0,
                            cmax=100, line=dict(width=[2.5 if a else 0.5 for a in s["strong_alert"]], color="black"),
                            colorbar=dict(title="Rule<br>score", x=1.02) if code == "S" or (t["trans_code"] != "S").all() else None),
                customdata=list(zip(s["owner_name"], s["owner_role"], s["value"], s["rule_score"],
                                    s["ml_score"].fillna(-1), s["strong_alert"])),
                hovertemplate=("%{x|%Y-%m-%d} " + name.lower() + "<br>%{customdata[0]} (%{customdata[1]})"
                               "<br>$%{customdata[2]:,.0f}<br>rule %{customdata[3]:.0f}, ml %{customdata[4]:.0f}"
                               "<br>strong alert: %{customdata[5]}<extra></extra>")))
    fig.update_layout(title=title, height=520, hovermode="closest", margin=dict(l=10, r=10, t=50, b=10),
                      yaxis_title="Price ($)", legend=dict(orientation="h", y=-0.12))
    return fig


# ---------- pages ----------
def page_overview():
    st.title("🔎 InsiderWatch")
    st.caption("Insider-trading surveillance from public SEC data · CS-GY 6513 Big Data · 2015–2025")
    s = stats()
    m = get_store().meta
    c = st.columns(5)
    c[0].metric("Insider trades", f"{s['trades']:,}")
    c[1].metric("Companies", f"{s['companies']:,}")
    c[2].metric("Insiders", f"{s['insiders']:,}")
    c[3].metric("Strong alerts (trades)", f"{s['strong_trades']:,}")
    c[4].metric("Strong alerts (filings)", f"{s['strong_filings']:,}")
    if m.get("review_young_plan"):
        st.caption(f"Plus {m['review_young_plan']:,} trades with the separate Phase 5f review flag "
                   "(young 10b5-1 plan + very large campaign).")
    if m.get("sample_frac", 1.0) < 1.0:
        st.caption(f"This export keeps every strong alert and every trade with rule score ≥ {m['keep_rule']:.0f}, "
                   f"plus a {m['sample_frac']:.0%} random sample of the other trades.")
    st.info(DISCLAIMER)
    st.subheader("What we found")
    st.markdown(
        "- **The classic routine vs opportunistic signal did not predict returns** "
        "(long-short spread about 0.00% per month, Phases 5a–5b).\n"
        "- **But timing does matter:** when a big 8-K follows a trade, insiders are on the right side "
        "**51.7%** of the time vs **44.2%** for random dates (+7.5 pp, clustered z = +12.6; Phase 5c).\n"
        "- **Real rules show up in the data:** non-plan insiders make only 11% of their trades in the 20 trading days "
        "before earnings vs 33% by chance (blackout windows; Phase 5g). After the 2023 SEC 10b5-1 rule the plan-trade "
        "edge fell from +7.9 to +2.9 pp when every trade counts (Phase 5d), but that drop does not hold up when each "
        "company is weighted equally (+9.2 to +6.1 pp, not significant; Phase 5g).\n"
        "- **The 3 real SEC cases:** none is a strong alert. **Peizer (Ontrak)** is caught only by the separate "
        "young-plan review flag: all 180 of his 2021 sale lots, a $30.3M campaign that began 1 day after his 10b5-1 "
        "plan was adopted (Phase 5f). Ontrak still has no price data in Stooq or Yahoo, so the timing of his trades "
        "cannot be scored. **Comtech** and **DWAC** cannot be caught from Form 4 data, because the trading at issue "
        "was never reported on Form 4.")
    by = s["by_year"].rename(columns={"trans_date": "year"})
    by = by[by["year"].between(2015, 2025)]   # a few late filings and typo dates fall outside the study window
    fig = go.Figure([go.Bar(x=by["year"], y=by["trades"], name="Trades", marker_color="#8ab17d"),
                     go.Scatter(x=by["year"], y=by["strong"], name="Strong alerts", yaxis="y2",
                                mode="lines+markers", line=dict(color="#e76f51"))])
    fig.update_layout(height=320, margin=dict(l=10, r=10, t=30, b=10), title="Trades and strong alerts per year",
                      yaxis=dict(title="Trades", rangemode="tozero"),
                      yaxis2=dict(title="Strong alerts", overlaying="y", side="right", rangemode="tozero",
                                  tickmode="auto", showgrid=False),
                      legend=dict(orientation="h", y=-0.2))
    st.plotly_chart(fig, use_container_width=True)
    st.caption(f"Data backend: {get_store().backend}. Export built {m.get('built_utc', 'unknown')}.")


def page_search():
    st.title("Search a company or insider")
    q = st.text_input("Ticker, company or insider name", placeholder="e.g. OTRK, Comtech, Peizer").strip()
    if not q:
        st.caption("Type at least 2 characters. Tickers match exactly; names match anywhere.")
        return
    if len(q) < 2:
        return
    comp, ins = companies(), insiders()
    up = q.upper()
    cm = comp[(comp["ticker"].fillna("").str.upper() == up) | comp["issuer_name"].fillna("").str.upper().str.contains(up, regex=False)]
    im = ins[ins["owner_name"].fillna("").str.upper().str.contains(up, regex=False)]
    options = ([("company", r.issuer_cik, f"🏢 {r.ticker or '–'} · {r.issuer_name} ({r.trades:,} trades)") for r in cm.head(50).itertuples()]
               + [("insider", r.owner_cik, f"👤 {r.owner_name} ({r.trades:,} trades, {r.companies} co.)") for r in im.head(50).itertuples()])
    if not options:
        st.warning("No company or insider matches.")
        return
    pick = st.selectbox(f"{len(cm):,} companies and {len(im):,} insiders match", options, format_func=lambda o: o[2])
    kind, key, _ = pick
    t = get_store().company_trades(key) if kind == "company" else get_store().insider_trades(key)
    t = t.sort_values("trans_date", ascending=False)

    f1, f2, f3, f4 = st.columns(4)
    codes = f1.multiselect("Buy / sell", ["P", "S"], default=["P", "S"], format_func={"P": "Buys (P)", "S": "Sells (S)"}.get)
    yrs = sorted(t["trans_date"].dt.year.dropna().unique().astype(int))
    yr = f2.select_slider("Years", yrs, value=(yrs[0], yrs[-1])) if len(yrs) > 1 else (yrs[0], yrs[0])
    min_rule = f3.slider("Min rule score", 0, 100, 0)
    strong_only = f4.toggle("Strong alerts only")
    t = t[t["trans_code"].isin(codes) & t["trans_date"].dt.year.between(*yr) & (t["rule_score"] >= min_rule)]
    if strong_only:
        t = t[t["strong_alert"]]

    c = st.columns(4)
    c[0].metric("Trades", f"{len(t):,}")
    c[1].metric("Value", f"${t['value'].sum() / 1e6:,.1f}M")
    c[2].metric("Strong alerts", int(t["strong_alert"].sum()))
    c[3].metric("Max rule score", f"{t['rule_score'].max():.0f}" if len(t) else "–")
    if kind == "company" and len(t):
        st.page_link(PAGES["timeline"], label="Open this company's timeline →", icon="📈")
        st.session_state["timeline_cik"] = key
    st.caption("Click a row to see why it scored the way it did.")
    row = trade_table(t, key=f"search_{kind}_{key}")
    if row is not None:
        score_breakdown(row)
    st.caption(DISCLAIMER)


def page_timeline():
    st.title("Company timeline")
    comp = companies()
    opts = comp[comp["trades"] > 0]
    default = st.session_state.get("timeline_cik")
    idx = int((opts["issuer_cik"] == default).values.argmax()) if default in set(opts["issuer_cik"]) else 0
    r = st.selectbox("Company", opts.itertuples(), index=idx,
                     format_func=lambda r: f"{r.ticker or '–'} · {r.issuer_name} ({r.trades:,} trades, {r.strong} strong)")
    cik, ticker = r.issuer_cik, r.ticker
    st.session_state["timeline_cik"] = cik
    s = get_store()
    trades, events = s.company_trades(cik), s.company_events(cik)
    prices = s.ticker_prices(ticker) if ticker else pd.DataFrame(columns=["date", "close", "freq"])
    lo = min(x.min() for x in [trades["trans_date"], events["filing_date"]] if len(x)) if len(trades) or len(events) else None
    hi = max(x.max() for x in [trades["trans_date"], events["filing_date"]] if len(x)) if len(trades) or len(events) else None
    if lo is None:
        st.info("No trades or 8-Ks for this company.")
        return
    # default: the last 2 years, but reaching back far enough to include the year before the latest insider trade
    start = hi - pd.Timedelta(days=730)
    if len(trades):
        start = min(start, trades["trans_date"].max() - pd.Timedelta(days=365))
    rng = st.slider("Window", lo.date(), hi.date(), (max(lo, start).date(), hi.date()))
    a, b = pd.Timestamp(rng[0]), pd.Timestamp(rng[1])
    tw = trades[trades["trans_date"].between(a, b)]
    ew = events[events["filing_date"].between(a, b)]
    pw = prices[prices["date"].between(a - pd.Timedelta(days=7), b + pd.Timedelta(days=45))] if len(prices) else prices
    if prices.empty:
        st.warning(f"No prices for {ticker or 'this company'} in our sources, so 8-K moves and returns are unknown; "
                   "trades are drawn at their reported price.")
    st.plotly_chart(timeline_chart(ticker, pw, ew, tw, f"{ticker or ''} {r.issuer_name}: price, 8-Ks and insider trades"),
                    use_container_width=True)
    st.caption("Triangles are insider trades (up = buy, down = sell), sized by $ value and colored by rule score; "
               "a thick black outline marks a strong alert. Diamonds are 8-K filings; gold ones moved the stock "
               "by 16.6% or more vs SPY over 5 days.")

    st.subheader("Who traded in this window")
    if len(tw):
        who = (tw.groupby(["owner_name", "owner_role", "trans_code"])
               .agg(trades=("trans_sk", "count"), value=("value", "sum"), first=("trans_date", "min"),
                    last=("trans_date", "max"), max_rule=("rule_score", "max"), strong=("strong_alert", "sum"))
               .reset_index().sort_values("value", ascending=False))
        st.dataframe(who, hide_index=True, use_container_width=True, column_config={
            "owner_name": "Insider", "owner_role": "Role", "trans_code": "P/S", "trades": "Trades",
            "value": st.column_config.NumberColumn("Value ($)", format="$%,.0f"),
            "first": st.column_config.DateColumn("First", format="YYYY-MM-DD"),
            "last": st.column_config.DateColumn("Last", format="YYYY-MM-DD"),
            "max_rule": st.column_config.NumberColumn("Max rule score", format="%.0f"),
            "strong": "Strong alerts"})
        row = trade_table(tw.sort_values("trans_date", ascending=False), key=f"tl_{cik}", height=300)
        if row is not None:
            score_breakdown(row)
    else:
        st.info("No insider trades reported on Form 4 in this window. Trades that were never reported (or made "
                "through other people or accounts) cannot be seen in Form 4 data.")
    st.subheader("8-K filings in this window")
    st.dataframe(ew.assign(items=ew["items"].map(items_text))[["filing_date", "form", "items", "ar_1", "ar_5", "ar_20", "material"]],
                 hide_index=True, use_container_width=True, column_config={
                     "filing_date": st.column_config.DateColumn("Filed", format="YYYY-MM-DD"),
                     "form": "Form", "items": "Items", "material": st.column_config.CheckboxColumn("Material move"),
                     **{c: st.column_config.NumberColumn(f"{c} vs SPY", format="percent") for c in ["ar_1", "ar_5", "ar_20"]}})


def page_top():
    st.title("Top alerts")
    st.info(DISCLAIMER)
    f1, f2, f3, f4, f5 = st.columns(5)
    version = f1.radio("Scoring", ["v2 (current)", "v1 (Phase 4)"], horizontal=False)
    min_rule = f2.slider("Min rule score", 0, 100, 70)
    min_ml = f3.slider("Min ML score", 0, 100, 0)
    roles = f4.multiselect("Role", ["officer", "director", "10% owner", "other"], default=[])
    codes = f5.multiselect("Buy / sell", ["P", "S"], default=["P", "S"])
    with_review = st.toggle("Also list the Phase 5f review flag (young 10b5-1 plan + very large campaign), "
                            "whatever its score", value=False)
    t = get_store().candidate_trades(min(min_rule, 50))
    if version.startswith("v1"):
        t = t.assign(rule_score=t["rule_score_v1"], strong_alert=t["strong_alert_v1"].fillna(False))
    review = t["review_young_plan"].fillna(False).astype(bool) if "review_young_plan" in t else False
    t = t[(((t["rule_score"] >= min_rule) & (t["ml_score"].fillna(-1) >= min_ml)) | (with_review & review))
          & t["trans_code"].isin(codes)]
    if roles:
        t = t[t["owner_role"].isin(roles)]
    yrs = sorted(t["trans_date"].dt.year.dropna().unique().astype(int))
    if len(yrs) > 1:
        yr = st.select_slider("Years", yrs, value=(yrs[0], yrs[-1]))
        t = t[t["trans_date"].dt.year.between(*yr)]
    f = store.filings_from_trades(t)
    if f.empty:
        st.info("No filings match.")
        return
    f = f.sort_values(["strong_alert", "rule_score", "ml_score", "total_value"], ascending=False)
    c = st.columns(3)
    c[0].metric("Filings", f"{len(f):,}")
    c[1].metric("Strong-alert filings", int(f["strong_alert"].sum()))
    c[2].metric("Total value", f"${f['total_value'].sum() / 1e6:,.1f}M")
    f["status"] = [("⚑ Worth review (strong)" if sa else "Review: young plan + large campaign" if flag(rv)
                    else "Worth a look") for sa, rv in zip(f["strong_alert"], f["review_young_plan"])]
    f["event_items"] = f["event_items"].map(items_text)
    show = ["status", "first_trans_date", "ticker", "issuer_name", "owner_name", "owner_role", "trans_code", "lots",
            "total_value", "plan", "rule_score", "ml_score", "event_filing_date", "event_items", "event_ar_5",
            "direction_match"]
    ev = st.dataframe(f[show].head(2000), hide_index=True, use_container_width=True, height=560, on_select="rerun",
                      selection_mode="single-row", key="top_table", column_config={
                          "first_trans_date": st.column_config.DateColumn("Trade date", format="YYYY-MM-DD"),
                          "event_filing_date": st.column_config.DateColumn("Next 8-K", format="YYYY-MM-DD"),
                          "total_value": st.column_config.NumberColumn("Value ($)", format="$%,.0f"),
                          "event_ar_5": st.column_config.NumberColumn("8-K 5-day move", format="percent"),
                          "rule_score": st.column_config.ProgressColumn("Rule", min_value=0, max_value=100, format="%.0f"),
                          "ml_score": st.column_config.ProgressColumn("ML", min_value=0, max_value=100, format="%.0f"),
                          "direction_match": st.column_config.CheckboxColumn("Right side?"),
                          "status": "Status", "ticker": "Ticker", "issuer_name": "Company", "owner_name": "Insider",
                          "owner_role": "Role", "trans_code": "P/S", "lots": "Lots",
                          "plan": st.column_config.CheckboxColumn("10b5-1 plan"), "event_items": "8-K items"})
    st.caption("One row per Form 4 filing per insider (lots summed), best scores of its lots. Showing up to 2,000. "
               "Click a row to open its company timeline.")
    rows = ev.selection.rows if ev and ev.selection else []
    if rows:
        st.session_state["timeline_cik"] = f.iloc[rows[0]]["issuer_cik"]
        st.page_link(PAGES["timeline"], label=f"Open {f.iloc[rows[0]]['ticker']} timeline →", icon="📈")


def page_placebo():
    st.title("Timing test: do insiders beat chance?")
    st.markdown(
        "We moved every trade to **random dates** (same insider, company and buy/sell; within ±1 year, 100 times) and "
        "asked how often a big 8-K followed and whether the trade was on the right side of it. "
        "Real trades vs the random-date baseline (Phase 5c, 1,206,113 trades):")
    df = pd.DataFrame([
        ["Followed by a material 8-K (hit rate)", "5.38%", "6.71%", "−1.33 pp", "−23.4"],
        ["On the right side of that 8-K (direction match)", "51.69%", "44.17%", "+7.52 pp", "+12.6"],
        ["Signed 5-day move of that 8-K", "+0.06%", "−3.63%", "+3.69 pp", "+12.9"]],
        columns=["Metric", "Real trades", "Random dates (mean)", "Difference", "z (clustered)"])
    st.dataframe(df, hide_index=True, use_container_width=True)
    c = st.columns(3)
    c[0].metric("Right side of big news", "51.7%", "+7.5 pp vs 44.2% by chance")
    c[1].metric("Followed by a material 8-K", "5.4%", "-1.3 pp vs chance: blackout windows", delta_color="off")
    c[2].metric("10b5-1 plan edge after the 2023 rule (trade-weighted)", "+2.9 pp",
                "-5.0 pp; not significant per company", delta_color="off")
    for img, cap in [("phase5c_chart.png", "Direction match: real trades vs 100 random-date runs"),
                     ("phase5c_breakdown.png", "Where the edge is: by buy/sell, role, label, plan, timing and 8-K type"),
                     ("phase5d_10b51.png", "10b5-1 plan trades before vs after the 2023 SEC rule")]:
        p = os.path.join(RUNS, img)
        if os.path.exists(p):
            st.image(p, caption=cap, use_container_width=True)
    st.markdown(
        "**How to read it.** Insiders trade *less* often right before big news (blackout windows push trades to just "
        "after earnings), but when big news does follow, they are on the right side well above chance. The edge is "
        "real in aggregate and weak for any single trade, which is why alerts combine it with size, role and pattern.\n\n"
        "**Caveat.** This shows better-than-chance timing, not that anyone used inside information; some of it may "
        "be momentum or contrarian trading. Details: `runs/phase5c.md`, `runs/phase5d_10b51.md`, `runs/phase5g.md`.")


def page_missing():
    st.title("Export not found")
    st.error(f"No dashboard export in `{store.DATA_DIR}`.")
    st.markdown("Build it on the cluster and copy it here — see `dashboard/README.md`:\n\n"
                "```bash\ndashboard/fetch_export.sh <your-netid>\n```\n"
                "Or point `IW_DASH_DATA` at an export folder (with `trades/`, `events/`, `prices/`).")


if not store.data_available():
    st.navigation([st.Page(page_missing, title="Setup")]).run()
else:
    PAGES = {"overview": st.Page(page_overview, title="Overview", icon="🏠", default=True),
             "search": st.Page(page_search, title="Search", icon="🔍", url_path="search"),
             "timeline": st.Page(page_timeline, title="Company timeline", icon="📈", url_path="timeline"),
             "top": st.Page(page_top, title="Top alerts", icon="🚩", url_path="top"),
             "placebo": st.Page(page_placebo, title="Timing test", icon="🎲", url_path="placebo")}
    st.navigation(list(PAGES.values())).run()
