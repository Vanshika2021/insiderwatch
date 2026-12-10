"""Data access for the dashboard.

Reads the export written by jobs/export_dashboard.py, either straight from local Parquet (default) or from a
local MongoDB loaded by dashboard/load_mongo.py (IW_BACKEND=mongo). Both stores have the same methods and return
pandas DataFrames with the same columns, so app.py does not care which one is used."""
import glob
import json
import os

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("IW_DASH_DATA", os.path.join(HERE, "data"))
BACKEND = os.environ.get("IW_BACKEND", "parquet")
MONGO_URI = os.environ.get("IW_MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("IW_MONGO_DB", "insiderwatch")

DATE_COLS = {"trades": ["trans_date", "filing_date", "event_filing_date"], "events": ["filing_date"], "prices": ["date"]}
FILING_KEY = ["accession_number", "owner_cik"]


def fix_dates(name, df):
    for c in DATE_COLS.get(name, []):
        if c in df.columns:
            df[c] = pd.to_datetime(df[c], errors="coerce")
    return df


def read_parquet(name, data_dir=DATA_DIR):
    files = sorted(glob.glob(os.path.join(data_dir, name, "*.parquet")))
    if not files:
        raise FileNotFoundError(f"no Parquet files in {os.path.join(data_dir, name)}")
    return fix_dates(name, pd.concat([pd.read_parquet(f) for f in files], ignore_index=True))


def read_meta(data_dir=DATA_DIR):
    for f in sorted(glob.glob(os.path.join(data_dir, "meta", "*"))):
        if os.path.basename(f).startswith(("_", ".")) or f.endswith(".crc"):
            continue
        with open(f) as fh:
            line = fh.readline().strip()
            if line:
                return json.loads(line)
    return {}


def data_available(data_dir=DATA_DIR):
    if BACKEND == "mongo":
        return True
    return all(glob.glob(os.path.join(data_dir, n, "*.parquet")) for n in ("trades", "events", "prices"))


def filings_from_trades(t):
    """One row per Form 4 filing per insider (like gold/alerts_by_filing): lots summed, best scores."""
    if t.empty:
        return t
    t = t.sort_values("rule_score", ascending=False)
    g = t.groupby(FILING_KEY, sort=False)
    out = g.agg(ticker=("ticker", "first"), issuer_name=("issuer_name", "first"), issuer_cik=("issuer_cik", "first"),
                owner_name=("owner_name", "first"), owner_role=("owner_role", "first"),
                trans_code=("trans_code", lambda s: ",".join(sorted(set(s)))),
                first_trans_date=("trans_date", "min"), filing_date=("filing_date", "first"),
                lots=("trans_sk", "count"), total_value=("value", "sum"), plan=("plan", "max"),
                young_plan=("young_plan", "max"), rule_score=("rule_score", "max"), ml_score=("ml_score", "max"),
                strong_alert=("strong_alert", "max"), strong_alert_v1=("strong_alert_v1", "max"),
                review_young_plan=("review_young_plan", lambda s: bool(s.fillna(False).astype(bool).any())),
                event_filing_date=("event_filing_date", "first"), event_items=("event_items", "first"),
                event_ar_5=("event_ar_5", "first"), event_material=("event_material", "first"),
                direction_match=("direction_match", "first"), days_to_event=("days_to_event", "first"))
    return out.reset_index()


class ParquetStore:
    """Loads the three tables into memory once (roughly 1-2 GB of RAM for the full 1.2M-trade export)."""

    backend = "Parquet"

    def __init__(self, data_dir=DATA_DIR):
        self.trades = read_parquet("trades", data_dir)
        self.events = read_parquet("events", data_dir)
        self.prices = read_parquet("prices", data_dir)
        self.meta = read_meta(data_dir)

    def companies(self):
        t = self.trades
        return (t.groupby("issuer_cik").agg(ticker=("ticker", "last"), issuer_name=("issuer_name", "last"),
                                           trades=("trans_sk", "count"), strong=("strong_alert", "sum"))
                .reset_index().sort_values("trades", ascending=False))

    def insiders(self):
        t = self.trades
        return (t.groupby("owner_cik").agg(owner_name=("owner_name", "last"), trades=("trans_sk", "count"),
                                          companies=("issuer_cik", "nunique"), strong=("strong_alert", "sum"))
                .reset_index().sort_values("trades", ascending=False))

    def company_trades(self, issuer_cik):
        return self.trades[self.trades.issuer_cik == issuer_cik]

    def insider_trades(self, owner_cik):
        return self.trades[self.trades.owner_cik == owner_cik]

    def company_events(self, issuer_cik):
        return self.events[self.events.cik == issuer_cik].sort_values("filing_date")

    def ticker_prices(self, ticker):
        return self.prices[self.prices.ticker == ticker].sort_values("date")

    def candidate_trades(self, min_rule):
        t = self.trades
        rv = t["review_young_plan"].fillna(False).astype(bool) if "review_young_plan" in t else False
        return t[(t.rule_score >= min_rule) | t.strong_alert | t.strong_alert_v1.fillna(False).astype(bool) | rv]

    def stats(self):
        t = self.trades
        return {"trades": len(t), "companies": t.issuer_cik.nunique(), "insiders": t.owner_cik.nunique(),
                "strong_trades": int(t.strong_alert.sum()),
                "strong_filings": int(t[t.strong_alert].drop_duplicates(FILING_KEY).shape[0]),
                "first": t.trans_date.min(), "last": t.trans_date.max(),
                "by_year": t.groupby(t.trans_date.dt.year).agg(trades=("trans_sk", "count"),
                                                              strong=("strong_alert", "sum")).reset_index()}


class MongoStore:
    """Same methods, backed by MongoDB collections trades / events / prices / meta (see load_mongo.py)."""

    backend = "MongoDB"

    def __init__(self, uri=MONGO_URI, db=MONGO_DB):
        from pymongo import MongoClient
        self.db = MongoClient(uri, serverSelectionTimeoutMS=3000)[db]
        self.meta = self.db.meta.find_one({}, {"_id": 0}) or {}

    def _q(self, coll, flt, name, sort=None):
        cur = self.db[coll].find(flt, {"_id": 0})
        if sort:
            cur = cur.sort(sort)
        return fix_dates(name, pd.DataFrame(list(cur)))

    def _agg(self, pipeline):
        return pd.DataFrame(list(self.db.trades.aggregate(pipeline, allowDiskUse=True)))

    def companies(self):
        df = self._agg([{"$group": {"_id": "$issuer_cik", "ticker": {"$last": "$ticker"},
                                    "issuer_name": {"$last": "$issuer_name"}, "trades": {"$sum": 1},
                                    "strong": {"$sum": {"$cond": ["$strong_alert", 1, 0]}}}},
                        {"$sort": {"trades": -1}}])
        return df.rename(columns={"_id": "issuer_cik"})

    def insiders(self):
        df = self._agg([{"$group": {"_id": "$owner_cik", "owner_name": {"$last": "$owner_name"}, "trades": {"$sum": 1},
                                    "companies": {"$addToSet": "$issuer_cik"},
                                    "strong": {"$sum": {"$cond": ["$strong_alert", 1, 0]}}}},
                        {"$sort": {"trades": -1}}])
        df["companies"] = df["companies"].map(len)
        return df.rename(columns={"_id": "owner_cik"})

    def company_trades(self, issuer_cik):
        return self._q("trades", {"issuer_cik": int(issuer_cik)}, "trades")

    def insider_trades(self, owner_cik):
        return self._q("trades", {"owner_cik": int(owner_cik)}, "trades")

    def company_events(self, issuer_cik):
        return self._q("events", {"cik": int(issuer_cik)}, "events", sort=[("filing_date", 1)])

    def ticker_prices(self, ticker):
        return self._q("prices", {"ticker": ticker}, "prices", sort=[("date", 1)])

    def candidate_trades(self, min_rule):
        return self._q("trades", {"$or": [{"rule_score": {"$gte": float(min_rule)}}, {"strong_alert": True},
                                          {"strong_alert_v1": True}, {"review_young_plan": True}]}, "trades")

    def stats(self):
        s = self._agg([{"$group": {"_id": None, "trades": {"$sum": 1}, "first": {"$min": "$trans_date"},
                                   "last": {"$max": "$trans_date"},
                                   "strong": {"$sum": {"$cond": ["$strong_alert", 1, 0]}}}}]).iloc[0]
        by_year = self._agg([{"$group": {"_id": {"$year": "$trans_date"}, "trades": {"$sum": 1},
                                         "strong": {"$sum": {"$cond": ["$strong_alert", 1, 0]}}}},
                             {"$sort": {"_id": 1}}]).rename(columns={"_id": "trans_date"})
        strong_f = len(self.db.trades.distinct("accession_number", {"strong_alert": True}))
        return {"trades": int(s.trades), "companies": len(self.db.trades.distinct("issuer_cik")),
                "insiders": len(self.db.trades.distinct("owner_cik")), "strong_trades": int(s.strong),
                "strong_filings": strong_f, "first": pd.Timestamp(s["first"]), "last": pd.Timestamp(s["last"]),
                "by_year": by_year}


def open_store():
    return MongoStore() if BACKEND == "mongo" else ParquetStore()
