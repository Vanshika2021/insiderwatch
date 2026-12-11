"""Optional: load the dashboard export into a local MongoDB (the proposal's serving store), then run the app with
IW_BACKEND=mongo.

  docker run -d --name iw-mongo -p 27017:27017 mongo:7      # or a local mongod
  python dashboard/load_mongo.py                            # reads dashboard/data/ (or IW_DASH_DATA)
  IW_BACKEND=mongo dashboard/run.sh

Collections: trades (indexed on issuer_cik, owner_cik, ticker, rule_score, strong_alert, trans_date), events
(cik, filing_date), prices (ticker, date), meta. Re-running replaces them.
"""
import math
import sys

import pandas as pd
from pymongo import ASCENDING, DESCENDING, MongoClient

import store

BATCH = 20_000


def records(df):
    """DataFrame -> Mongo documents: NaN/NaT -> missing, numpy scalars -> Python, dates -> datetime."""
    for row in df.to_dict("records"):
        doc = {}
        for k, v in row.items():
            if v is None or (isinstance(v, float) and math.isnan(v)) or v is pd.NaT:
                continue
            if isinstance(v, pd.Timestamp):
                v = v.to_pydatetime()
            elif hasattr(v, "item"):
                v = v.item()
            doc[k] = v
        yield doc


def load(db, name, df, indexes):
    db[name].drop()
    batch = []
    for doc in records(df):
        batch.append(doc)
        if len(batch) == BATCH:
            db[name].insert_many(batch)
            batch = []
    if batch:
        db[name].insert_many(batch)
    for ix in indexes:
        db[name].create_index(ix)
    print(f"{name}: {db[name].count_documents({}):,} documents")


def main(uri=store.MONGO_URI, dbname=store.MONGO_DB, data_dir=store.DATA_DIR):
    db = MongoClient(uri)[dbname]
    trades = store.read_parquet("trades", data_dir)
    load(db, "trades", trades, [[("issuer_cik", ASCENDING)], [("owner_cik", ASCENDING)], [("ticker", ASCENDING)],
                                [("rule_score", DESCENDING)], [("strong_alert", ASCENDING)], [("trans_date", ASCENDING)]])
    load(db, "events", store.read_parquet("events", data_dir), [[("cik", ASCENDING), ("filing_date", ASCENDING)]])
    load(db, "prices", store.read_parquet("prices", data_dir), [[("ticker", ASCENDING), ("date", ASCENDING)]])
    db.meta.drop()
    db.meta.insert_one(dict(store.read_meta(data_dir)))
    print("done; start the app with IW_BACKEND=mongo")


if __name__ == "__main__":
    main(*sys.argv[1:])
