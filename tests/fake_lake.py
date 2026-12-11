"""Build a small fake InsiderWatch data lake on local disk, with the same table layouts as SCHEMA.md.

It writes silver_prices, silver_trades, silver_events, routine, gold/plan_flags and gold/plan_age under
<root>/insider/shared/full/. Then the real jobs (returns.py, alerts.py, alerts_v2.py) can run on it
locally, and so can the dashboard export, the Kafka replay and the price-supplement jobs. Nothing here
touches the cluster.

  python tests/fake_lake.py /tmp/iw_lake
  export IW_HDFS_HOME=file:///tmp/iw_lake IW_RUN=full
  spark-submit --master 'local[2]' --py-files config.py jobs/returns.py --tables events,trades
  ...

The numbers are random and mean nothing. One ticker (OTRK) deliberately has no prices, like the real gap.
"""
import os
import random
import sys
from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SEED = 7
START, END = date(2023, 1, 2), date(2025, 12, 31)
TICKERS = {  # ticker: (issuer_cik, name, start price, daily vol)
    "AAA": (1001, "ALPHA ROBOTICS INC", 40.0, 0.02), "BBB": (1002, "BETA BIOTECH CORP", 12.0, 0.04),
    "CCC": (1003, "GAMMA BANCORP", 55.0, 0.012), "DDD": (1004, "DELTA ENERGY CO", 30.0, 0.025),
    "EEE": (1005, "EPSILON SOFTWARE INC", 90.0, 0.022), "FFF": (1006, "ZETA FOODS INC", 25.0, 0.015),
    "GGG": (1007, "ETA MEDICAL DEVICES", 8.0, 0.05), "HHH": (1008, "THETA RETAIL GROUP", 18.0, 0.03),
    "CMTL": (1009, "COMTECH TELECOMMUNICATIONS CORP", 10.0, 0.04),
    "OTRK": (1136174, "ONTRAK, INC.", 20.0, 0.05),  # trades and 8-Ks but no prices (as in the real data)
}
NO_PRICES = {"OTRK"}
ROLES = ["officer", "director", "10% owner", "other"]
ITEMS = ["2.02,9.01", "5.02", "1.01,9.01", "8.01", "7.01,9.01", "2.02", "5.07"]


def holidays(y):
    return {date(y, 1, 1), date(y, 7, 4), date(y, 12, 25), date(y, 11, 28 if y == 2024 else 23 if y == 2023 else 27)}


def trading_days():
    d, out = START, []
    while d <= END:
        if d.weekday() < 5 and d not in holidays(d.year):
            out.append(d)
        d += timedelta(days=1)
    return out


def main(root):
    rnd = random.Random(SEED)
    base = f"file://{os.path.abspath(root)}/insider/shared/full"
    spark = (SparkSession.builder.master("local[2]").appName("fake-lake")
             .config("spark.sql.shuffle.partitions", "4").config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    days = trading_days()

    # 8-K events first, so prices can jump on them (some become "material").
    events, jumps = [], {}
    acc = 0
    for t, (cik, name, _, _) in TICKERS.items():
        d = START + timedelta(days=rnd.randint(5, 40))
        while d <= END:
            acc += 1
            items = rnd.choice(ITEMS)
            events.append((cik, name, "8-K", d, f"0000{cik:06d}-{d.year % 100:02d}-{acc:06d}", items, t))
            if rnd.random() < 0.25:
                jumps[(t, d)] = rnd.choice([-1, 1]) * rnd.uniform(0.18, 0.35)
            d += timedelta(days=rnd.randint(20, 75))

    # Prices: random walks with jumps on some 8-K days (next trading day if the 8-K date is not one).
    prices = []
    spy = 400.0
    for d in days:
        spy *= 1 + rnd.gauss(0.0004, 0.01)
        prices.append(("SPY", d, round(spy, 4), 5e7))
    day_set = set(days)

    def day0(d):
        while d not in day_set and d <= END:
            d += timedelta(days=1)
        return d

    jump_on = {}
    for (t, d), j in jumps.items():
        jump_on[(t, day0(d))] = jump_on.get((t, day0(d)), 0.0) + j
    for t, (_, _, p, vol) in TICKERS.items():
        if t in NO_PRICES:
            continue
        for d in days:
            p *= 1 + rnd.gauss(0.0002, vol) + jump_on.get((t, d), 0.0)
            prices.append((t, d, round(max(p, 0.5), 4), float(rnd.randint(100000, 5000000))))
    px = (spark.createDataFrame(prices, "ticker string, date date, close double, volume double")
          .withColumn("year", F.year("date")))
    px.write.mode("overwrite").partitionBy("year").parquet(f"{base}/silver/silver_prices")
    close = {(t, d): c for t, d, c, _ in prices}

    ev = (spark.createDataFrame(events, "cik long, company string, form string, filing_date date, accession_number string, "
                                        "items string, ticker string")
          .withColumn("item_codes", F.split("items", ","))
          .withColumn("ticker_source", F.lit("sec_map"))
          .withColumn("has_prices", ~F.col("ticker").isin(list(NO_PRICES)))
          .withColumn("year", F.year("filing_date"))
          .select("cik", "company", "form", "filing_date", "accession_number", "items", "item_codes", "ticker",
                  "ticker_source", "has_prices", "year"))
    ev.write.mode("overwrite").partitionBy("year").parquet(f"{base}/silver/silver_events")

    # Insiders: ~8 per issuer, some "routine" sellers on a plan.
    owners = []
    oc = 900000
    for t, (cik, name, _, _) in TICKERS.items():
        for _ in range(8):
            oc += 1
            role = rnd.choices(ROLES, [0.55, 0.3, 0.1, 0.05])[0]
            owners.append((oc, f"INSIDER {oc} {t}", role, t, cik, name))
    owners.append((904534, "PEIZER TERREN S", "director", "OTRK", 1136174, "ONTRAK, INC."))
    owners.append((1500001, "PETERMAN KEN", "officer", "CMTL", 1009, "COMTECH TELECOMMUNICATIONS CORP"))

    trades, flags, ages = [], [], []
    sk = 0
    for (oc, oname, role, t, cik, iname) in owners:
        n = rnd.randint(4, 30) if oc != 904534 else 0
        plan_owner = rnd.random() < 0.35
        adopt = START + timedelta(days=rnd.randint(0, 900))
        dates = sorted(rnd.choice(days) for _ in range(n))
        if oc == 904534:  # a burst of small plan sales right after adoption (the Peizer pattern)
            adopt = date(2025, 3, 3)
            dates = [d for d in days if date(2025, 3, 4) <= d <= date(2025, 4, 25)]
        for d in dates:
            sk += 1
            code = "S" if (oc == 904534 or rnd.random() < 0.72) else "P"
            c = close.get((t, d))
            price = round((c if c else 20.0) * (1 + rnd.gauss(0, 0.01)), 2)
            shares = float(rnd.choice([500, 1000, 2500, 5000, 12000, 40000]) * (1 if rnd.random() < 0.95 else 20))
            if oc == 904534:
                shares = float(rnd.randint(3000, 9000))
            acc_no = f"0001{oc:06d}-{d.year % 100:02d}-{sk:06d}"
            filing = d + timedelta(days=rnd.choice([0, 1, 1, 2, 2, 3]))
            q = f"{filing.year}q{(filing.month - 1) // 3 + 1}"
            flag = "no_close" if c is None else "ok"
            pv = price / c - 1 if c else None
            plan_text = plan_owner or oc == 904534
            aff = (plan_text and rnd.random() < 0.8) if d >= date(2023, 4, 1) else None
            trades.append((acc_no, sk, filing, d, d, "4", False, cik, iname, t, t, "sec_map", oc, oname,
                           "CEO" if role == "officer" else None, role == "officer", role == "director",
                           role == "10% owner", role == "other", role, 1, "Common Stock", code,
                           "A" if code == "P" else "D", shares, price, shares * price, c, pv, None, flag,
                           float(rnd.randint(50000, 2000000)), "D", aff, q))
            flags.append((acc_no, sk, code, d, aff, plan_text, False, False, plan_text))
            if plan_text and (rnd.random() < 0.7 or oc == 904534):
                ages.append((acc_no, sk, code, d, adopt if adopt <= d else None, "adopted",
                             (d - adopt).days if adopt <= d else None, adopt <= d, adopt > d))
    cols = ("accession_number string, trans_sk long, filing_date date, period_of_report date, trans_date date, "
            "document_type string, is_amendment boolean, issuer_cik long, issuer_name string, issuer_symbol string, "
            "ticker string, ticker_source string, owner_cik long, owner_name string, owner_title string, "
            "is_officer boolean, is_director boolean, is_ten_pct_owner boolean, is_other boolean, owner_role string, "
            "n_reporting_owners long, security_title string, trans_code string, acquired_disposed string, "
            "shares double, price double, value double, close_on_trans_date double, price_vs_close double, "
            "split_factor double, price_flag string, shares_owned_after double, direct_indirect string, "
            "aff_10b5_1 boolean, quarter string")
    spark.createDataFrame(trades, cols).write.mode("overwrite").partitionBy("quarter") \
        .parquet(f"{base}/silver/silver_trades")
    spark.createDataFrame(flags, "accession_number string, trans_sk long, trans_code string, trans_date date, "
                                 "aff_10b5_1 boolean, fn_plan boolean, fn_not boolean, remarks_plan boolean, "
                                 "plan_text boolean").write.mode("overwrite").parquet(f"{base}/gold/plan_flags")
    spark.createDataFrame(ages, "accession_number string, trans_sk long, trans_code string, trans_date date, "
                                "plan_adopt_date date, plan_date_kind string, plan_age_days int, parse_ok boolean, "
                                "only_future_dates boolean").write.mode("overwrite").parquet(f"{base}/gold/plan_age")

    # Routine labels (tab-separated text, like the MapReduce output).
    os.makedirs(f"{root}/insider/shared/full/routine", exist_ok=True)
    with open(f"{root}/insider/shared/full/routine/part-00000", "w") as f:
        for (oc, *_rest) in owners:
            for y in (2023, 2024, 2025):
                lab = rnd.choices(["routine", "opportunistic", "insufficient_history"], [0.2, 0.2, 0.6])[0]
                f.write(f"{oc}\t{y}\t{lab}\t{'3,6' if lab == 'routine' else '-'}\n")
    print(f"fake lake at {root}: {len(prices):,} prices, {len(events):,} 8-Ks, {len(trades):,} trades, "
          f"{len(owners)} insiders")
    spark.stop()


if __name__ == "__main__":
    main(sys.argv[1] if len(sys.argv) > 1 else "/tmp/iw_lake")
