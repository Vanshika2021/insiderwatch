"""Phase 10, step 1b: stratified random sample of 8-Ks (fixed seed), by item-code bucket and year.

Buckets (llm_lib.bucket, first match wins): earnings_2.02, agreement_1.01, exec_5.02, other_8.01 (only 8.01 with
7.01/9.01) and rest (every other item mix, e.g. 2.01 deals, 2.03/3.02 financing, 5.07 votes, 2.05 restructuring).
Within a bucket the quota is spread evenly over the years; years that run short are filled from the others.
Only original 8-Ks (not 8-K/A) with item codes, and by default only those with a 5-day return, are eligible,
so the price check in evaluate.py covers every sampled filing.

  python3 jobs/llm/sample_8ks.py --list ~/iw_llm/8k_list.csv --out runs/phase10_llm/sample_8ks.csv
"""
import argparse
import csv
import os
import random
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import llm_lib  # noqa: E402

SAMPLE_COLS = ["sample_id", "bucket", "cik", "company", "ticker", "form", "filing_date", "year", "accession_number",
               "items", "ar_5", "material", "index_url"]


def eligible(rows, start, end, require_return=True):
    out = []
    for r in rows:
        if r.get("form") != "8-K" or not llm_lib.parse_items(r.get("items")):
            continue
        y = int(str(r["filing_date"])[:4])
        if not start <= y <= end:
            continue
        if require_return and r.get("ar_5") in (None, "", "null", "NaN"):
            continue
        out.append(dict(r, year=y, bucket=llm_lib.bucket(r.get("items"))))
    return out


def stratified(rows, per_bucket, seed):
    rng = random.Random(seed)
    by = defaultdict(lambda: defaultdict(list))
    for r in sorted(rows, key=lambda r: r["accession_number"]):  # input order must not matter
        by[r["bucket"]][r["year"]].append(r)
    picked = []
    for b in llm_lib.BUCKETS:
        years = sorted(by[b])
        if not years:
            continue
        for y in years:
            rng.shuffle(by[b][y])
        take = {y: 0 for y in years}
        left = per_bucket
        # round-robin over years: even spread, and short years are skipped once empty
        while left > 0:
            moved = False
            for y in years:
                if left and take[y] < len(by[b][y]):
                    take[y] += 1
                    left -= 1
                    moved = True
            if not moved:
                break
        for y in years:
            picked += by[b][y][:take[y]]
    return picked


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--list", required=True, help="CSV from export_8k_list.py")
    ap.add_argument("--out", default="runs/phase10_llm/sample_8ks.csv")
    ap.add_argument("--per-bucket", type=int, default=60)
    ap.add_argument("--seed", type=int, default=6513)
    ap.add_argument("--start-year", type=int, default=2015)
    ap.add_argument("--end-year", type=int, default=2025)
    ap.add_argument("--allow-no-return", action="store_true", help="also sample 8-Ks without a 5-day return")
    a = ap.parse_args()

    with open(a.list, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    el = eligible(rows, a.start_year, a.end_year, not a.allow_no_return)
    sample = stratified(el, a.per_bucket, a.seed)
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=SAMPLE_COLS, extrasaction="ignore")
        w.writeheader()
        for i, r in enumerate(sample, 1):
            w.writerow(dict(r, sample_id=i, index_url=llm_lib.index_url(r["cik"], r["accession_number"])))

    counts = defaultdict(int)
    for r in sample:
        counts[r["bucket"]] += 1
    print(f"{len(rows):,} 8-K rows, {len(el):,} eligible, {len(sample)} sampled (seed {a.seed}) -> {a.out}")
    for b in llm_lib.BUCKETS:
        print(f"  {b:15s} {counts[b]}")


if __name__ == "__main__":
    main()
