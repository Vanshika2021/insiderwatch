"""Phase 5f: daily closes from Yahoo Finance (yfinance) for tickers that have trades but no Stooq prices.

Run on a laptop (not the cluster), for this course project's educational use only, and keep the output out of git:
  python3 scripts/fetch_supplement_prices.py missing_tickers.csv supplement_raw.csv
One request per ticker, sequential, with a pause between requests. Tickers Yahoo no longer lists (most delisted
companies) come back empty and are reported. Close is Yahoo's split-adjusted close (auto_adjust=False), the same
convention as Stooq. Output columns: ticker, date, close, volume.
"""
import csv
import re
import sys
import time

import yfinance as yf

PAUSE_S = 1.0
START, END = "2014-12-01", "2026-01-01"


def main():
    src, dst = sys.argv[1], sys.argv[2]
    extra = sys.argv[3].split(",") if len(sys.argv) > 3 else []
    with open(src) as fh:
        tickers = [r["ticker"] for r in csv.DictReader(fh)] + extra
    ok, empty, bad = [], [], []
    with open(dst, "w", newline="") as out:
        w = csv.writer(out)
        w.writerow(["ticker", "date", "close", "volume"])
        for t in dict.fromkeys(tickers):
            if not re.fullmatch(r"[A-Z0-9.\-]{1,10}", t or ""):
                bad.append(t)
                continue
            try:
                h = yf.Ticker(t).history(start=START, end=END, auto_adjust=False, actions=False)
            except Exception as e:  # network or parsing error: record and move on
                print(f"{t}: error {e}", file=sys.stderr)
                h = None
            if h is None or h.empty:
                empty.append(t)
            else:
                ok.append(t)
                for d, r in h.iterrows():
                    if r["Close"] == r["Close"]:
                        w.writerow([t, d.date().isoformat(), float(r["Close"]), float(r["Volume"])])
            time.sleep(PAUSE_S)
    print(f"tickers: {len(ok) + len(empty) + len(bad)} | with prices {len(ok)} | empty {len(empty)} | skipped (malformed) {len(bad)}")
    print("skipped:", bad)
    print("with prices:", ",".join(ok))


if __name__ == "__main__":
    main()
