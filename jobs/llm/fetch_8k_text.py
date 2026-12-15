"""Phase 10, step 2: download each sampled 8-K from EDGAR and turn it into the text the model will read.

Per filing: the -index.htm page, the main 8-K document, and the EX-99.1 press release when there is one (else the
first EX-99.x). SEC rules: a User-Agent with a name and email, and at most 10 requests/second (we use 5 by default).
Every download is cached under --cache (one folder per accession), so a rerun never fetches a file twice.

Output (--out, JSON lines, one per filing): accession_number, main_url, ex_url, main_chars, ex_chars, input_chars,
status ("ok" / "no_main_doc" / "error: ...") and text (what the model sees: llm_lib.build_input).

  python3 jobs/llm/fetch_8k_text.py --sample runs/phase10_llm/sample_8ks.csv \
    --user-agent "NYU CS-GY6513 dr3956@nyu.edu" --cache ~/iw_llm/edgar_cache --out ~/iw_llm/texts.jsonl
"""
import argparse
import csv
import gzip
import json
import os
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import llm_lib  # noqa: E402


class Fetcher:
    def __init__(self, user_agent, cache, max_rps=5.0, opener=None):
        if "@" not in user_agent:
            raise SystemExit("SEC asks for a User-Agent with a name and an email, e.g. 'NYU CS-GY6513 you@nyu.edu'")
        self.ua, self.cache, self.gap = user_agent, os.path.expanduser(cache), 1.0 / max_rps
        self.opener = opener or urllib.request.urlopen
        self._last, self.requests, self.cache_hits = 0.0, 0, 0

    def _path(self, accession, name):
        d = os.path.join(self.cache, accession)
        os.makedirs(d, exist_ok=True)
        return os.path.join(d, name)

    def get(self, url, accession, name, retries=4):
        path = self._path(accession, name)
        if os.path.exists(path) and os.path.getsize(path) > 0:
            self.cache_hits += 1
            with open(path, encoding="utf-8", errors="replace") as f:
                return f.read()
        for attempt in range(retries + 1):
            wait = self.gap - (time.time() - self._last)
            if wait > 0:
                time.sleep(wait)
            self._last = time.time()
            self.requests += 1
            req = urllib.request.Request(url, headers={"User-Agent": self.ua, "Accept-Encoding": "gzip"})
            try:
                with self.opener(req, timeout=30) as r:
                    data = r.read()
                    enc = (r.headers.get("Content-Encoding") or "").lower() if hasattr(r, "headers") else ""
                if enc == "gzip":
                    data = gzip.decompress(data)
                text = data.decode("utf-8", errors="replace")
                if "Request Rate Threshold Exceeded" in text[:3000] or "Undeclared Automated Tool" in text[:3000]:
                    raise urllib.error.HTTPError(url, 429, "SEC rate page", None, None)
                with open(path + ".part", "w", encoding="utf-8") as f:
                    f.write(text)
                os.replace(path + ".part", path)
                return text
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    raise
                if attempt == retries:
                    raise
                time.sleep(min(60, 5 * 2 ** attempt))  # 429/5xx: back off
            except (urllib.error.URLError, TimeoutError, ConnectionError):
                if attempt == retries:
                    raise
                time.sleep(min(60, 5 * 2 ** attempt))


def ext(url):
    return os.path.splitext(url.split("?")[0])[1] or ".htm"


def fetch_one(f, row, max_main, max_ex):
    acc = row["accession_number"]
    out = {"accession_number": acc, "main_url": None, "ex_url": None, "main_chars": 0, "ex_chars": 0,
           "input_chars": 0, "status": "ok", "text": ""}
    try:
        idx = f.get(llm_lib.index_url(row["cik"], acc), acc, "index.htm")
        main_url, ex_url = llm_lib.parse_index(idx)
        out["main_url"], out["ex_url"] = main_url, ex_url
        if not main_url:
            out["status"] = "no_main_doc"
            return out
        main_text = llm_lib.html_to_text(f.get(main_url, acc, "main" + ext(main_url)))
        ex_text = llm_lib.html_to_text(f.get(ex_url, acc, "ex99" + ext(ex_url))) if ex_url else ""
        out["main_chars"], out["ex_chars"] = len(main_text), len(ex_text)
        out["text"] = llm_lib.build_input(main_text, ex_text, max_main, max_ex)
        out["input_chars"] = len(out["text"])
    except Exception as e:  # keep going; the row records what failed
        out["status"] = f"error: {type(e).__name__}: {e}"[:300]
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", default="runs/phase10_llm/sample_8ks.csv")
    ap.add_argument("--user-agent", required=True, help="name + email, e.g. 'NYU CS-GY6513 dr3956@nyu.edu'")
    ap.add_argument("--cache", default="~/iw_llm/edgar_cache")
    ap.add_argument("--out", default="~/iw_llm/texts.jsonl")
    ap.add_argument("--max-rps", type=float, default=5.0)
    ap.add_argument("--max-main-chars", type=int, default=4000)
    ap.add_argument("--max-ex-chars", type=int, default=6000)
    ap.add_argument("--limit", type=int, default=0, help="only the first N filings (for a trial run)")
    a = ap.parse_args()
    if a.max_rps > 10:
        raise SystemExit("SEC allows at most 10 requests/second")

    with open(a.sample, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    if a.limit:
        rows = rows[:a.limit]
    f = Fetcher(a.user_agent, a.cache, a.max_rps)
    out_path = os.path.expanduser(a.out)
    os.makedirs(os.path.dirname(out_path) or ".", exist_ok=True)
    t0, n_ok = time.time(), 0
    with open(out_path, "w", encoding="utf-8") as fo:
        for i, row in enumerate(rows, 1):
            rec = fetch_one(f, row, a.max_main_chars, a.max_ex_chars)
            n_ok += rec["status"] == "ok"
            fo.write(json.dumps(rec) + "\n")
            if i % 25 == 0 or i == len(rows):
                print(f"{i}/{len(rows)} filings, {n_ok} ok, {f.requests} requests, {f.cache_hits} from cache, "
                      f"{time.time() - t0:.0f}s", flush=True)
    print(f"wrote {out_path}")


if __name__ == "__main__":
    main()
