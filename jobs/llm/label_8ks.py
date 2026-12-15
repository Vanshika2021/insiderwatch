"""Phase 10, step 3: label each downloaded 8-K with a hosted LLM (Gemini API), temperature 0, fixed prompt.

Reads texts.jsonl from fetch_8k_text.py and the sample CSV, sends prompt_v1.txt filled in with the filing text, and
asks for JSON that must match a schema (event_type / sentiment / material from fixed lists, plus a summary). Every
answer is checked again with llm_lib.validate_label; a bad answer is retried, then recorded as an error.

Results go to --raw (JSON lines, appended, so a rerun skips filings already labelled) and then to --out-csv and,
when pyarrow is available, a Parquet file next to it. Both are keyed by accession_number, ready to join to
silver_events / trades. Each row logs the requested model, the model version the API reports, the prompt hash and
token counts.

The API key is read from the GEMINI_API_KEY environment variable (never from the command line or a file in the repo):
  read -s GEMINI_API_KEY && export GEMINI_API_KEY
  python3 jobs/llm/label_8ks.py --texts ~/iw_llm/texts.jsonl --model gemini-2.5-flash

--backend mock labels from keywords without any API call. It only exists to test the pipeline end to end; its
output must never be reported as results.
"""
import argparse
import csv
import datetime as dt
import json
import os
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import llm_lib  # noqa: E402

API = "https://generativelanguage.googleapis.com/v1beta"
OUT_COLS = ["accession_number", "cik", "company", "filing_date", "items", "bucket", "event_type", "sentiment",
            "material", "summary", "status", "model_requested", "model_version", "prompt_version", "prompt_sha",
            "temperature", "input_chars", "prompt_tokens", "output_tokens", "thought_tokens", "labelled_at"]


def _post(url, body, key, timeout=120):
    req = urllib.request.Request(url, data=json.dumps(body).encode("utf-8"), method="POST",
                                 headers={"Content-Type": "application/json", "x-goog-api-key": key})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8"))


def check_model(model, key):
    """Fail early with the list of usable models if the name is wrong."""
    try:
        req = urllib.request.Request(f"{API}/models/{model}", headers={"x-goog-api-key": key})
        with urllib.request.urlopen(req, timeout=30) as r:
            info = json.loads(r.read().decode("utf-8"))
        return info.get("version") or info.get("name")
    except urllib.error.HTTPError as e:
        if e.code in (400, 404):
            req = urllib.request.Request(f"{API}/models?pageSize=200", headers={"x-goog-api-key": key})
            with urllib.request.urlopen(req, timeout=30) as r:
                names = [m["name"].split("/", 1)[1] for m in json.loads(r.read().decode("utf-8")).get("models", [])
                         if "generateContent" in m.get("supportedGenerationMethods", [])]
            raise SystemExit(f"model {model!r} not found. Models with generateContent:\n  " +
                             "\n  ".join(n for n in names if "flash" in n or "pro" in n))
        raise


def gemini_call(prompt, model, key, temperature=0.0, max_output_tokens=2048):
    body = {
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {"temperature": temperature, "maxOutputTokens": max_output_tokens,
                             "responseMimeType": "application/json", "responseSchema": llm_lib.RESPONSE_SCHEMA},
    }
    r = _post(f"{API}/models/{model}:generateContent", body, key)
    cands = r.get("candidates") or []
    if not cands:
        raise ValueError(f"no candidates (promptFeedback={r.get('promptFeedback')})")
    parts = (cands[0].get("content") or {}).get("parts") or []
    text = "".join(p.get("text", "") for p in parts if not p.get("thought"))
    if not text:
        raise ValueError(f"empty answer (finishReason={cands[0].get('finishReason')})")
    u = r.get("usageMetadata") or {}
    return text, {"model_version": r.get("modelVersion") or model, "prompt_tokens": u.get("promptTokenCount"),
                  "output_tokens": u.get("candidatesTokenCount"), "thought_tokens": u.get("thoughtsTokenCount")}


MOCK_RULES = [("earnings", ("results of operations", "quarter", "earnings")),
              ("exec change", ("departure of directors", "appointment", "resign")),
              ("M&A/agreement", ("merger", "agreement", "acqui")),
              ("financing", ("offering", "credit agreement", "notes due", "private placement")),
              ("restructuring", ("restructuring", "bankruptcy", "impairment")),
              ("legal/regulatory", ("settlement", "lawsuit", "fda", "nasdaq"))]


def mock_call(prompt, *_):
    low = prompt.split("<<<", 1)[-1].lower()
    ev = next((e for e, kws in MOCK_RULES if any(k in low for k in kws)), "other")
    text = json.dumps({"event_type": ev, "sentiment": "neutral", "material": "no", "summary": "mock label"})
    return text, {"model_version": "mock", "prompt_tokens": None, "output_tokens": None, "thought_tokens": None}


def read_jsonl(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def write_outputs(raw_rows, out_csv):
    latest = {}
    for r in raw_rows:  # last answer per accession wins (a retry after an error replaces the error)
        latest[r["accession_number"]] = r
    rows = sorted(latest.values(), key=lambda r: r["accession_number"])
    os.makedirs(os.path.dirname(out_csv) or ".", exist_ok=True)
    with open(out_csv, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=OUT_COLS, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
        cols = {c: [r.get(c) for r in rows] for c in OUT_COLS}
        for c in ("input_chars", "prompt_tokens", "output_tokens", "thought_tokens"):
            cols[c] = pa.array([None if v in (None, "") else int(v) for v in cols[c]], pa.int64())
        cols["temperature"] = pa.array([None if v in (None, "") else float(v) for v in cols["temperature"]],
                                       pa.float64())
        pq.write_table(pa.table(cols), os.path.splitext(out_csv)[0] + ".parquet")
    except ImportError:
        print("pyarrow not found: wrote CSV only")
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--texts", default="~/iw_llm/texts.jsonl")
    ap.add_argument("--sample", default="runs/phase10_llm/sample_8ks.csv")
    ap.add_argument("--prompt", default=llm_lib.DEFAULT_PROMPT)
    ap.add_argument("--backend", choices=["gemini", "mock"], default="gemini")
    ap.add_argument("--model", default="gemini-2.5-flash")
    ap.add_argument("--temperature", type=float, default=0.0)
    ap.add_argument("--rpm", type=float, default=10.0, help="requests per minute (free tier limits are low)")
    ap.add_argument("--retries", type=int, default=3)
    ap.add_argument("--limit", type=int, default=0, help="label only the first N filings (trial run)")
    ap.add_argument("--raw", default="~/iw_llm/labels_raw.jsonl")
    ap.add_argument("--out-csv", default="runs/phase10_llm/llm_labels.csv")
    ap.add_argument("--price-in", type=float, default=0.0, help="$ per 1M input tokens, for the cost line")
    ap.add_argument("--price-out", type=float, default=0.0, help="$ per 1M output (incl. thinking) tokens")
    a = ap.parse_args()

    tmpl, sha = llm_lib.load_prompt(a.prompt)
    pver = os.path.splitext(os.path.basename(a.prompt))[0]
    with open(a.sample, newline="", encoding="utf-8") as f:
        meta = {r["accession_number"]: r for r in csv.DictReader(f)}
    texts = [t for t in read_jsonl(os.path.expanduser(a.texts)) if t["accession_number"] in meta]
    if a.limit:
        texts = texts[:a.limit]
    raw_path = os.path.expanduser(a.raw)
    os.makedirs(os.path.dirname(raw_path) or ".", exist_ok=True)
    done = {r["accession_number"] for r in read_jsonl(raw_path) if r.get("status") in ("ok", "no_text")}

    if a.backend == "gemini":
        key = os.environ.get("GEMINI_API_KEY") or os.environ.get("GOOGLE_API_KEY")
        if not key:
            raise SystemExit("set GEMINI_API_KEY first:  read -s GEMINI_API_KEY && export GEMINI_API_KEY")
        print(f"model {a.model} -> {check_model(a.model, key)}; prompt {pver} sha {sha}; temperature {a.temperature}")
        call = lambda p: gemini_call(p, a.model, key, a.temperature)  # noqa: E731
    else:
        print("MOCK backend: keyword rules, no API call. Not for results.")
        call = mock_call

    gap, last, n_new, tok_in, tok_out = 60.0 / a.rpm, 0.0, 0, 0, 0
    todo = [t for t in texts if t["accession_number"] not in done]
    print(f"{len(texts)} filings with text, {len(done)} already labelled, {len(todo)} to do")
    with open(raw_path, "a", encoding="utf-8") as fo:
        for i, t in enumerate(todo, 1):
            m = meta[t["accession_number"]]
            rec = {"accession_number": t["accession_number"], "cik": m["cik"], "company": m["company"],
                   "filing_date": m["filing_date"], "items": m["items"], "bucket": m["bucket"],
                   "model_requested": a.model if a.backend == "gemini" else "mock", "prompt_version": pver,
                   "prompt_sha": sha, "temperature": a.temperature, "input_chars": t.get("input_chars"),
                   "labelled_at": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")}
            if t.get("status") != "ok" or not t.get("text"):
                rec.update(status="no_text")
            else:
                prompt = llm_lib.render_prompt(tmpl, m["company"], m["filing_date"], t["text"])
                err = None
                for attempt in range(a.retries + 1):
                    wait = gap - (time.time() - last)
                    if wait > 0 and a.backend == "gemini":
                        time.sleep(wait)
                    last = time.time()
                    try:
                        text, info = call(prompt)
                        rec.update(info)
                        rec.update(llm_lib.validate_label(text), status="ok")
                        tok_in += info.get("prompt_tokens") or 0
                        tok_out += (info.get("output_tokens") or 0) + (info.get("thought_tokens") or 0)
                        err = None
                        break
                    except urllib.error.HTTPError as e:
                        err = f"HTTP {e.code}: {e.read()[:200]!r}"
                        if e.code in (400, 401, 403):
                            raise SystemExit(f"API refused the request: {err}")
                        time.sleep(min(120, 10 * 2 ** attempt))  # 429 / 5xx
                    except (ValueError, urllib.error.URLError, TimeoutError) as e:
                        err = f"{type(e).__name__}: {e}"
                        time.sleep(2)
                if err:
                    rec.update(status=f"error: {err}"[:300])
            fo.write(json.dumps(rec) + "\n")
            fo.flush()
            n_new += 1
            if i % 10 == 0 or i == len(todo):
                cost = tok_in / 1e6 * a.price_in + tok_out / 1e6 * a.price_out
                print(f"{i}/{len(todo)} labelled; tokens in {tok_in:,} out {tok_out:,}"
                      + (f"; ~${cost:.2f}" if a.price_in or a.price_out else ""), flush=True)

    rows = write_outputs(read_jsonl(raw_path), a.out_csv)
    ok = sum(r.get("status") == "ok" for r in rows)
    print(f"{ok}/{len(rows)} filings labelled ok -> {a.out_csv}")


if __name__ == "__main__":
    main()
