"""Phase 10, step 4a: a blank sheet for blind hand labelling of a random subset of the sample.

The sheet has no LLM answers, no item codes and no stock returns, so the hand labels are independent of what is
being checked. Each row has the EDGAR link; --texts also writes a Markdown file with the exact text the model read,
so you can label from the same input (open the link when the excerpt is not enough).

  python3 jobs/llm/make_hand_sheet.py --sample runs/phase10_llm/sample_8ks.csv --texts ~/iw_llm/texts.jsonl \
    --n 75 --out runs/phase10_llm/hand_labels.csv

Fill in event_type, sentiment and material with the values listed in runs/phase10_llm.md (case does not matter;
y/n and pos/neg/neu are accepted). Leave a cell empty if you cannot tell; it is then left out of that field's score.
"""
import argparse
import csv
import json
import os
import random
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import llm_lib  # noqa: E402

SHEET_COLS = ["hand_id", "accession_number", "company", "filing_date", "edgar_url", "event_type", "sentiment",
              "material", "notes"]


def pick(rows, ok_accessions, n, seed):
    pool = sorted((r for r in rows if r["accession_number"] in ok_accessions), key=lambda r: r["accession_number"])
    rng = random.Random(seed)
    chosen = rng.sample(pool, min(n, len(pool)))
    rng.shuffle(chosen)  # not grouped by item bucket, so the order gives nothing away
    return chosen


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", default="runs/phase10_llm/sample_8ks.csv")
    ap.add_argument("--texts", default="~/iw_llm/texts.jsonl")
    ap.add_argument("--n", type=int, default=75)
    ap.add_argument("--seed", type=int, default=6514)
    ap.add_argument("--out", default="runs/phase10_llm/hand_labels.csv")
    ap.add_argument("--texts-md", default="~/iw_llm/hand_label_texts.md")
    a = ap.parse_args()

    with open(a.sample, newline="", encoding="utf-8") as f:
        rows = list(csv.DictReader(f))
    texts = {}
    tp = os.path.expanduser(a.texts)
    if os.path.exists(tp):
        with open(tp, encoding="utf-8") as f:
            for line in f:
                t = json.loads(line)
                if t.get("status") == "ok":
                    texts[t["accession_number"]] = t["text"]
    ok = set(texts) if texts else {r["accession_number"] for r in rows}
    chosen = pick(rows, ok, a.n, a.seed)

    if os.path.exists(a.out):
        raise SystemExit(f"{a.out} exists; refusing to overwrite hand labels. Delete it first to start over.")
    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    with open(a.out, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=SHEET_COLS)
        w.writeheader()
        for i, r in enumerate(chosen, 1):
            w.writerow({"hand_id": i, "accession_number": r["accession_number"], "company": r["company"],
                        "filing_date": r["filing_date"], "edgar_url": r["index_url"]})
    if texts:
        a.texts_md = os.path.expanduser(a.texts_md)
        with open(a.texts_md, "w", encoding="utf-8") as f:
            f.write("# Phase 10 hand labels: the text the model read\n\nAllowed values: event_type = "
                    + ", ".join(llm_lib.EVENT_TYPES) + "; sentiment = positive, negative, neutral; "
                    "material = yes, no.\n")
            for i, r in enumerate(chosen, 1):
                f.write(f"\n---\n\n## {i}. {r['company']} ({r['filing_date']})\n\n{r['index_url']}\n\n"
                        f"```text\n{texts[r['accession_number']]}\n```\n")
    print(f"{len(chosen)} filings -> {a.out}" + (f" and {a.texts_md}" if texts else ""))


if __name__ == "__main__":
    main()
