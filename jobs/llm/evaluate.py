"""Phase 10, step 4b: how good are the LLM labels?

1. Reference labels vs LLM (the blind sheet): agreement per field with a 95% Wilson interval, Cohen's kappa, the score
   of always guessing the most common reference label (a baseline), and the event_type confusion matrix.
2. SEC item codes vs LLM event_type (all labelled filings): does the label match what the item codes say? Only
   filings whose items point to a definite type count (llm_lib.ITEM_EVENT); 7.01/8.01-only filings are skipped.
   The same check for the reference labels shows how far item codes are from a careful independent reading.
3. Stock reaction vs LLM: LLM "material" against our price-based `material` flag (|ar_5| above the 90th percentile),
   and LLM sentiment against the sign of the 5-day abnormal return for filings with a material move.

  python3 jobs/llm/evaluate.py --md runs/phase10_llm.md
"""
import argparse
import csv
import os
import re
import sys
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import llm_lib  # noqa: E402


def read_csv(path):
    if not path or not os.path.exists(path):
        return []
    with open(path, newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


def pct(k, n):
    return f"{k / n:.1%}" if n else "–"


def ci(k, n):
    lo, hi = llm_lib.wilson(k, n)
    return f"{lo:.0%}–{hi:.0%}" if n else "–"


def to_bool(v):
    s = str(v).strip().lower()
    return True if s in ("true", "1", "yes") else False if s in ("false", "0", "no") else None


def to_float(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def confusion(pairs, cats):
    m = defaultdict(Counter)
    for h, l in pairs:
        m[h][l] += 1
    used = [c for c in cats if any(m[c].values()) or any(m[h][c] for h in cats)]
    head = "| reference \\ LLM | " + " | ".join(used) + " | total |\n|---|" + "---:|" * (len(used) + 1) + "\n"
    body = ""
    for h in used:
        body += f"| **{h}** | " + " | ".join(str(m[h][l]) if m[h][l] else "·" for l in used) + \
                f" | {sum(m[h].values())} |\n"
    return head + body


def hand_section(hand, labels):
    lab = {r["accession_number"]: r for r in labels if r.get("status") == "ok"}
    filled, errors = [], []
    for r in hand:
        row = {"accession_number": r["accession_number"], "company": r.get("company", "")}
        try:
            for f in llm_lib.LABEL_FIELDS:
                row[f] = llm_lib.normalise_hand(f, r.get(f))
        except ValueError as e:
            errors.append(f"hand_id {r.get('hand_id')}: {e}")
            continue
        if any(row[f] for f in llm_lib.LABEL_FIELDS):
            filled.append(row)
    if errors:
        raise SystemExit("fix these reference labels first:\n  " + "\n  ".join(errors))
    if not filled:
        return "Reference labels: the sheet is not filled in yet.\n", []

    out = [f"Reference-labelled filings: **{len(filled)}** of {len(hand)} on the sheet "
           f"({sum(r['accession_number'] in lab for r in filled)} also have an LLM label).\n",
           "| Field | n | LLM = reference | Agreement | 95% CI | Cohen's κ | Always-majority baseline |",
           "|---|---:|---:|---:|---:|---:|---:|"]
    pairs_ev, disagreements = [], []
    for f in llm_lib.LABEL_FIELDS:
        pairs = [(r[f], lab[r["accession_number"]][f]) for r in filled
                 if r[f] and r["accession_number"] in lab]
        n, k = len(pairs), sum(h == l for h, l in pairs)
        maj = Counter(h for h, _ in pairs).most_common(1)
        base = f"{maj[0][1] / n:.1%} ({maj[0][0]})" if maj else "–"
        kap = llm_lib.cohen_kappa([h for h, _ in pairs], [l for _, l in pairs])
        out.append(f"| {f} | {n} | {k} | **{pct(k, n)}** | {ci(k, n)} | {kap:.2f} | {base} |")
        if f == "event_type":
            pairs_ev = pairs
    out.append("\n**event_type confusion matrix** (rows: reference label, columns: LLM label)\n")
    out.append(confusion(pairs_ev, llm_lib.EVENT_TYPES))
    for r in filled:
        l = lab.get(r["accession_number"])
        if l and r["event_type"] and r["event_type"] != l["event_type"]:
            disagreements.append(f"- {r['company']} ({l['filing_date']}, items {l['items']}): reference "
                                 f"**{r['event_type']}**, LLM **{l['event_type']}**. LLM summary: {l['summary']}")
    if disagreements:
        out.append("**event_type disagreements**\n")
        out += disagreements[:20]
        if len(disagreements) > 20:
            out.append(f"- … and {len(disagreements) - 20} more")
    return "\n".join(out) + "\n", filled


def items_section(labels, hand_filled, sample):
    lab = [r for r in labels if r.get("status") == "ok"]
    items = {r["accession_number"]: r["items"] for r in sample}
    out = ["| Labels | Filings with a definite item type | Label matches an item type | Share |",
           "|---|---:|---:|---:|"]
    by_bucket = defaultdict(lambda: [0, 0])
    n = k = 0
    for r in lab:
        exp = llm_lib.expected_event_types(items.get(r["accession_number"], r.get("items")))
        if not exp:
            continue
        n += 1
        k += r["event_type"] in exp
        b = by_bucket[r.get("bucket") or llm_lib.bucket(r.get("items"))]
        b[0] += 1
        b[1] += r["event_type"] in exp
    out.append(f"| LLM (all labelled) | {n} | {k} | **{pct(k, n)}** |")
    hn = hk = 0
    for r in hand_filled:
        exp = llm_lib.expected_event_types(items.get(r["accession_number"]))
        if exp and r["event_type"]:
            hn += 1
            hk += r["event_type"] in exp
    if hn:
        out.append(f"| Claude reference (blind sheet) | {hn} | {hk} | {pct(hk, hn)} |")
    out.append("\nBy sampling bucket (LLM): " + "; ".join(
        f"{b} {pct(v[1], v[0])} of {v[0]}" for b, v in sorted(by_bucket.items())) + ".\n")
    dist = Counter(r["event_type"] for r in lab)
    out.append("LLM event_type counts: " + ", ".join(f"{e} {dist[e]}" for e in llm_lib.EVENT_TYPES) + ".\n")
    return "\n".join(out) + "\n"


def price_section(labels, sample):
    s = {r["accession_number"]: r for r in sample}
    lab = [r for r in labels if r.get("status") == "ok" and r["accession_number"] in s]
    m = Counter()
    sent_n = sent_k = 0
    for r in lab:
        pm = to_bool(s[r["accession_number"]].get("material"))
        ar = to_float(s[r["accession_number"]].get("ar_5"))
        if pm is None:
            continue
        m[(r["material"], "material move" if pm else "no material move")] += 1
        if pm and ar is not None and r["sentiment"] != "neutral":
            sent_n += 1
            sent_k += (r["sentiment"] == "positive") == (ar > 0)
    tot = sum(m.values())
    agree = m[("yes", "material move")] + m[("no", "no material move")]
    pm_yes = m[("yes", "material move")] + m[("no", "material move")]
    out = ["| LLM material \\ price | material move | no material move |", "|---|---:|---:|"]
    for v in ("yes", "no"):
        out.append(f"| {v} | {m[(v, 'material move')]} | {m[(v, 'no material move')]} |")
    out.append(f"\nAgreement {pct(agree, tot)} of {tot}. Of the {pm_yes} filings whose stock moved materially, the "
               f"LLM called {pct(m[('yes', 'material move')], pm_yes)} material. Sentiment had the same sign as "
               f"the 5-day abnormal return for {sent_k} of {sent_n} material moves with a non-neutral sentiment "
               f"({pct(sent_k, sent_n)}; 50% = coin flip).\n")
    return "\n".join(out) + "\n"


def coverage(sample, labels):
    st = Counter("ok" if r.get("status") == "ok" else ("no_text" if r.get("status") == "no_text" else "error")
                 for r in labels)
    models = Counter(r.get("model_version") for r in labels if r.get("status") == "ok")
    prompts = Counter(f"{r.get('prompt_version')} ({r.get('prompt_sha')})" for r in labels)
    tok = [int(r["prompt_tokens"]) for r in labels if r.get("prompt_tokens") not in (None, "")]
    return (f"Sampled 8-Ks: **{len(sample)}**. Labelled ok: **{st['ok']}**, no text downloaded: {st['no_text']}, "
            f"model errors: {st['error']}. Model version(s): {', '.join(f'`{k}` ({v})' for k, v in models.items())}. "
            f"Prompt: {', '.join(prompts)}. Temperature: "
            f"{', '.join(sorted({str(r.get('temperature')) for r in labels}))}."
            + (f" Mean input: {sum(tok) / len(tok):,.0f} tokens." if tok else "") + "\n")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", default="runs/phase10_llm/sample_8ks.csv")
    ap.add_argument("--labels", default="runs/phase10_llm/llm_labels.csv")
    ap.add_argument("--hand", default="runs/phase10_llm/hand_labels.csv")
    ap.add_argument("--md", default="", help="markdown file whose RESULTS block is replaced")
    a = ap.parse_args()
    sample, labels, hand = read_csv(a.sample), read_csv(a.labels), read_csv(a.hand)
    if not labels:
        raise SystemExit(f"no labels in {a.labels}")
    if any(r.get("model_version") == "mock" for r in labels):
        print("WARNING: these are MOCK labels (pipeline test), not model output", file=sys.stderr)
    hand_md, filled = hand_section(hand, labels)
    md = ("### Coverage\n\n" + coverage(sample, labels) + "\n### 1. Claude reference labels vs LLM\n\n" + hand_md +
          "\n### 2. SEC item codes vs event_type\n\n" + items_section(labels, filled, sample) +
          "\n### 3. Stock reaction vs material and sentiment\n\n" + price_section(labels, sample))
    print(md)
    if a.md:
        with open(a.md, encoding="utf-8") as f:
            doc = f.read()
        new, n = re.subn(r"(<!-- RESULTS:START -->\n).*?(<!-- RESULTS:END -->)",
                         lambda m: m.group(1) + md + "\n" + m.group(2), doc, flags=re.S)
        if not n:
            raise SystemExit(f"no RESULTS markers in {a.md}")
        with open(a.md, "w", encoding="utf-8") as f:
            f.write(new)
        print(f"updated {a.md}")


if __name__ == "__main__":
    main()
