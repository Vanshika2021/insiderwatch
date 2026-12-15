"""Phase 10 shared helpers: 8-K item codes, EDGAR index parsing, HTML to text, prompt building and label validation.

Standard library only, so every Phase 10 script runs on the cluster master with the system python3 (no pip install).
"""
import hashlib
import json
import math
import os
import re
from html.parser import HTMLParser

EVENT_TYPES = ["earnings", "M&A/agreement", "exec change", "financing", "legal/regulatory", "restructuring", "other"]
SENTIMENTS = ["positive", "negative", "neutral"]
MATERIAL = ["yes", "no"]
LABEL_FIELDS = ["event_type", "sentiment", "material"]

# Sampling strata. A filing goes to the first bucket whose rule matches, in this order.
BUCKETS = ["earnings_2.02", "agreement_1.01", "exec_5.02", "other_8.01", "rest"]

# What the SEC item codes say the event type should be. Items that can mean anything (7.01 Reg FD, 8.01 other
# events, 9.01 exhibits, 5.07 votes, 5.03 bylaws ...) are left out, so a filing with only those has no expectation.
ITEM_EVENT = {
    "2.02": "earnings",
    "1.01": "M&A/agreement", "1.02": "M&A/agreement", "2.01": "M&A/agreement",
    "5.02": "exec change",
    "2.03": "financing", "2.04": "financing", "3.02": "financing",
    "1.03": "restructuring", "2.05": "restructuring", "2.06": "restructuring",
    "3.01": "legal/regulatory", "4.02": "legal/regulatory",
}

PROMPT_DIR = os.path.dirname(os.path.abspath(__file__))
DEFAULT_PROMPT = os.path.join(PROMPT_DIR, "prompt_v1.txt")


# ---------------------------------------------------------------- item codes

def parse_items(items):
    """'2.02,9.01' -> ['2.02', '9.01']; None/NaN/'' -> []."""
    if items is None or (isinstance(items, float) and math.isnan(items)):
        return []
    return [i.strip() for i in str(items).split(",") if i.strip()]


def bucket(items):
    codes = set(parse_items(items))
    if "2.02" in codes:
        return "earnings_2.02"
    if "1.01" in codes:
        return "agreement_1.01"
    if "5.02" in codes:
        return "exec_5.02"
    if "8.01" in codes and codes <= {"7.01", "8.01", "9.01"}:
        return "other_8.01"
    return "rest"


def expected_event_types(items):
    """Event types the item codes point to (empty set = item codes say nothing definite)."""
    return {ITEM_EVENT[c] for c in parse_items(items) if c in ITEM_EVENT}


# ---------------------------------------------------------------- EDGAR

def acc_nodash(accession):
    return accession.replace("-", "")


def index_url(cik, accession):
    return f"https://www.sec.gov/Archives/edgar/data/{int(cik)}/{acc_nodash(accession)}/{accession}-index.htm"


def clean_doc_href(href):
    """Index links to inline-XBRL documents look like /ix?doc=/Archives/...; the raw document is the part after doc=."""
    if href.startswith("/ix?doc="):
        href = href[len("/ix?doc="):]
    if href.startswith("/"):
        href = "https://www.sec.gov" + href
    return href


class _IndexParser(HTMLParser):
    """Rows of the 'Document Format Files' table: (seq, description, href, type)."""

    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.rows, self._in_table, self._row, self._cell, self._href, self._depth = [], False, None, None, None, 0

    def handle_starttag(self, tag, attrs):
        a = dict(attrs)
        if tag == "table" and "tablefile" in (a.get("class") or "").lower():
            self._in_table = True
            self._depth += 1
        elif self._in_table and tag == "tr":
            self._row, self._href = [], None
        elif self._in_table and tag in ("td", "th") and self._row is not None:
            self._cell = ""
        elif self._in_table and tag == "a" and self._href is None and a.get("href"):
            self._href = a["href"]

    def handle_endtag(self, tag):
        if tag == "table" and self._in_table:
            self._in_table = False
        elif self._in_table and tag in ("td", "th") and self._cell is not None and self._row is not None:
            self._row.append(" ".join(self._cell.split()))
            self._cell = None
        elif self._in_table and tag == "tr" and self._row is not None:
            if len(self._row) >= 4 and self._href:
                self.rows.append({"seq": self._row[0], "description": self._row[1], "href": self._href,
                                  "type": self._row[3]})
            self._row = None

    def handle_data(self, data):
        if self._cell is not None:
            self._cell += data


def parse_index(html):
    """Return (main_8k_url, ex991_url) from a filing's -index.htm page. Either can be None.

    Only the first 'Document Format Files' table counts (the second one lists XBRL data files)."""
    p = _IndexParser()
    p.feed(html)
    main = ex = None
    ex_any = None
    for r in p.rows:
        t = r["type"].upper().strip()
        if main is None and t in ("8-K", "8-K/A"):
            main = clean_doc_href(r["href"])
        elif ex is None and re.fullmatch(r"EX-99\.0?1", t):
            ex = clean_doc_href(r["href"])
        elif ex_any is None and t.startswith("EX-99"):
            ex_any = clean_doc_href(r["href"])
    return main, ex or ex_any


# ---------------------------------------------------------------- HTML -> text

_SKIP = {"script", "style", "head", "title", "ix:header", "xml"}
_BLOCK = {"p", "div", "br", "tr", "li", "table", "h1", "h2", "h3", "h4", "h5", "h6", "section", "center"}


class _TextParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.out, self._skip = [], 0

    def handle_starttag(self, tag, attrs):
        if tag in _SKIP:
            self._skip += 1
        elif tag in _BLOCK:
            self.out.append("\n")
        elif tag in ("td", "th"):
            self.out.append(" ")

    def handle_startendtag(self, tag, attrs):
        if tag in _BLOCK:
            self.out.append("\n")

    def handle_endtag(self, tag):
        if tag in _SKIP:
            self._skip = max(0, self._skip - 1)
        elif tag in _BLOCK:
            self.out.append("\n")

    def handle_data(self, data):
        if not self._skip:
            self.out.append(data)


def html_to_text(raw):
    """Plain text from an EDGAR HTML document (or a .txt one, which is returned cleaned up)."""
    if not re.search(r"<(html|body|div|p|table|font)\b", raw[:20000], re.I):
        text = raw
    else:
        p = _TextParser()
        p.feed(raw)
        p.close()
        text = "".join(p.out)
    text = text.replace("\xa0", " ").replace("​", "")
    text = re.sub(r"[ \t\r\f\v]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


_ITEM_RE = re.compile(r"\bItem\s*\d\.\d{2}\b", re.I)
_SIG_RE = re.compile(r"\n\s*SIGNATURES?\s*\n", re.I)


def main_body(text):
    """The 8-K from its first 'Item x.xx' heading up to the signature block (the cover page is boilerplate)."""
    m = _ITEM_RE.search(text)
    body = text[m.start():] if m else text
    s = _SIG_RE.search(body)
    return (body[:s.start()] if s and s.start() > 20 else body).strip()


def cut(text, n):
    """First n characters, cut back to a sentence or line end when one is near."""
    if len(text) <= n:
        return text
    head = text[:n]
    k = max(head.rfind(". "), head.rfind("\n"))
    return (head[:k + 1] if k > n * 0.8 else head).rstrip() + " [...]"


def build_input(main_text, ex_text, max_main=4000, max_ex=6000):
    """Text the model sees: the start of the 8-K body, then the start of the EX-99.1 press release."""
    body = main_body(main_text or "")
    if not ex_text:
        return "=== 8-K ===\n" + cut(body, max_main + max_ex)
    return "=== 8-K ===\n" + cut(body, max_main) + "\n\n=== EX-99.1 press release ===\n" + cut(ex_text, max_ex)


# ---------------------------------------------------------------- prompt + labels

def load_prompt(path=DEFAULT_PROMPT):
    with open(path, encoding="utf-8") as f:
        tmpl = f.read()
    return tmpl, hashlib.sha256(tmpl.encode("utf-8")).hexdigest()[:12]


def render_prompt(tmpl, company, filing_date, text):
    return (tmpl.replace("{company}", str(company)).replace("{filing_date}", str(filing_date))
            .replace("{text}", text))


_EVENT_LOOKUP = {e.lower(): e for e in EVENT_TYPES}
_EVENT_LOOKUP.update({"m&a": "M&A/agreement", "agreement": "M&A/agreement", "m&a / agreement": "M&A/agreement",
                      "executive change": "exec change", "legal": "legal/regulatory",
                      "regulatory": "legal/regulatory", "legal / regulatory": "legal/regulatory"})


def validate_label(obj):
    """Check and normalise one model answer (a dict or a JSON string). Raises ValueError if it can't be used."""
    if isinstance(obj, str):
        s = obj.strip()
        s = re.sub(r"^```(?:json)?\s*|\s*```$", "", s)
        try:
            obj = json.loads(s)
        except json.JSONDecodeError as e:
            raise ValueError(f"not JSON: {e}") from None
    if not isinstance(obj, dict):
        raise ValueError("not a JSON object")
    missing = [k for k in LABEL_FIELDS + ["summary"] if k not in obj]
    if missing:
        raise ValueError(f"missing {missing}")
    ev = _EVENT_LOOKUP.get(str(obj["event_type"]).strip().lower())
    if ev is None:
        raise ValueError(f"bad event_type {obj['event_type']!r}")
    sent = str(obj["sentiment"]).strip().lower()
    if sent not in SENTIMENTS:
        raise ValueError(f"bad sentiment {obj['sentiment']!r}")
    mat = obj["material"]
    mat = ("yes" if mat else "no") if isinstance(mat, bool) else str(mat).strip().lower()
    if mat not in MATERIAL:
        raise ValueError(f"bad material {obj['material']!r}")
    summ = " ".join(str(obj["summary"]).split())
    if not summ:
        raise ValueError("empty summary")
    return {"event_type": ev, "sentiment": sent, "material": mat, "summary": summ[:300]}


def normalise_hand(field, value):
    """Hand-label cell -> allowed value, or None if blank. Raises ValueError for a typo, so it gets fixed."""
    if value is None or (isinstance(value, float) and math.isnan(value)) or str(value).strip() == "":
        return None
    v = str(value).strip()
    if field == "event_type":
        out = _EVENT_LOOKUP.get(v.lower())
    elif field == "sentiment":
        out = {"pos": "positive", "neg": "negative", "neu": "neutral"}.get(v.lower()[:3])
    else:
        out = {"y": "yes", "n": "no", "true": "yes", "false": "no", "1": "yes", "0": "no"}.get(v.lower(), v.lower())
        out = out if out in MATERIAL else None
    if out is None:
        raise ValueError(f"{field}: {value!r} is not one of the allowed values")
    return out


RESPONSE_SCHEMA = {
    "type": "OBJECT",
    "properties": {
        "event_type": {"type": "STRING", "enum": EVENT_TYPES},
        "sentiment": {"type": "STRING", "enum": SENTIMENTS},
        "material": {"type": "STRING", "enum": MATERIAL},
        "summary": {"type": "STRING"},
    },
    "required": ["event_type", "sentiment", "material", "summary"],
    "propertyOrdering": ["event_type", "sentiment", "material", "summary"],
}


# ---------------------------------------------------------------- small stats

def wilson(k, n, z=1.96):
    """95% Wilson interval for k successes out of n."""
    if n == 0:
        return (float("nan"), float("nan"))
    p = k / n
    d = 1 + z * z / n
    c = (p + z * z / (2 * n)) / d
    h = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / d
    return (c - h, c + h)


def cohen_kappa(a, b):
    pairs = [(x, y) for x, y in zip(a, b) if x is not None and y is not None]
    n = len(pairs)
    if n == 0:
        return float("nan")
    po = sum(x == y for x, y in pairs) / n
    cats = {x for p in pairs for x in p}
    pe = sum((sum(x == c for x, _ in pairs) / n) * (sum(y == c for _, y in pairs) / n) for c in cats)
    return (po - pe) / (1 - pe) if pe < 1 else float("nan")
