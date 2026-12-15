"""jobs/llm (Phase 10): EDGAR index parsing, HTML to text, input building, sampling, label validation, the
hand-label reader, item-code expectations and the small stats. Standard library only: no Spark, no network."""
import io
import json
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "jobs", "llm"))

import fetch_8k_text  # noqa: E402
import llm_lib  # noqa: E402
import sample_8ks  # noqa: E402

INDEX = """<html><body>
<table class="tableFile" summary="Document Format Files">
<tr><th>Seq</th><th>Description</th><th>Document</th><th>Type</th><th>Size</th></tr>
<tr><td>1</td><td>8-K</td><td><a href="/ix?doc=/Archives/edgar/data/320193/000032019324000081/aapl-20240502.htm">aapl-20240502.htm</a></td><td>8-K</td><td>40 KB</td></tr>
<tr><td>2</td><td>EX-99.1</td><td><a href="/Archives/edgar/data/320193/000032019324000081/a8-kex991q2202403302024.htm">a8-kex991.htm</a></td><td>EX-99.1</td><td>130 KB</td></tr>
<tr><td>&nbsp;</td><td>Complete submission text file</td><td><a href="/Archives/edgar/data/320193/000032019324000081/0000320193-24-000081.txt">0000320193-24-000081.txt</a></td><td>&nbsp;</td><td>2 MB</td></tr>
</table>
<table class="tableFile" summary="Data Files">
<tr><td>3</td><td>XBRL</td><td><a href="/Archives/x.xsd">x.xsd</a></td><td>EX-101.SCH</td><td>3 KB</td></tr>
</table></body></html>"""

MAIN_HTML = """<html><head><title>8-K</title><style>p{color:red}</style></head><body>
<div style="display:none"><ix:header><ix:hidden>dei:EntityCentralIndexKey 0000320193</ix:hidden></ix:header></div>
<p>UNITED STATES SECURITIES AND EXCHANGE COMMISSION</p><p>FORM 8-K</p>
<p>Check the appropriate box below&#160;if the Form 8-K filing is intended to simultaneously satisfy ...</p>
<p><b>Item&#160;2.02 Results of Operations and Financial Condition.</b></p>
<p>On May&nbsp;2, 2024, Apple Inc. issued a press release regarding its financial results &amp; outlook.</p>
<table><tr><td>Revenue</td><td>$90.8</td></tr></table>
<p>Item 9.01 Financial Statements and Exhibits.</p>
<p>SIGNATURE</p><p>Pursuant to the requirements of the Securities Exchange Act of 1934 ...</p>
</body></html>"""


def test_parse_index_main_and_ex991():
    main, ex = llm_lib.parse_index(INDEX)
    assert main == "https://www.sec.gov/Archives/edgar/data/320193/000032019324000081/aapl-20240502.htm"
    assert ex.endswith("/a8-kex991q2202403302024.htm")


def test_parse_index_falls_back_to_other_ex99_and_handles_missing():
    idx = INDEX.replace("<td>EX-99.1</td><td>130", "<td>EX-99.2</td><td>130")
    assert llm_lib.parse_index(idx)[1].endswith("a8-kex991q2202403302024.htm")
    assert llm_lib.parse_index("<html>nothing</html>") == (None, None)


def test_index_url():
    assert (llm_lib.index_url("0000320193", "0000320193-24-000081")
            == "https://www.sec.gov/Archives/edgar/data/320193/000032019324000081/0000320193-24-000081-index.htm")


def test_html_to_text_strips_markup_and_hidden_xbrl():
    t = llm_lib.html_to_text(MAIN_HTML)
    assert "dei:EntityCentralIndexKey" not in t and "color:red" not in t and "<p>" not in t
    assert "financial results & outlook" in t
    assert "Item 2.02 Results" in t  # &#160; became a plain space
    assert "\n\n\n" not in t


def test_html_to_text_plain_text_document():
    assert llm_lib.html_to_text("Item 8.01   Other Events.\r\n\r\n\r\n\r\nWe   did a thing.") == \
        "Item 8.01 Other Events.\n\nWe did a thing."


def test_main_body_drops_cover_and_signature():
    body = llm_lib.main_body(llm_lib.html_to_text(MAIN_HTML))
    assert body.startswith("Item 2.02")
    assert "Check the appropriate box" not in body
    assert "Pursuant to the requirements" not in body


def test_build_input_truncates_each_part():
    main = "Item 2.02 Results.\n" + "Revenue grew. " * 1000
    ex = "Press release. " * 1000
    t = llm_lib.build_input(main, ex, max_main=500, max_ex=800)
    a, b = t.split("=== EX-99.1 press release ===")
    assert len(a) < 600 and len(b) < 900 and "[...]" in a and "[...]" in b
    only = llm_lib.build_input(main, "", max_main=500, max_ex=800)  # no exhibit: the 8-K gets both budgets
    assert "EX-99.1" not in only and 1000 < len(only) < 1400


@pytest.mark.parametrize("items,bucket", [
    ("2.02,9.01", "earnings_2.02"), ("1.01,2.02", "earnings_2.02"), ("1.01,2.03,9.01", "agreement_1.01"),
    ("5.02", "exec_5.02"), ("8.01,9.01", "other_8.01"), ("7.01,8.01", "other_8.01"), ("7.01,9.01", "rest"),
    ("5.07", "rest"), ("8.01,3.02", "rest"), (None, "rest")])
def test_bucket(items, bucket):
    assert llm_lib.bucket(items) == bucket


def test_expected_event_types():
    assert llm_lib.expected_event_types("2.02,9.01") == {"earnings"}
    assert llm_lib.expected_event_types("1.01,2.03") == {"M&A/agreement", "financing"}
    assert llm_lib.expected_event_types("8.01,9.01") == set()


def test_stratified_sample_is_reproducible_and_spread():
    rows = []
    for y in range(2015, 2026):
        for i in range(30):
            for items in ("2.02", "1.01", "5.02", "8.01", "5.07"):
                rows.append({"form": "8-K", "items": items, "filing_date": f"{y}-03-01", "ar_5": "0.01",
                             "accession_number": f"{items}-{y}-{i:03d}", "cik": "1"})
    rows.append({"form": "8-K/A", "items": "2.02", "filing_date": "2020-01-01", "ar_5": "0.1",
                 "accession_number": "amend", "cik": "1"})
    rows.append({"form": "8-K", "items": "2.02", "filing_date": "2020-01-01", "ar_5": "",
                 "accession_number": "noret", "cik": "1"})
    el = sample_8ks.eligible(rows, 2015, 2025)
    assert {"amend", "noret"}.isdisjoint(r["accession_number"] for r in el)
    s1 = sample_8ks.stratified(el, 22, seed=1)
    s2 = sample_8ks.stratified(list(reversed(el)), 22, seed=1)  # input order does not matter
    assert [r["accession_number"] for r in s1] == [r["accession_number"] for r in s2]
    assert len(s1) == 5 * 22
    earn = [r for r in s1 if r["bucket"] == "earnings_2.02"]
    assert {r["year"] for r in earn} == set(range(2015, 2026))  # 2 per year
    assert [r["accession_number"] for r in sample_8ks.stratified(el, 22, seed=2)] != \
        [r["accession_number"] for r in s1]


def test_stratified_sample_fills_short_years():
    rows = [{"form": "8-K", "items": "5.02", "filing_date": "2016-01-01", "ar_5": "0", "accession_number": f"a{i}",
             "cik": "1"} for i in range(3)]
    rows += [{"form": "8-K", "items": "5.02", "filing_date": "2017-01-01", "ar_5": "0", "accession_number": f"b{i}",
              "cik": "1"} for i in range(20)]
    s = sample_8ks.stratified(sample_8ks.eligible(rows, 2015, 2025), 10, seed=0)
    assert len(s) == 10 and sum(r["year"] == 2016 for r in s) == 3


def test_validate_label_accepts_and_normalises():
    out = llm_lib.validate_label('```json\n{"event_type": "Earnings", "sentiment": "Positive", "material": true, '
                                 '"summary": "  Q2   results beat. "}\n```')
    assert out == {"event_type": "earnings", "sentiment": "positive", "material": "yes",
                   "summary": "Q2 results beat."}
    assert llm_lib.validate_label({"event_type": "M&A", "sentiment": "neutral", "material": "No",
                                   "summary": "x"})["event_type"] == "M&A/agreement"


@pytest.mark.parametrize("bad", [
    "not json", "[1, 2]", '{"event_type": "earnings"}',
    '{"event_type": "weather", "sentiment": "neutral", "material": "no", "summary": "x"}',
    '{"event_type": "other", "sentiment": "bullish", "material": "no", "summary": "x"}',
    '{"event_type": "other", "sentiment": "neutral", "material": "maybe", "summary": "x"}',
    '{"event_type": "other", "sentiment": "neutral", "material": "no", "summary": "  "}'])
def test_validate_label_rejects(bad):
    with pytest.raises(ValueError):
        llm_lib.validate_label(bad)


def test_schema_enums_match_allowed_values():
    p = llm_lib.RESPONSE_SCHEMA["properties"]
    assert p["event_type"]["enum"] == llm_lib.EVENT_TYPES
    assert p["sentiment"]["enum"] == llm_lib.SENTIMENTS and p["material"]["enum"] == llm_lib.MATERIAL


def test_normalise_hand():
    assert llm_lib.normalise_hand("event_type", " exec change ") == "exec change"
    assert llm_lib.normalise_hand("sentiment", "Neg") == "negative"
    assert llm_lib.normalise_hand("material", "Y") == "yes"
    assert llm_lib.normalise_hand("material", "") is None
    with pytest.raises(ValueError):
        llm_lib.normalise_hand("event_type", "earnigns")


def test_prompt_file_and_render():
    tmpl, sha = llm_lib.load_prompt()
    assert len(sha) == 12 and all(e in tmpl for e in llm_lib.EVENT_TYPES)
    p = llm_lib.render_prompt(tmpl, "Apple Inc.", "2024-05-02", "TEXT {company} BODY")
    assert "Company: Apple Inc." in p and "TEXT {company} BODY" in p  # filing text is inserted last, untouched


def test_stats():
    lo, hi = llm_lib.wilson(80, 100)
    assert 0.70 < lo < 0.72 and 0.86 < hi < 0.88
    assert llm_lib.cohen_kappa(list("aabb"), list("aabb")) == 1.0
    assert abs(llm_lib.cohen_kappa(list("aabb"), list("abab"))) < 1e-9


class _Resp(io.BytesIO):
    headers = {}

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


def test_fetcher_caches_and_sends_user_agent(tmp_path):
    seen = []

    def opener(req, timeout):
        seen.append((req.full_url, req.headers.get("User-agent")))
        return _Resp(b"<html>hello</html>")

    f = fetch_8k_text.Fetcher("NYU test me@nyu.edu", str(tmp_path), max_rps=1000, opener=opener)
    assert f.get("https://www.sec.gov/x", "acc-1", "index.htm") == "<html>hello</html>"
    assert f.get("https://www.sec.gov/x", "acc-1", "index.htm") == "<html>hello</html>"
    assert len(seen) == 1 and seen[0][1] == "NYU test me@nyu.edu" and f.cache_hits == 1
    with pytest.raises(SystemExit):
        fetch_8k_text.Fetcher("no email here", str(tmp_path))


def test_fetch_one_end_to_end(tmp_path):
    pages = {"-index.htm": INDEX, "aapl-20240502.htm": MAIN_HTML,
             "a8-kex991q2202403302024.htm": "<html><p>Apple reports second quarter results</p></html>"}

    def opener(req, timeout):
        for k, v in pages.items():
            if req.full_url.endswith(k):
                return _Resp(v.encode())
        raise AssertionError(req.full_url)

    f = fetch_8k_text.Fetcher("NYU test me@nyu.edu", str(tmp_path), max_rps=1000, opener=opener)
    rec = fetch_8k_text.fetch_one(f, {"cik": "320193", "accession_number": "0000320193-24-000081"}, 4000, 6000)
    assert rec["status"] == "ok"
    assert rec["text"].startswith("=== 8-K ===\nItem 2.02")
    assert "Apple reports second quarter results" in rec["text"]
    json.dumps(rec)  # serialisable
