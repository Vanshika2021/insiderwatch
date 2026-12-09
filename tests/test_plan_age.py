"""jobs/analysis/plan_age.py: the 10b5-1 adoption-date parser (plan_dates).

The first 10 cases are the 10 random parsed examples listed in runs/phase5e.md (trade date, footnote text and
the parsed date / age reported there). plan_adopt_date is the latest adopted/modified date on or before the
trade, as in the Spark job.
"""
import datetime as dt

import pytest

pytest.importorskip("pyspark")   # plan_age imports pyspark at module level

from plan_age import plan_dates  # noqa: E402

D = dt.date


def adopt_date(text, trade):
    ok = [d for d, _ in plan_dates(text) if d <= trade]
    return max(ok) if ok else None


PHASE5E_EXAMPLES = [
    (D(2019, 9, 5), "…pursuant to a Rule 10b5-1 trading plan adopted by the reporting person on August 6, 2019.",
     D(2019, 8, 6), 30),
    (D(2017, 8, 21), "…Rule 10b5-1 trading plan adopted by the reporting person on September 10, 2015.",
     D(2015, 9, 10), 711),
    (D(2019, 12, 2), "…Rule 10b5-1 trading plan adopted on November 21, 2019.", D(2019, 11, 21), 11),
    (D(2019, 1, 29), "…Rule 10b5-1 Stock Trading Plan entered into by the Reporting Person on November 2, 2017.",
     D(2017, 11, 2), 453),
    (D(2018, 6, 12), "…Rule 10b5-1 trading plan adopted by the reporting person on May 10, 2017.", D(2017, 5, 10), 398),
    (D(2015, 2, 13), "…Sell-to-Cover Rule 10b5-1 trading plan adopted … on December 16, 2014 to pay withholding taxes "
                     "… vesting … on February 12, 2015.", D(2014, 12, 16), 59),
    (D(2024, 9, 3), "…executed pursuant to a 10b5-1 plan put in place by the Reporting Person on March 14, 2024.",
     D(2024, 3, 14), 173),
    (D(2015, 9, 1), "…Rule 10b5-1 trading plan adopted by the reporting person on March 15, 2015.", D(2015, 3, 15), 170),
    (D(2025, 3, 17), "…transactions undertaken on March 17, 2025 pursuant to a preexisting Rule 10b5-1 trading plan … "
                     "entered into on December 11, 2024.", D(2024, 12, 11), 96),
    (D(2024, 2, 9), "…undertaken on February 9, 2024 pursuant to a preexisting Rule 10b5-1 trading plan … entered into "
                    "on August 31, 2023.", D(2023, 8, 31), 162),
]


@pytest.mark.parametrize("trade,text,expected,age", PHASE5E_EXAMPLES, ids=[f"ex{i + 1}" for i in range(10)])
def test_phase5e_examples(trade, text, expected, age):
    got = adopt_date(text, trade)
    assert got == expected
    assert (trade - got).days == age
    assert all(kind == "adopted" for _, kind in plan_dates(text))


def test_sell_to_cover_vesting_and_trade_dates_are_ignored():
    text = PHASE5E_EXAMPLES[5][1]
    assert plan_dates(text) == [(D(2014, 12, 16), "adopted")]


@pytest.mark.parametrize("text,expected", [
    ("plan adopted on May 10, 2022", D(2022, 5, 10)),
    ("plan adopted on May 24,2019", D(2019, 5, 24)),            # no space after the comma (first-run fix)
    ("plan adopted on Sept. 3, 2021", D(2021, 9, 3)),
    ("plan adopted on 10 May 2022", D(2022, 5, 10)),
    ("plan adopted on the 10th day of May, 2022", D(2022, 5, 10)),
    ("plan adopted on 5/10/2022", D(2022, 5, 10)),
    ("plan adopted on 05-10-2022", D(2022, 5, 10)),
    ("plan adopted on 5/10/22", D(2022, 5, 10)),                # 2-digit year -> 20xx
    ("plan adopted on 2022-05-10", D(2022, 5, 10)),
])
def test_date_formats(text, expected):
    assert plan_dates(text) == [(expected, "adopted")]


@pytest.mark.parametrize("text,kind", [
    ("plan entered into on May 1, 2020", "adopted"),
    ("plan established on May 1, 2020", "adopted"),
    ("plan dated May 1, 2020", "adopted"),
    ("plan signed on May 1, 2020", "adopted"),
    ("plan started on May 1, 2020", "adopted"),                 # "plan started on" (first-run fix)
    ("plan, as amended on May 1, 2020", "modified"),
    ("plan, as modified on May 1, 2020", "modified"),
])
def test_keywords(text, kind):
    assert plan_dates(text) == [(D(2020, 5, 1), kind)]


@pytest.mark.parametrize("text", [
    "plan terminated on May 1, 2020",
    "plan that expires on May 1, 2020",
    "sales under the plan until May 1, 2020",
    "the plan will end on May 1, 2020",
    "the reporting person sold shares on May 1, 2020",          # no keyword at all
    "plan adopted on February 30, 2020",                        # not a real date
    "plan adopted on May 1, 1985",                              # outside 1990-2030
    "",
    None,
])
def test_dropped(text):
    assert plan_dates(text) == []


def test_last_keyword_wins_and_window_resets_at_previous_date():
    text = "Plan adopted on May 1, 2020 and amended on June 3, 2021, and will terminate on December 31, 2022."
    assert plan_dates(text) == [(D(2020, 5, 1), "adopted"), (D(2021, 6, 3), "modified")]
    # An amendment on or before the trade wins over the original adoption.
    assert adopt_date(text, D(2021, 7, 1)) == D(2021, 6, 3)
    assert adopt_date(text, D(2020, 12, 1)) == D(2020, 5, 1)


def test_keyword_more_than_100_chars_before_date_is_ignored():
    text = "plan adopted " + "x" * 120 + " on May 1, 2020"
    assert plan_dates(text) == []


def test_only_future_dates_gives_no_adoption_date():
    text = "plan adopted on May 1, 2023"
    assert plan_dates(text) == [(D(2023, 5, 1), "adopted")]
    assert adopt_date(text, D(2023, 4, 1)) is None


def test_known_miss_irrevocable_election():
    # Documented in runs/phase5e.md: "election made on" has no adoption keyword, so it is not parsed.
    assert plan_dates("pursuant to an irrevocable election made on November 21, 2024") == []
