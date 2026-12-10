"""Hadoop Streaming mapper / reducer: routine vs opportunistic vs insufficient_history.

The reducer reads MIN_YEAR from the environment at import time (as with -cmdenv MIN_YEAR=...), so it is run
as a subprocess, exactly like Hadoop Streaming runs it: mapper | sort | reducer.
"""
import os
import subprocess
import sys

MR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "jobs", "mr")


def run(script, lines, min_year=None):
    env = dict(os.environ)
    if min_year is not None:
        env["MIN_YEAR"] = str(min_year)
    p = subprocess.run([sys.executable, os.path.join(MR, script)], input="".join(f"{l}\n" for l in lines),
                       capture_output=True, text=True, env=env, check=True)
    return p.stdout.splitlines(), p.stderr


def reduce_(rows, min_year=2015):
    """rows: (cik, year, month) -> {(cik, year): (label, months)}. Sorted by cik like the shuffle does."""
    lines = sorted(f"{c}\t{y}\t{m}" for c, y, m in rows)
    out, _ = run("reducer.py", lines, min_year)
    res = {}
    for line in out:
        cik, year, label, months = line.split("\t")
        res[(cik, int(year))] = (label, months)
    return res


def years(cik, months_by_year):
    return [(cik, y, m) for y, ms in months_by_year.items() for m in ms]


def test_routine_when_a_month_is_common_to_all_three_prior_years():
    r = reduce_(years("1", {2015: [3, 7], 2016: [3], 2017: [3, 11], 2018: [5]}))
    assert r[("1", 2018)] == ("routine", "3")


def test_routine_lists_every_common_month_sorted():
    r = reduce_(years("1", {2015: [6, 3], 2016: [3, 6, 9], 2017: [12, 6, 3], 2018: [1]}))
    assert r[("1", 2018)] == ("routine", "3,6")


def test_opportunistic_when_traded_all_three_years_but_no_common_month():
    r = reduce_(years("2", {2015: [1], 2016: [2], 2017: [3], 2018: [1]}))
    assert r[("2", 2018)] == ("opportunistic", "-")


def test_current_year_months_do_not_matter():
    # Only Y-1, Y-2, Y-3 decide the label; trading in a new month in Y is irrelevant.
    r = reduce_(years("1", {2015: [3], 2016: [3], 2017: [3], 2018: [11]}))
    assert r[("1", 2018)] == ("routine", "3")


def test_insufficient_history_when_a_prior_year_is_missing():
    r = reduce_(years("3", {2015: [1], 2017: [1], 2018: [1]}))
    assert r[("3", 2018)] == ("insufficient_history", "-")


def test_insufficient_history_before_min_year_plus_three():
    # 2015-2017 cannot have three prior years when the data starts in 2015.
    r = reduce_(years("1", {2015: [3], 2016: [3], 2017: [3], 2018: [3]}))
    assert [r[("1", y)][0] for y in (2015, 2016, 2017)] == ["insufficient_history"] * 3
    assert r[("1", 2018)][0] == "routine"


def test_min_year_comes_from_environment():
    rows = years("1", {2018: [3], 2019: [3], 2020: [3], 2021: [3], 2022: [3], 2023: [3], 2024: [3]})
    r15 = reduce_(rows, min_year=2015)
    r21 = reduce_(rows, min_year=2021)
    assert r15[("1", 2021)][0] == "routine"
    assert r21[("1", 2021)][0] == "insufficient_history"     # 2021 - 3 = 2018 < MIN_YEAR 2021
    assert r21[("1", 2023)][0] == "insufficient_history"
    assert r21[("1", 2024)] == ("routine", "3")               # first year with 2021-2023 behind it


def test_new_insider_with_a_single_year_is_insufficient_history():
    r = reduce_([("4", 2024, 5), ("4", 2024, 6)])
    assert r == {("4", 2024): ("insufficient_history", "-")}


def test_one_output_line_per_insider_year_and_insiders_do_not_mix():
    # Insider 5 trades in March every year; insider 6 only in 2018. 6 must not borrow 5's history.
    rows = years("5", {2015: [3], 2016: [3], 2017: [3], 2018: [3]}) + [("6", 2018, 3)]
    r = reduce_(rows)
    assert len(r) == 5
    assert r[("5", 2018)][0] == "routine"
    assert r[("6", 2018)] == ("insufficient_history", "-")


def test_duplicate_input_lines_are_harmless():
    rows = years("1", {2015: [3], 2016: [3], 2017: [3], 2018: [3]})
    assert reduce_(rows + rows) == reduce_(rows)


def test_reducer_reports_label_counters():
    lines = sorted(f"1\t{y}\t3" for y in (2015, 2016, 2017, 2018))
    _, err = run("reducer.py", lines, 2015)
    assert err.count("reporter:counter:insiderwatch,insufficient_history,1") == 3
    assert err.count("reporter:counter:insiderwatch,routine,1") == 1


def test_mapper_passes_good_lines_and_counts_bad_ones():
    out, err = run("mapper.py", ["100\t2020\t3", "bad line", "101\t2020\t13", "\t2020\t3", "102\tx\t1", " 103 \t2021\t12"])
    assert out == ["100\t2020\t3", "103\t2021\t12"]
    assert err.count("bad_input_lines") == 4


def test_mapper_sort_reducer_pipeline():
    lines = [f"9\t{y}\t{m}" for y, m in [(2018, 4), (2015, 4), (2017, 4), (2016, 4), (2016, 8)]]
    mapped, _ = run("mapper.py", lines)
    out, _ = run("reducer.py", sorted(mapped), 2015)
    assert out[-1] == "9\t2018\troutine\t4"
    assert len(out) == 4
