#!/usr/bin/env python3
"""Hadoop Streaming reducer: label each insider-year routine / opportunistic / insufficient_history.

In:  owner_cik \t year \t month, sorted by owner_cik.
Out: owner_cik \t year \t label \t months, one line per year the insider traded, where months
     are the calendar months traded in each of Y-1, Y-2 and Y-3 (comma-separated, '-' if none).

Rule for year Y:
  Y-3 < MIN_YEAR, or no trades in any one of Y-1, Y-2, Y-3   -> insufficient_history
  traded in all three, some month m common to all three      -> routine
  traded in all three, no common month                       -> opportunistic
MIN_YEAR (first year of data) comes from the environment, e.g. -cmdenv MIN_YEAR=2021.
"""
import os
import sys

MIN_YEAR = int(os.environ.get("MIN_YEAR", "2021"))


def emit(cik, months_by_year):
    for y in sorted(months_by_year):
        prior = [months_by_year.get(y - k) for k in (1, 2, 3)]
        if y - 3 < MIN_YEAR or not all(prior):
            label, common = "insufficient_history", set()
        else:
            common = prior[0] & prior[1] & prior[2]
            label = "routine" if common else "opportunistic"
        months = ",".join(str(m) for m in sorted(common)) or "-"
        print(f"{cik}\t{y}\t{label}\t{months}")
        sys.stderr.write(f"reporter:counter:insiderwatch,{label},1\n")


def main():
    cur, months_by_year = None, {}
    for line in sys.stdin:
        cik, year, month = line.rstrip("\n").split("\t")
        if cik != cur:
            if cur is not None:
                emit(cur, months_by_year)
            cur, months_by_year = cik, {}
        months_by_year.setdefault(int(year), set()).add(int(month))
    if cur is not None:
        emit(cur, months_by_year)


if __name__ == "__main__":
    main()
