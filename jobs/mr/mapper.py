#!/usr/bin/env python3
"""Hadoop Streaming mapper: routine vs opportunistic insiders.

In:  owner_cik \t year \t month   (from jobs/export_mr_input.py)
Out: owner_cik \t year \t month   keyed by owner_cik, so one reducer sees all of an insider's months.
Malformed lines are skipped and counted in the 'insiderwatch' Hadoop counter group.
"""
import sys


def main():
    for line in sys.stdin:
        parts = line.rstrip("\n").split("\t")
        try:
            cik, year, month = parts[0].strip(), int(parts[1]), int(parts[2])
            if not cik or not 1 <= month <= 12:
                raise ValueError
        except (IndexError, ValueError):
            sys.stderr.write("reporter:counter:insiderwatch,bad_input_lines,1\n")
            continue
        print(f"{cik}\t{year}\t{month}")


if __name__ == "__main__":
    main()
