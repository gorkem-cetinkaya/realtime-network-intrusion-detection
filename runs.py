"""What a run is made of, and what it takes for one to be complete."""
import argparse
from collections import Counter
from itertools import chain
from pathlib import Path

TEST_SET = Path(__file__).resolve().parent / "data" / "KDDTest+.txt"


def test_rows():
    return TEST_SET.read_text().splitlines()


def row_count(text):
    """For --rows. Zero or a negative number would make an empty or a shortened run look complete."""
    if not text.isdecimal() or not 1 <= int(text) <= len(test_rows()):
        raise argparse.ArgumentTypeError(f"a number from 1 to {len(test_rows())}, not {text}")
    return int(text)


def gaps(batches, expected):
    """
    Compares the row numbers that arrived, batch by batch, with 1 to expected, each of them once.
    A total alone isn't enough: with the rows 1, 1 and 3 it is right, and row 2 is missing.
    """
    times = Counter(chain.from_iterable(batches))
    known = {row: count for row, count in times.items() if row in range(1, expected + 1)}
    return {
        "missing": expected - len(known),
        "repeated": sum(known.values()) - len(known),
        "unknown": sum(times.values()) - sum(known.values()),
    }
