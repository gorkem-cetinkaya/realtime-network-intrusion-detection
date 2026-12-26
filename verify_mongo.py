"""Counts what is in MongoDB run by run, and compares one run with the file it came from."""
import argparse
import sys

from pymongo import MongoClient
from pymongo.errors import PyMongoError

from runs import gaps, row_count, test_rows

DB_NAME = "network_data"
COLLECTION_NAME = "raw_traffic"


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", nargs="?", help="the run that has to be complete (default: only show all runs)")
    parser.add_argument("--rows", type=row_count, help="how many records the run sent (default: the whole test set)")
    parser.add_argument("--mongo", default="mongodb://127.0.0.1:27017/")
    return parser.parse_args()


def main():
    opts = options()
    collection = MongoClient(opts.mongo, serverSelectionTimeoutMS=5000)[DB_NAME][COLLECTION_NAME]
    runs = list(collection.aggregate([
        {"$group": {"_id": "$run", "records": {"$sum": 1}, "first": {"$min": "$row"}, "last": {"$max": "$row"}}},
        {"$sort": {"_id": 1}},
    ]))
    print(f"{'run':<28}{'records':>10}{'first row':>12}{'last row':>12}")
    for run in runs:
        print(f"{str(run['_id']):<28}{run['records']:>10}{run['first'] or 0:>12}{run['last'] or 0:>12}")
    if not runs:
        print("Nothing is saved yet.")
    if not opts.run:
        return 0

    file = test_rows()[:opts.rows]
    saved = {}
    numbers = []
    for record in collection.find({"run": opts.run}):
        numbers.append(record["row"])
        saved[record["row"]] = record["csv_data"]
    found = gaps([numbers], len(file))
    different = sum(saved[number] != row.split(",") for number, row in enumerate(file, start=1) if number in saved)
    print(f">>> Run {opts.run}: {len(file) - found['missing']} of {len(file)} rows are saved, "
          f"{found['repeated']} twice, {found['unknown']} that don't belong to it, {different} not as in the file")
    return 1 if any(found.values()) or different else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (PyMongoError, OSError) as error:
        sys.exit(f">>> ERROR: {error!r}")
