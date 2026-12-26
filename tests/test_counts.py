"""The counting without Kafka, Spark or MongoDB. From the repository root: python -m unittest discover tests"""
import argparse
import json
import sys
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace

from pymongo.errors import BulkWriteError

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from db_consumer import Conflict, archive
from runs import gaps, row_count


def record(row, value="tcp"):
    return {"run": "test", "row": row, "csv_data": ["0", value]}


class Topic:
    """Stands in for KafkaConsumer: some records, then nothing. Counts how often the position was saved."""

    def __init__(self, *records):
        self.waiting = [[SimpleNamespace(value=json.dumps(one).encode()) for one in records]]
        self.commits = 0

    def poll(self, timeout_ms):
        return {"partition 0": self.waiting.pop()} if self.waiting else {}

    def commit(self):
        self.commits += 1


class Collection:
    """Stands in for a collection that holds some records and answers the way MongoDB does."""

    def __init__(self, *saved, unique="_id", code=11000, unconfirmed=False):
        self.saved = {f"test/{one['row']}": {**one, "_id": f"test/{one['row']}"} for one in saved}
        self.unique, self.code, self.unconfirmed = unique, code, unconfirmed

    def insert_many(self, records, ordered):
        errors = [{"index": index, "code": self.code, "keyPattern": {self.unique: 1}}
                  for index, one in enumerate(records) if one["_id"] in self.saved]
        concern = [{"code": 64, "errmsg": "waiting for replication timed out"}] if self.unconfirmed else []
        if errors or concern:
            raise BulkWriteError({"writeErrors": errors, "writeConcernErrors": concern, "nInserted": len(records) - len(errors)})
        return SimpleNamespace(inserted_ids=[one["_id"] for one in records])

    def find(self, query):
        return [self.saved[key] for key in query["_id"]["$in"] if key in self.saved]


class Archive(unittest.TestCase):
    def run_archive(self, collection):
        """The records 1 and 2 are waiting. Returns how many were saved and how often the position moved."""
        topic = Topic(record(1), record(2))
        with redirect_stdout(StringIO()):
            try:
                return archive(topic, collection, once=True), topic.commits
            except (BulkWriteError, Conflict) as error:
                return type(error), topic.commits

    def test_moves_on_after_new_and_after_repeated_records(self):
        self.assertEqual(self.run_archive(Collection()), (2, 1))
        self.assertEqual(self.run_archive(Collection(record(1))), (1, 1))
        self.assertEqual(self.run_archive(Collection(record(1), record(2))), (0, 1))

    def test_stays_where_it_is_if_the_write_is_not_confirmed(self):
        self.assertEqual(self.run_archive(Collection(unconfirmed=True)), (BulkWriteError, 0))
        self.assertEqual(self.run_archive(Collection(record(1), unconfirmed=True)), (BulkWriteError, 0))

    def test_stays_where_it_is_if_something_else_is_wrong(self):
        self.assertEqual(self.run_archive(Collection(record(1), unique="row")), (BulkWriteError, 0))
        self.assertEqual(self.run_archive(Collection(record(1), code=121)), (BulkWriteError, 0))
        self.assertEqual(self.run_archive(Collection(record(1, value="udp"))), (Conflict, 0))


class Runs(unittest.TestCase):
    def assertGaps(self, batches, expected, missing=0, repeated=0, unknown=0):
        self.assertEqual(gaps(batches, expected), {"missing": missing, "repeated": repeated, "unknown": unknown})

    def test_every_row_once(self):
        self.assertGaps([[2, 1], [], [3]], 3)

    def test_the_right_total_can_hide_a_missing_row(self):
        self.assertGaps([[1, 1, 3]], 3, missing=1, repeated=1)
        self.assertGaps([[1, 3], [1]], 3, missing=1, repeated=1)
        self.assertGaps([[0, 1, 2]], 3, missing=1, unknown=1)
        self.assertGaps([[1, 2, 4]], 3, missing=1, unknown=1)
        self.assertGaps([[1, 2, None]], 3, missing=1, unknown=1)

    def test_nothing_arrived(self):
        self.assertGaps([], 3, missing=3)

    def test_a_number_of_rows_that_the_file_has(self):
        self.assertEqual([row_count("1"), row_count("22544")], [1, 22_544])
        for text in ("0", "-5", "22545", "all"):
            with self.assertRaises(argparse.ArgumentTypeError):
                row_count(text)


if __name__ == "__main__":
    unittest.main()
