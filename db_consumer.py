"""Saves every raw record from Kafka to MongoDB, each one once."""
import argparse
import json
import sys
import time

from kafka import KafkaConsumer
from kafka.errors import KafkaError
from pymongo import MongoClient
from pymongo.errors import BulkWriteError, PyMongoError

KAFKA_TOPIC = "network-traffic"
DB_NAME = "network_data"
COLLECTION_NAME = "raw_traffic"
ALREADY_THERE = 11000  # MongoDB's code for a value that has to be unique and exists


class Conflict(Exception):
    """Two different records claim to be the same row of the same run."""


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="stop when nothing new has arrived for 10 seconds")
    parser.add_argument("--broker", default="127.0.0.1:9092")
    parser.add_argument("--mongo", default="mongodb://127.0.0.1:27017/")
    return parser.parse_args()


def save(collection, records):
    """
    Returns how many were new. A record that arrives twice has the same _id and is kept once.
    Anything else that MongoDB doesn't confirm is an error, so that nobody moves on without the record.
    """
    try:
        return len(collection.insert_many(records, ordered=False).inserted_ids)
    except BulkWriteError as error:
        problems = error.details["writeErrors"]
        only_known = all(problem["code"] == ALREADY_THERE and problem.get("keyPattern") == {"_id": 1} for problem in problems)
        if error.details["writeConcernErrors"] or not only_known:
            raise
        again = {record["_id"]: record for record in (records[problem["index"]] for problem in problems)}
        for saved in collection.find({"_id": {"$in": list(again)}}):
            if saved != again[saved["_id"]]:
                raise Conflict(f"{saved['_id']} is already saved with other values. "
                               "The run name was used for two different files.") from None
        return error.details["nInserted"]


def archive(consumer, collection, once):
    """Moves records from Kafka to MongoDB until it is stopped, or until nothing new arrives."""
    saved, last_line = 0, 0.0
    try:
        while True:
            answer = consumer.poll(timeout_ms=10_000 if once else 1_000)
            records = [json.loads(message.value) for messages in answer.values() for message in messages]
            if not records:
                if once:
                    break
                continue
            for record in records:
                record["_id"] = f"{record['run']}/{record['row']}"
            saved += save(collection, records)
            consumer.commit()  # only now: after a crash the last records come again instead of getting lost
            if time.monotonic() - last_line > 2:
                print(f"saved so far {saved}")
                last_line = time.monotonic()
    except KeyboardInterrupt:
        print("\n>>> Stopped by user.")
    return saved


def main():
    opts = options()
    client = MongoClient(opts.mongo, serverSelectionTimeoutMS=5000)
    if not client.write_concern.acknowledged:
        sys.exit(">>> ERROR: this address asks MongoDB not to confirm writes (w=0), so nothing could be counted")
    client.admin.command("ping")  # MongoClient itself connects to nothing yet

    # The first start reads the topic from the beginning. After that the group remembers how far it came.
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=[opts.broker],
        group_id="mongodb-archive",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    print(f">>> Saving '{KAFKA_TOPIC}' to {DB_NAME}.{COLLECTION_NAME}")
    try:
        saved = archive(consumer, client[DB_NAME][COLLECTION_NAME], opts.once)
    finally:
        consumer.close()
    print(f">>> New records saved: {saved}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KafkaError, PyMongoError, Conflict) as error:
        sys.exit(f">>> ERROR: {error!r}")
