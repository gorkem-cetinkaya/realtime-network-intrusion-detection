"""Replays a labelled dataset through Kafka, one message per connection."""
import argparse
import json
import secrets
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError

from runs import row_count, test_rows

KAFKA_TOPIC = "network-traffic"


def options():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--delay", type=float, default=0.1, help="seconds between two records (default: 0.1)")
    parser.add_argument("--rows", type=row_count, help="stop after this many records (default: the whole file)")
    parser.add_argument("--run", default=f"{datetime.now(timezone.utc):%Y%m%d-%H%M%S}-{secrets.token_hex(2)}",
                        help="a name for this run (default: the time in UTC and four random digits)")
    parser.add_argument("--broker", default="127.0.0.1:9092")
    opts = parser.parse_args()
    if opts.delay < 0:
        parser.error("--delay can't be negative")
    return opts


def main():
    opts = options()
    # KDDTest+ and not KDDTrain+, whose first rows train the model
    rows = test_rows()[:opts.rows]
    producer = KafkaProducer(bootstrap_servers=[opts.broker], acks="all")

    # Handing a record over is not the same as Kafka having it, so both are counted.
    confirmed, refused = [], []
    print(f">>> Run {opts.run}: sending {len(rows)} records")
    sent = 0
    try:
        for number, row in enumerate(rows, start=1):
            message = json.dumps({"run": opts.run, "row": number, "csv_data": row.split(",")})
            producer.send(KAFKA_TOPIC, message.encode("utf-8")).add_callback(confirmed.append).add_errback(refused.append)
            sent = number
            if number % 100 == 0:
                print(f"sent {number}, confirmed {len(confirmed)}")
            time.sleep(opts.delay)
    except KeyboardInterrupt:
        print("\n>>> Stopped by user.")
    producer.flush()
    producer.close()

    print(f">>> Run {opts.run}: sent {sent}, confirmed by Kafka {len(confirmed)}, refused {len(refused)}")
    if refused:
        print(f">>> First reason: {refused[0]!r}", file=sys.stderr)
    if len(confirmed) != len(rows):
        return 1
    print(f">>> To check what was saved: python verify_mongo.py {opts.run}{f' --rows {opts.rows}' if opts.rows else ''}")
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (KafkaError, OSError) as error:
        sys.exit(f">>> ERROR: {error!r}")
