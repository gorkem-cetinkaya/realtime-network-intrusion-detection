#!/bin/sh
# The whole pipeline from the outside, with the first 2,000 records of the test set.
# Needs Docker and the packages in requirements.txt. Leaves the containers running.
set -eu
cd "$(dirname "$0")/.."
rows=2000
run=test-$(date +%s) # a new one every time, so records of an earlier test don't count

fails() {
    if "$@"; then echo "This should have failed: $*"; exit 1; fi
    echo "(fails, as it should)"
}
process() {
    docker compose exec -T spark-master /opt/spark/bin/spark-submit /opt/spark-apps/processor.py --once "$@"
}

docker compose up -d --build
[ "$(docker wait kafka-init)" = 0 ]

echo "== Everything arrives, even if the model and the database start after the records were sent"
python3 producer.py --run "$run" --rows $rows --delay 0
process --run "$run" --rows $rows

echo "== If MongoDB doesn't take the records, the archive stops, and the next start still has all of them"
fails python3 db_consumer.py --once --mongo "mongodb://127.0.0.1:27017/?w=2"
fails python3 verify_mongo.py "$run" --rows $rows
python3 db_consumer.py --once
python3 verify_mongo.py "$run" --rows $rows

echo "== The same records again: the database keeps one of each, and the model's count is off"
python3 producer.py --run "$run" --rows $rows --delay 0
python3 db_consumer.py --once
python3 verify_mongo.py "$run" --rows $rows
fails process --run "$run" --rows $rows

echo "== Three records are not three rows: here row 1 is there twice and row 2 is missing"
python3 - "$run-gap" <<'END'
import json, sys
from kafka import KafkaProducer
from runs import test_rows
file, topic = test_rows(), KafkaProducer(bootstrap_servers=["127.0.0.1:9092"], acks="all")
for number in (1, 1, 3):
    record = {"run": sys.argv[1], "row": number, "csv_data": file[number - 1].split(",")}
    topic.send("network-traffic", json.dumps(record).encode()).get(timeout=30)
END
fails process --run "$run-gap" --rows 3
python3 db_consumer.py --once
fails python3 verify_mongo.py "$run-gap" --rows 3

echo "== A run that stopped early is not complete"
python3 producer.py --run "$run-short" --rows 500 --delay 0
python3 db_consumer.py --once
fails python3 verify_mongo.py "$run-short" --rows $rows
fails python3 verify_mongo.py no-such-run

echo "== Nobody claims success without Kafka or MongoDB"
fails python3 producer.py --rows 1 --broker 127.0.0.1:1
fails python3 producer.py --rows 0
fails python3 db_consumer.py --once --mongo mongodb://127.0.0.1:1/
fails python3 verify_mongo.py --mongo mongodb://127.0.0.1:1/

echo "All tests passed."
