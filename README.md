# Real-time network intrusion detection

A student project that replays the NSL-KDD test set through Apache Kafka as if it were live traffic. Spark Structured Streaming marks every connection as normal or as an attack, and a separate consumer keeps the raw records in MongoDB.

**On the 22,544 labelled connections of the test set it raised 9,527 alarms, and 217 of them were wrong. 3,523 attacks got through without an alarm.** This is a result on a public dataset whose traffic goes back to a simulated network of 1998. It says nothing about a real network of today.

## How it works

1. `producer.py` reads `KDDTest+.txt` and sends one message per connection to Kafka, with the name of the run and the number of the row.
2. `processor.py` runs in Spark. It trains a logistic regression on the first 10,000 rows of `KDDTrain+.txt`, then answers what arrives from Kafka in small batches, every five seconds.
3. `db_consumer.py` saves the raw records to MongoDB, independently of the model. The model's answers are printed and not stored.

Kafka, Spark and MongoDB run in Docker. The producer, the consumer and the check run on your own computer with Python.

## Results

From a complete run on 26 December 2026. The output is in [results/2026-12-26.txt](./results/2026-12-26.txt).

| | Records | Right answers | Attacks caught | Alarms that were wrong |
|---|---:|---:|---:|---:|
| Training rows | 10,000 | 91.78% | 4,345 of 4,708 (92.29%) | 459 of 4,804 (9.55%) |
| Test set, through Kafka | 22,544 | 83.41% | 9,310 of 12,833 (72.55%) | 217 of 9,527 (2.28%) |

Accuracy alone hides the second half of the story, so the attacks are counted separately, also by whether their type is among the training rows. The test set has 37 types of attack, and 21 of them are not:

| Attacks in the test set | Caught |
|---|---:|
| 16 types that are among the training rows | 7,007 of 9,070 (77.25%) |
| 21 types that are not | 2,303 of 3,763 (61.20%) |

### Is that good?

`python compare.py` puts the result next to a rule that needs no model: raise an alarm if most training rows with the same service were attacks.

| On the test set | Right answers | Attacks caught | False alarms |
|---|---:|---:|---:|
| Always an alarm | 56.92% | 12,833 | 9,711 |
| The service alone | 75.51% | 8,357 | 1,044 |
| This model | 83.41% | 9,310 | 217 |

So the model catches 953 more attacks than the rule, with 827 fewer false alarms. No model could get everything right with these six columns: 26 inputs occur in the test set both as normal and as an attack, and whoever gives the same answer to the same input is wrong at least 272 times. That explains only a small part of the 3,740 wrong answers.

### Would another version be better?

`compare_models.py` trains eight versions of the model and asks each of them about the whole test set. They differ in how the text columns and the numbers reach the model, and in how many rows it learns from. The first line is the version above.

| Text columns | Numbers | Training rows | Right answers | Attacks caught | False alarms |
|---|---|---:|---:|---:|---:|
| **by frequency** | **as given** | **10,000** | **83.41%** | **9,310** | **217** |
| one-hot | as given | 10,000 | 77.79% | 8,787 | 962 |
| by frequency | ln(1 + x) | 10,000 | 85.20% | 9,961 | 464 |
| one-hot | ln(1 + x) | 10,000 | 78.15% | 8,874 | 966 |
| by frequency | as given | 125,973 | 83.40% | 9,308 | 217 |
| one-hot | as given | 125,973 | 77.79% | 8,782 | 955 |
| by frequency | ln(1 + x) | 125,973 | 85.30% | 9,997 | 479 |
| one-hot | ln(1 + x) | 125,973 | 77.97% | 8,827 | 960 |

* Twelve times as many training rows change next to nothing.
* One-hot encoding makes it worse: 523 attacks fewer and 745 false alarms more.
* The logarithm of the duration and the two byte counts helps most. With all training rows the model then catches 687 attacks more, and raises 262 false alarms more.

The stream still uses the first version, because none of the others raises fewer false alarms. Whether 687 attacks are worth 262 false alarms depends on what each of them costs, and this dataset can't say. All eight were compared on the test set itself, so 85.30% is no forecast for new traffic.

It takes about a minute and needs the two Spark containers:

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/compare_models.py
```

### Limits

* The model sees six of the 41 features: duration, protocol, service, flag, and the bytes sent in each direction.
* It is trained on the first 10,000 of the 125,973 rows in `KDDTrain+.txt` and tested on `KDDTest+.txt`. In the whole training file, 17 of the 37 types would still be missing.
* The two files are not free of overlap. 49 test rows are the same as one of these training rows in all 43 columns. They are counted like all others.
* Protocol, service and flag become numbers in the order of how often they occur, and a linear model reads such numbers as distances. One-hot encoding avoids that, but did worse here.
* It says "attack" or "normal", not which attack.
* Everything runs on one computer with one Kafka broker and one Spark worker. Speed and scaling were not measured.

## Run it

You need Docker with Docker Compose and Python 3.11 or newer.

```bash
git clone https://github.com/gorkem-cetinkaya/realtime-network-intrusion-detection.git
cd realtime-network-intrusion-detection
```

**1. Start the services.** The first start also builds the Spark image. The `kafka-init` container creates the topic and then stops, which is expected.

```bash
docker compose up -d
```

All ports are open on your own computer only, because none of the services asks for a password. If 8080 is taken, start with `SPARK_UI_PORT=8081 docker compose up -d`.

**2. Install the two Python packages.**

```bash
python3 -m venv venv && . venv/bin/activate && pip install -r requirements.txt
```

**3. Start the model** and wait for `Model trained. Reading the stream...`

```bash
docker compose exec spark-master /opt/spark/bin/spark-submit /opt/spark-apps/processor.py
```

**4. Start the archive** in a second terminal.

```bash
. venv/bin/activate && python db_consumer.py
```

**5. Send the test set** in a third terminal. With the default delay of 0.1 seconds between two records this takes about 38 minutes, like this about two:

```bash
. venv/bin/activate && python producer.py --delay 0.004
```

**6. Compare the counts.** The producer gives every run a name of its own. It ends with how many records Kafka confirmed and with the command for this step, for example:

```bash
. venv/bin/activate && python verify_mongo.py 20261226-003000-7f3a
```

The command compares every row in the database with the file, and fails if one is missing, different or there twice. The model prints how many records it has answered.

### Starting later, starting again

The model and the archive can also start after the records were sent. The model reads the topic from the beginning every time. The archive does so only the first time and then goes on where it stopped, so it doesn't fetch old records again if you empty the database.

The archive moves on only after MongoDB has confirmed a write. It stops with an error if that doesn't happen, or if a run name was used for two different files.

`docker compose stop` stops the services and keeps the records. After `docker compose down` the next start begins empty, but Docker keeps the old volumes on the disk. `docker compose down -v` deletes them too.

## Tests

`python -m unittest discover tests` takes a moment and needs no service. It tests what counts as a complete run, and that the archive stays where it is if a write isn't confirmed.

`sh tests/pipeline.sh` sends the first 2,000 records through the real services and checks all three counts. It also starts the model and the archive after the records were sent, sends the same records twice, leaves a row out, stops a run early, and takes Kafka and MongoDB away. GitHub runs both on every push.

## Files

| | |
|---|---|
| `producer.py`, `processor.py`, `db_consumer.py`, `verify_mongo.py` | The four steps above |
| `runs.py` | What a complete run is, used by all but the archive |
| `compare.py` | The model next to a simple rule, and the limit of its six columns |
| `compare_models.py` | Eight versions of the model on the same test set |
| `docker-compose.yml`, `spark/` | Zookeeper, Kafka, a Spark master and worker, MongoDB |
| `data/` | The two NSL-KDD files and [where they come from](./data/README.md) |
| `results/` | The output of a complete run and of the eight versions |
| `realtime-network-intrusion-detection.pdf` | The course report from autumn 2025, about the first version |

## License

The code is available under the [MIT License](./LICENSE). The files in `data/` are not part of it: NSL-KDD belongs to its authors and may be redistributed if the dataset and its paper are cited, see [data/README.md](./data/README.md).
