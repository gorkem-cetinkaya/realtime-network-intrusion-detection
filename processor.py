"""Trains a model on part of KDDTrain+, then marks every connection that arrives through Kafka."""
import argparse
import sys
from collections import Counter, defaultdict
from itertools import islice

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, from_json, split, when
from pyspark.sql.types import ArrayType, IntegerType, StringType, StructType

from runs import gaps, row_count, test_rows

KAFKA_TOPIC = "network-traffic"
KAFKA_BROKER = "kafka:9093"
DATA_PATH = "/opt/spark-apps/data/KDDTrain+.txt"
TRAINING_ROWS = 10_000  # from the top of the file. More of them change next to nothing, see compare_models.py
TEXT_COLUMNS = ["protocol_type", "service", "flag"]

# Outcomes by run and batch. Spark may repeat a batch after a failure,
# and then the second count replaces the first instead of being added to it.
OUTCOMES = defaultdict(dict)
# The row numbers of the run given with --run, batch by batch as well. Without --run nothing is kept,
# so a stream without an end doesn't fill the memory.
ROWS = {}


def features(columns):
    """Six of the 41 features and the label."""
    return [
        columns[0].cast("float").alias("duration"),
        columns[1].alias("protocol_type"),
        columns[2].alias("service"),
        columns[3].alias("flag"),
        columns[4].cast("float").alias("src_bytes"),
        columns[5].cast("float").alias("dst_bytes"),
        columns[41].alias("label_raw"),
        when(columns[41] == "normal", 0.0).otherwise(1.0).alias("label"),
    ]


def training_rows(rows=TRAINING_ROWS):
    """The first lines of the file, or all of them with None. Spark's limit() promises a number of rows but not which ones."""
    with open(DATA_PATH) as file:
        return [line.rstrip("\n") for line in islice(file, rows)]


def table(spark, lines):
    """Lines of an NSL-KDD file as features and label."""
    cells = spark.createDataFrame([(line,) for line in lines], ["line"]).select(split("line", ",").alias("cols"))
    return cells.select(*features(col("cols")))


def classifier(one_hot=False):
    """
    The indexer numbers the categories by how often they occur, and the model reads those numbers as distances.
    One-hot encoding avoids that, but did worse here, see compare_models.py.
    """
    encoders = [StringIndexer(inputCols=TEXT_COLUMNS, outputCols=[f"{name}_ind" for name in TEXT_COLUMNS],
                              handleInvalid="keep")]
    if one_hot:
        encoders.append(OneHotEncoder(inputCols=encoders[0].getOutputCols(),
                                      outputCols=[f"{name}_vec" for name in TEXT_COLUMNS]))
    return Pipeline(stages=[
        *encoders,
        VectorAssembler(inputCols=["duration", *encoders[-1].getOutputCols(), "src_bytes", "dst_bytes"],
                        outputCol="features"),
        LogisticRegression(featuresCol="features", labelCol="label", maxIter=10),
    ])


def outcome_columns(known_attacks):
    """
    The possible outcomes of a prediction. Accuracy alone would hide how many attacks get through.
    An attack is new if its type is not among the training rows.
    """
    attack, alarm, new = col("label") == 1.0, col("prediction") == 1.0, ~col("label_raw").isin(known_attacks)
    return [
        count(when(attack & alarm, 1)).alias("caught"),
        count(when(attack & ~alarm, 1)).alias("missed"),
        count(when(~attack & alarm, 1)).alias("false_alarms"),
        count(when(~attack & ~alarm, 1)).alias("passed"),
        count(when(attack & new & alarm, 1)).alias("new_caught"),
        count(when(attack & new & ~alarm, 1)).alias("new_missed"),
    ]


def share(part, whole):
    return f"{part} of {whole} ({100 * part / whole:.2f}%)" if whole else "none"


def report(title, outcomes):
    caught, missed, false_alarms, passed = (outcomes[name] for name in ("caught", "missed", "false_alarms", "passed"))
    new_caught, new_attacks = outcomes["new_caught"], outcomes["new_caught"] + outcomes["new_missed"]
    print(f"\n{title}")
    print(f"  RIGHT ANSWERS         : {share(caught + passed, caught + missed + false_alarms + passed)}")
    print(f"  ATTACKS CAUGHT        : {share(caught, caught + missed)}")
    print(f"    types in training   : {share(caught - new_caught, caught + missed - new_attacks)}")
    print(f"    types not in it     : {share(new_caught, new_attacks)}")
    print(f"  WRONG ALARMS          : {share(false_alarms, caught + false_alarms)}", flush=True)


def total(run):
    return sum(OUTCOMES[run].values(), Counter())


def records(outcomes):
    return sum(outcomes[name] for name in ("caught", "missed", "false_alarms", "passed"))


def process_batch(known_attacks, checked_run):
    def process(batch, batch_id):
        batch.persist()
        if checked_run:
            ROWS[batch_id] = [found.row for found in batch.filter(col("run") == checked_run).select("row").collect()]
        rows = batch.groupBy("run").agg(*outcome_columns(known_attacks)).collect()
        for row in rows:
            outcomes = row.asDict()
            run = outcomes.pop("run")
            OUTCOMES[run][batch_id] = Counter(outcomes)
            right = share(outcomes["caught"] + outcomes["passed"], records(outcomes))
            report(f"Batch {batch_id}, run {run}: {right} right, {records(total(run))} records so far", total(run))
        if rows:
            batch.select("row", "protocol_type", "service", "label_raw", "prediction").show(5, truncate=False)
        else:
            print(f"\nBatch {batch_id} is empty.", flush=True)
        batch.unpersist()
    return process


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="process what is in Kafka now, then stop")
    parser.add_argument("--run", help="with --once: fail unless every row of this run arrived exactly once")
    parser.add_argument("--rows", type=row_count, help="how many records the run sent (default: the whole test set)")
    opts = parser.parse_args()
    if opts.run and not opts.once:
        parser.error("--run needs --once, a stream without an end is never complete")

    spark = SparkSession.builder.appName("NetworkIntrusionDetection").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    # Phase 1: train on the first rows of the file.
    training = table(spark, training_rows()).persist()
    known_attacks = [row.label_raw for row in training.filter("label = 1.0").select("label_raw").distinct().collect()]
    model = classifier().fit(training)
    report(f"Training: {training.count()} records with {len(known_attacks)} types of attack",
           model.transform(training).agg(*outcome_columns(known_attacks)).first().asDict())
    training.unpersist()

    # Phase 2: the stream. From the beginning of the topic, so records sent before this moment count too.
    schema = StructType().add("run", StringType()).add("row", IntegerType()).add("csv_data", ArrayType(StringType()))
    stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BROKER)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
        .select(from_json(col("value").cast("string"), schema).alias("message"))
        .select("message.run", "message.row", *features(col("message.csv_data")))
    )
    writer = model.transform(stream).writeStream.foreachBatch(process_batch(known_attacks, opts.run))
    writer = writer.trigger(availableNow=True) if opts.once else writer.trigger(processingTime="5 seconds")
    print("\n>>> Model trained. Reading the stream...", flush=True)
    writer.start().awaitTermination()

    if opts.run:
        expected = opts.rows or len(test_rows())
        found = gaps(ROWS.values(), expected)
        print(f"\n>>> Run {opts.run}: the model answered {expected - found['missing']} of {expected} rows, "
              f"{found['repeated']} twice, {found['unknown']} that don't belong to it")
        return 1 if any(found.values()) else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
