"""
Trains eight versions of the model in processor.py and asks each of them about the whole test set. They differ in
how the text columns and the numbers reach the model, and in how many rows it learns from. The first version is the
one the stream uses. The files are read directly, so this needs Spark but not Kafka.
"""
from itertools import product

from pyspark.sql import SparkSession
from pyspark.sql.functions import log1p

from processor import TRAINING_ROWS, classifier, outcome_columns, share, table, training_rows
from runs import test_rows

LINE = "{:<16} {:<10} {:>13}   {:<26} {:>14} {:>13}"


def logarithms(data):
    """Most connections send a few hundred bytes and some send millions. ln(1 + x) brings them closer together."""
    return data.withColumns({name: log1p(name) for name in ("duration", "src_bytes", "dst_bytes")})


def main():
    spark = SparkSession.builder.appName("CompareModels").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    test = table(spark, test_rows()).persist()

    print(LINE.format("Text columns", "Numbers", "Training rows", "Right answers", "Attacks caught", "False alarms"))
    for rows in (TRAINING_ROWS, None):
        training = table(spark, training_rows(rows)).persist()
        for logarithm, one_hot in product((False, True), repeat=2):
            prepare = logarithms if logarithm else lambda data: data
            model = classifier(one_hot).fit(prepare(training))
            found = model.transform(prepare(test)).agg(*outcome_columns([])).first()
            print(LINE.format(
                "one-hot" if one_hot else "by frequency", "ln(1 + x)" if logarithm else "as given", f"{training.count():,}",
                share(found.caught + found.passed, test.count()), f"{found.caught:,}", f"{found.false_alarms:,}"), flush=True)
        training.unpersist()


if __name__ == "__main__":
    main()
