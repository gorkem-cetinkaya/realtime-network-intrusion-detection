"""Two things to hold the model's numbers against: what a simple rule reaches, and what no model could."""
from collections import Counter, defaultdict

from runs import TEST_SET, test_rows

TRAINING_ROWS = 10_000  # as in processor.py
FEATURES = 6            # the first six columns, as in processor.py
LABEL = 41


def share(part, whole):
    return f"{part:,} of {whole:,} ({100 * part / whole:.2f}%)"


def report(name, test, alarm):
    outcomes = Counter((row[LABEL] != "normal", alarm(row)) for row in test)
    attacks = outcomes[True, True] + outcomes[True, False]
    print(f"\n{name}")
    print(f"  RIGHT ANSWERS  : {share(outcomes[True, True] + outcomes[False, False], len(test))}")
    print(f"  ATTACKS CAUGHT : {share(outcomes[True, True], attacks)}")
    print(f"  WRONG ALARMS   : {outcomes[False, True]:,}")


def main():
    with (TEST_SET.parent / "KDDTrain+.txt").open() as file:
        training = [line.rstrip("\n").split(",") for line, _ in zip(file, range(TRAINING_ROWS))]
    test = [row.split(",") for row in test_rows()]

    # How often each service was normal and how often an attack, in the training rows
    services = defaultdict(Counter)
    for row in training:
        services[row[2]][row[LABEL] != "normal"] += 1
    report("Always an alarm", test, lambda row: True)
    report("An alarm if most training rows with this service were attacks", test,
           lambda row: services[row[2]][True] > services[row[2]][False])

    # The same input always gets the same answer. If it occurs with both labels, one of them is answered wrong.
    inputs = defaultdict(Counter)
    for row in test:
        inputs[tuple(row[:FEATURES])][row[LABEL] != "normal"] += 1
    both = [labels for labels in inputs.values() if len(labels) == 2]
    unavoidable = sum(min(labels.values()) for labels in both)
    print(f"\nWith these {FEATURES} columns the test set has {len(inputs):,} different inputs, "
          f"and {len(both)} of them occur both as normal and as an attack.")
    print(f"  WRONG AT LEAST : {share(unavoidable, len(test))}")

    seen = {tuple(row) for row in training}
    print(f"\n{sum(tuple(row) in seen for row in test)} rows of the test set are, in all {len(test[0])} columns, "
          "the same as one of the training rows.")


if __name__ == "__main__":
    main()
