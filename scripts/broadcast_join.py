from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parent.parent

LOAN_FILE = BASE_DIR / "data/large/loan_applications.csv"

REFERENCE_FILE = BASE_DIR / "data/loan_purpose_reference.csv"


spark = (
    SparkSession.builder
    .appName("Module 7 - Broadcast Join")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.sql.autoBroadcastJoinThreshold", "-1")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


loans = spark.read.csv(
    str(LOAN_FILE),
    header=True,
    inferSchema=True
).cache()

reference = spark.read.csv(
    str(REFERENCE_FILE),
    header=True,
    inferSchema=True
).cache()


loan_count = loans.count()
reference_count = reference.count()

print("\nLoan records:", loan_count)
print("Reference records:", reference_count)

print("\nReference Table:")
reference.show()


normal_join = loans.hint("merge").join(
    reference,
    on="loan_purpose",
    how="inner"
)


broadcast_join = loans.join(
    F.broadcast(reference),
    on="loan_purpose",
    how="inner"
)


def prepare_result(dataframe):

    return dataframe.groupBy(
        "loan_purpose",
        "purpose_category",
        "risk_level"
    ).agg(
        F.count("*").alias("total_loans"),
        F.sum("loan_amount").alias("total_amount")
    )


normal_result = prepare_result(normal_join)

broadcast_result = prepare_result(broadcast_join)


normal_result.collect()
broadcast_result.collect()


def benchmark(dataframe, label):

    durations = []

    for i in range(3):

        spark.sparkContext.setJobGroup(
            f"{label}_{i}",
            f"{label} - Run {i + 1}"
        )

        start = perf_counter()

        rows = dataframe.collect()

        duration = perf_counter() - start

        durations.append(duration)

    average = sum(durations) / len(durations)

    print(f"{label}: {average:.4f} seconds")

    return rows, average


print("\nPerformance Comparison:")

normal_rows, normal_time = benchmark(
    normal_result,
    "Sort Merge Join"
)

broadcast_rows, broadcast_time = benchmark(
    broadcast_result,
    "Broadcast Join"
)


assert sorted(normal_rows) == sorted(broadcast_rows), \
    "Join results mismatch!"

assert sum(row.total_loans for row in broadcast_rows) == loan_count, \
    "Joined record count mismatch!"

print("\nValidation Passed: Both results are identical")


improvement = (
    (normal_time - broadcast_time) / normal_time
) * 100

print(f"\nPerformance Improvement: {improvement:.2f}%")


print("\nNormal Join Execution Plan:")

normal_join.explain()

print("\nBroadcast Join Execution Plan:")

broadcast_join.explain()


print("\nFinal Joined Aggregation:")

broadcast_result.show()


print("\nSpark UI: http://localhost:4040")

input("\nPress Enter to stop Spark...")

loans.unpersist()
reference.unpersist()

spark.stop()