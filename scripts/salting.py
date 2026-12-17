from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parent.parent
DATA_FILE = BASE_DIR / "data/skewed/loan_applications.csv"

NUM_PARTITIONS = 8
SALT_BUCKETS = 16


spark = (
    SparkSession.builder
    .appName("Module 7 - Salting")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", NUM_PARTITIONS)
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.csv(
    str(DATA_FILE),
    header=True,
    inferSchema=True
).select(
    "applicant_id",
    "loan_purpose",
    "loan_amount"
).cache()

print("Total records:", df.count())


# Helper: Check partition distribution
def check_partitions(dataframe):

    (
        dataframe
        .withColumn("partition_id", F.spark_partition_id())
        .groupBy("partition_id")
        .count()
        .orderBy("partition_id")
        .show()
    )


# 1. Without Salting
normal_df = df.repartition(
    NUM_PARTITIONS,
    "loan_purpose"
)

normal_result = normal_df.groupBy("loan_purpose").agg(
    F.count("*").alias("total_loans"),
    F.sum("loan_amount").alias("total_loan_amount")
)


# 2. Add salt only to hot key
salted_df = df.withColumn(
    "salt",
    F.when(
        F.col("loan_purpose") == "Personal",
        F.pmod(
            F.xxhash64("applicant_id"),
            F.lit(SALT_BUCKETS)
        )
    ).otherwise(F.lit(0))
)

salted_df = salted_df.repartition(
    NUM_PARTITIONS,
    "loan_purpose",
    "salt"
)


# 3. First aggregation using salted keys
partial_result = salted_df.groupBy(
    "loan_purpose",
    "salt"
).agg(
    F.count("*").alias("partial_count"),
    F.sum("loan_amount").alias("partial_amount")
)


# 4. Final aggregation without salt
salted_result = partial_result.groupBy(
    "loan_purpose"
).agg(
    F.sum("partial_count").alias("total_loans"),
    F.sum("partial_amount").alias("total_loan_amount")
)


normal_result.collect()
salted_result.collect()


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


# 7. Compare performance
print("\nPerformance Comparison:")

normal_rows, normal_time = benchmark(
    normal_result,
    "Without Salting"
)

salted_rows, salted_time = benchmark(
    salted_result,
    "With Salting"
)


# 8. Compare partition distribution
print("\nBefore Salting:")

check_partitions(normal_df)

print("\nAfter Salting:")

check_partitions(salted_df)


normal_values = sorted(
    normal_rows,
    key=lambda row: row.loan_purpose
)

salted_values = sorted(
    salted_rows,
    key=lambda row: row.loan_purpose
)

assert normal_values == salted_values, "Results mismatch!"

print("\nValidation Passed: Both results are identical")


improvement = (
    (normal_time - salted_time) / normal_time
) * 100

print(f"\nPerformance Improvement: {improvement:.2f}%")


print("\nWithout Salting Execution Plan:")

normal_result.explain()

print("\nWith Salting Execution Plan:")

salted_result.explain()


print("\nSpark UI: http://localhost:4040")

input("\nPress Enter to stop Spark...")

df.unpersist()

spark.stop()