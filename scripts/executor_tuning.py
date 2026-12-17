import argparse

from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


parser = argparse.ArgumentParser()

parser.add_argument("--cores", type=int, default=4)

args = parser.parse_args()


BASE_DIR = Path(__file__).resolve().parent.parent

DATA_FILE = BASE_DIR / "data/large/loan_applications.csv"


spark = (
    SparkSession.builder
    .appName(f"Module 7 - Executor Tuning - {args.cores} Cores")
    .master(f"local[{args.cores}]")
    .config("spark.sql.shuffle.partitions", "16")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# 1. Print Spark configuration
print("\nSpark Configuration:")

print("Master:", spark.sparkContext.master)

print(
    "Available Parallelism:",
    spark.sparkContext.defaultParallelism
)

print(
    "Shuffle Partitions:",
    spark.conf.get("spark.sql.shuffle.partitions")
)

print(
    "Driver Memory:",
    spark.sparkContext.getConf().get(
        "spark.driver.memory", "1g"
    )
)


# 2. Read and cache dataset
df = spark.read.csv(
    str(DATA_FILE),
    header=True,
    inferSchema=True
).repartition(16).cache()


print("\nTotal Records:", df.count())

print("Data Partitions:", df.rdd.getNumPartitions())


# 3. Business aggregation
result = df.groupBy(
    "loan_purpose",
    "loan_status",
    "employment_status"
).agg(
    F.count("*").alias("total_loans"),
    F.sum("loan_amount").alias("total_amount"),
    F.avg("credit_score").alias("avg_credit_score")
)


# 4. Warm-up
result.collect()


# 5. Performance benchmark
durations = []

for i in range(5):

    spark.sparkContext.setJobGroup(
        f"cores_{args.cores}_run_{i}",
        f"{args.cores} Cores - Run {i + 1}"
    )

    start = perf_counter()

    rows = result.collect()

    duration = perf_counter() - start

    durations.append(duration)

    print(f"Run {i + 1}: {duration:.4f} seconds")


average_time = sum(durations) / len(durations)


# 6. Validate records
assert sum(row.total_loans for row in rows) == df.count(), \
    "Record count mismatch!"


# 7. Print final benchmark
print("\nBenchmark Result:")

print("Cores:", args.cores)

print(f"Average Time: {average_time:.4f} seconds")

print(f"Minimum Time: {min(durations):.4f} seconds")

print(f"Maximum Time: {max(durations):.4f} seconds")

print("Validation Passed")


print("\nSpark UI: http://localhost:4040")

input("\nPress Enter to stop Spark...")


df.unpersist()

spark.stop()