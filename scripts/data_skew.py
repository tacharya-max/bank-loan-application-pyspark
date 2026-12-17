from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parent.parent

DATA_FILE = BASE_DIR / "data/skewed/loan_applications.csv"


spark = (
    SparkSession.builder
    .appName("Module 7 - Data Skew")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.csv(
    str(DATA_FILE),
    header=True,
    inferSchema=True
)

total_records = df.count()

print("\nTotal records:", total_records)


print("\nLoan Purpose Distribution:")

df.groupBy("loan_purpose").agg(
    F.count("*").alias("total_records")
).withColumn(
    "percentage",
    F.round(
        F.col("total_records") / total_records * 100,
        2
    )
).orderBy(
    F.desc("total_records")
).show()


skewed_df = df.repartition(8, "loan_purpose")

print("\nPartition Distribution:")

partition_stats = (
    skewed_df
    .withColumn("partition_id", F.spark_partition_id())
    .groupBy("partition_id")
    .count()
    .orderBy("partition_id")
)

partition_stats.show()


print("\nRunning Skewed Aggregation:")

spark.sparkContext.setJobGroup(
    "skewed_aggregation",
    "Aggregation on skewed loan purpose"
)

start = perf_counter()

result = skewed_df.groupBy("loan_purpose").agg(
    F.count("*").alias("total_loans"),
    F.sum("loan_amount").alias("total_loan_amount"),
    F.avg("loan_amount").alias("avg_loan_amount")
)

rows = result.collect()

duration = perf_counter() - start

for row in rows:
    print(row)

print(f"\nExecution Time: {duration:.4f} seconds")

print("\nExecution Plan:")

result.explain()


print("\nSpark UI: http://localhost:4040")

input("\nPress Enter to stop Spark...")

spark.stop()