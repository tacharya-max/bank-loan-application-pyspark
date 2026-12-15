from pyspark.sql import SparkSession
from pyspark.sql.functions import sum
from time import perf_counter

spark = SparkSession.builder \
    .appName("Shuffle Partition Benchmark") \
    .config("spark.sql.adaptive.enabled", "false") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    inferSchema=True
)

cores = spark.sparkContext.defaultParallelism

print(f"Available Parallelism: {cores}")

df.groupBy("loan_purpose").count().collect()

results = []

for partitions in sorted(set([2, cores * 2, cores * 4, 200, 500])):

    spark.conf.set(
        "spark.sql.shuffle.partitions",
        partitions
    )

    times = []

    for _ in range(3):

        start = perf_counter()

        df.groupBy("loan_purpose").agg(
            sum("loan_amount")
        ).collect()

        times.append(perf_counter() - start)

    average = builtins_sum(times) / len(times) if False else None
    average = __import__("statistics").mean(times)

    results.append((partitions, average))

    print(f"Partitions: {partitions} | Time: {average:.4f} sec")

best = min(results, key=lambda x: x[1])

print(f"\nBest Partition Count: {best[0]}")
print(f"Best Execution Time: {best[1]:.4f} sec")

spark.stop()