from pyspark.sql import SparkSession
from time import perf_counter
from statistics import median

spark = SparkSession.builder \
    .appName("Loan Cache Benchmark") \
    .config("spark.sql.shuffle.partitions", "16") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    inferSchema=True
)

cleaned = df.dropDuplicates().filter(
    df.loan_amount > 0
)


def generate_reports(data):
    data.groupBy("loan_status").count().collect()
    data.groupBy("loan_purpose").count().collect()
    data.groupBy("employment_status").count().collect()


def benchmark(data):
    times = []

    for _ in range(5):
        start = perf_counter()
        generate_reports(data)
        times.append(perf_counter() - start)

    return times


# Warm-up
generate_reports(cleaned)

# Without Cache
print("\n--- Without Cache ---")
without_cache = benchmark(cleaned)

# Uncached Execution Plan
print("\n--- Uncached Execution Plan ---")
cleaned.groupBy("loan_status").count().explain()

# Cache Creation
start = perf_counter()

cleaned.cache()
cleaned.count()

cache_build = perf_counter() - start

# Cached Execution Plan
print("\n--- Cached Execution Plan ---")
cleaned.groupBy("loan_status").count().explain()

# With Cache
print("\n--- With Cache ---")
with_cache = benchmark(cleaned)

# Results
normal_time = median(without_cache)
cached_time = median(with_cache)

print("\n--- Performance Results ---")

print("Without Cache Runs:", without_cache)
print("With Cache Runs:", with_cache)

print(f"Without Cache Median: {normal_time:.4f} sec")
print(f"With Cache Median: {cached_time:.4f} sec")
print(f"Cache Build Time: {cache_build:.4f} sec")

print(f"Total Without Cache: {sum(without_cache):.4f} sec")
print(f"Total With Cache: {cache_build + sum(with_cache):.4f} sec")

print(f"Report Speedup: {normal_time / cached_time:.2f}x")

# Release Cache
cleaned.unpersist()

spark.stop()