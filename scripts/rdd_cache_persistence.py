
import time

from pyspark.sql import SparkSession
from pyspark import StorageLevel

spark = SparkSession.builder \
    .appName("LoanRDD-Caching") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("data/loan_applications.csv")

header = rdd.first()

loan_rdd = (
    rdd
    .filter(lambda line: line != header)
    .map(lambda line: float(line.split(",")[5]))
    .filter(lambda amount: amount > 0)
)

# Without caching
start = time.time()

print("Without cache:")
print("Count:", loan_rdd.count())
print("Sum:", loan_rdd.sum())
print("Max:", loan_rdd.max())

without_cache_time = time.time() - start

# With caching
cached_rdd = loan_rdd.persist(
    StorageLevel.MEMORY_AND_DISK
)

start = time.time()

print("\nWith cache:")
print("Count:", cached_rdd.count())
print("Sum:", cached_rdd.sum())
print("Max:", cached_rdd.max())

with_cache_time = time.time() - start

print("\nExecution Time Comparison:")
print("Without cache:", without_cache_time)
print("With cache:", with_cache_time)

cached_rdd.unpersist()

spark.stop()
