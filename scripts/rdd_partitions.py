
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LoanRDD-Partitions") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("data/loan_applications.csv")

header = rdd.first()

data_rdd = rdd.filter(lambda line: line != header)

print("Default partitions:", data_rdd.getNumPartitions())

# Increase partitions
repartitioned_rdd = data_rdd.repartition(8)

print(
    "After repartition:",
    repartitioned_rdd.getNumPartitions()
)

coalesced_rdd = repartitioned_rdd.coalesce(2)

print(
    "After coalesce:",
    coalesced_rdd.getNumPartitions()
)

print("Total records:", coalesced_rdd.count())

spark.stop()
