from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg, count

spark = SparkSession.builder \
    .appName("Spark Execution Model") \
    .config("spark.sql.shuffle.partitions", "16") \
    .config("spark.sql.adaptive.enabled", "false") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    inferSchema=True
)

print("Input Partitions:", df.rdd.getNumPartitions())

# Pipeline 1: Narrow transformations
sc.setJobGroup("narrow", "Narrow Pipeline")

narrow = df.filter(
    df.loan_status == "Approved"
).select("applicant_id", "loan_amount")

print("\n--- Narrow Pipeline ---")

narrow.explain()
narrow.collect()

# Pipeline 2: Wide transformations
sc.setJobGroup("wide", "Wide Pipeline")

wide = df.filter(
    df.loan_status == "Approved"
).groupBy("loan_purpose").agg(
    count("*").alias("total_loans"),
    sum("loan_amount").alias("total_amount"),
    avg("loan_amount").alias("average_amount")
)

print("\n--- Wide Pipeline ---")

wide.explain()

for row in wide.collect():
    print(row)

print("\n--- Spark UI ---")
print(sc.uiWebUrl)

input("Press Enter to stop Spark...")

spark.stop()