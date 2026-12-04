
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LoanRDD-Actions") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("data/loan_applications.csv")

header = rdd.first()

data_rdd = rdd.filter(lambda line: line != header)

print("Total applications:", data_rdd.count())

print("\nFirst 5 records:")
for record in data_rdd.take(5):
    print(record)

print("\nFirst record:")
print(data_rdd.first())

# Total loan amount
loan_amounts = data_rdd.map(
    lambda line: float(line.split(",")[5])
)

total_loan_amount = loan_amounts.reduce(
    lambda a, b: a + b
)

print("\nTotal loan amount:", total_loan_amount)

# Collect only small aggregated data
status_counts = (
    data_rdd
    .map(lambda line: (line.split(",")[9], 1))
    .reduceByKey(lambda a, b: a + b)
)

print("\nLoan status summary:")
print(status_counts.collect())

spark.stop()
