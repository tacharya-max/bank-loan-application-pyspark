
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LoanRDD-Lineage") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("data/loan_applications.csv")

header = rdd.first()

data_rdd = rdd.filter(lambda line: line != header)

approved_rdd = data_rdd.filter(
    lambda line: line.split(",")[9] == "Approved"
)

loan_amount_rdd = approved_rdd.map(
    lambda line: float(line.split(",")[5])
)

high_value_loans = loan_amount_rdd.filter(
    lambda amount: amount > 100000
)

print("High value approved loans:")
print(high_value_loans.take(10))

print("\nRDD Lineage:")
print(high_value_loans.toDebugString().decode("utf-8"))

spark.stop()
