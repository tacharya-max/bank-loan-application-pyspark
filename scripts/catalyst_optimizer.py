from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

spark = SparkSession.builder \
    .appName("Catalyst Optimizer") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    inferSchema=True
)

result = df.withColumn(
    "processing_fee", lit(100) + lit(50)
).filter(
    col("loan_status") == "Approved"
).filter(
    col("loan_amount") > 50000
).select(
    "applicant_id",
    "loan_amount",
    "processing_fee"
)

print("\n--- Catalyst Execution Plans ---")

result.explain(True)

print("\n--- Final Result ---")

result.show(5)

spark.stop()