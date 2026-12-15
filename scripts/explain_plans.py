from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

spark = SparkSession.builder \
    .appName("Loan Execution Plans") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    inferSchema=True
)

print("\n--- Pipeline 1: Filter ---")

approved = df.filter(
    df.loan_status == "Approved"
).select("applicant_id", "loan_amount")

approved.explain()


print("\n--- Pipeline 2: GroupBy ---")

loan_summary = df.groupBy("loan_purpose").agg(
    sum("loan_amount").alias("total_amount")
)

loan_summary.explain()


print("\n--- Pipeline 3: Join ---")

reference = spark.read.csv(
    "data/loan_purpose_reference.csv",
    header=True,
    inferSchema=True
)

joined = df.join(reference, "loan_purpose", "inner")

joined.explain()

spark.stop()