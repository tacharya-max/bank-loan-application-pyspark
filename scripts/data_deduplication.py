from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loan_schema import LOAN_SCHEMA


spark = SparkSession.builder \
    .appName("Loan Data Deduplication") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    schema=LOAN_SCHEMA
)

df.cache()

total = df.count()

print("\nOriginal Records:", total)


# 1. Exact deduplication
exact_df = df.dropDuplicates()

exact_count = exact_df.count()

print("\nExact Deduplication:")
print("Remaining Records:", exact_count)
print("Removed Records:", total - exact_count)


# 2. Business-key deduplication
business_df = df.dropDuplicates(["applicant_id"])

business_count = business_df.count()

print("\nBusiness Key Deduplication:")
print("Remaining Records:", business_count)
print("Removed Records:", total - business_count)


# 3. Check duplicate applicant IDs
print("\nDuplicate Applicant IDs:")

df.groupBy("applicant_id") \
    .count() \
    .filter(F.col("count") > 1) \
    .show(10)


# 4. Check conflicting records
print("\nConflicting Applicant Records:")

exact_df.groupBy("applicant_id") \
    .count() \
    .filter(F.col("count") > 1) \
    .show()


# 5. Compare financial totals
print("\nLoan Amount Before Deduplication:")

df.agg(F.sum("loan_amount")).show()

print("\nLoan Amount After Deduplication:")

exact_df.agg(F.sum("loan_amount")).show()


# 6. Demonstrate business-key duplicates
sample_df = spark.createDataFrame([
    ("101", 500000, "Pending"),
    ("101", 500000, "Approved"),
    ("102", 700000, "Approved"),
    ("102", 700000, "Approved")
], ["applicant_id", "loan_amount", "loan_status"])


print("\nSample Original Data:")
sample_df.show()

print("\nSample Exact Deduplication:")
sample_df.dropDuplicates().show()

print("\nSample Business Key Deduplication:")
sample_df.dropDuplicates(["applicant_id"]).show()


df.unpersist()

spark.stop()