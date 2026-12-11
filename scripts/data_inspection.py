from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loan_schema import LOAN_SCHEMA


spark = SparkSession.builder \
    .appName("Loan Data Inspection") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    schema=LOAN_SCHEMA
)

df.cache()


total = df.count()

print("\nTotal Records:", total)


print("\nMissing Values:")

df.select([
    F.count(
        F.when(F.col(c).isNull(), 1)
    ).alias(c)
    for c in df.columns
]).show(vertical=True)


unique_rows = df.dropDuplicates().count()

print("\nUnique Records:", unique_rows)
print("Exact Duplicates:", total - unique_rows)


unique_ids = df.select("applicant_id").distinct().count()

print("\nUnique Applicant IDs:", unique_ids)
print("Extra Records by Applicant ID:", total - unique_ids)


print("\nEmployment Status Formats:")

df.groupBy("employment_status").count().show()


print("\nApplication Date Formats:")

df.groupBy(
    F.when(
        F.col("application_date").rlike(r"^\d{4}-\d{2}-\d{2}$"),
        "yyyy-MM-dd"
    ).when(
        F.col("application_date").rlike(r"^\d{2}-\d{2}-\d{4}$"),
        "dd-MM-yyyy"
    ).otherwise("Unknown").alias("date_format")
).count().show()


df.unpersist()

spark.stop()