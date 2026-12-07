
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

LOAN_PATH = BASE_DIR / "data" / "loan_applications.csv"
REFERENCE_PATH = BASE_DIR / "data" / "loan_purpose_reference.csv"


spark = (
    SparkSession.builder
    .appName("Module3-Joins-Aggregations")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


loans = (
    spark.read
    .option("header", True)
    .schema(LOAN_SCHEMA)
    .csv(str(LOAN_PATH))
)


reference_schema = StructType([
    StructField("loan_purpose", StringType(), False),
    StructField("purpose_category", StringType(), True),
    StructField("risk_level", StringType(), True)
])

reference = (
    spark.read
    .option("header", True)
    .schema(reference_schema)
    .csv(str(REFERENCE_PATH))
)


print("\nLOAN DATA")
loans.show(5)

print("\nREFERENCE DATA")
reference.show()


print("\nDUPLICATE REFERENCE KEYS")

duplicates = (
    reference
    .groupBy("loan_purpose")
    .count()
    .filter(F.col("count") > 1)
)

duplicates.show()


print("\nINNER JOIN")

inner_df = loans.join(
    reference,
    on="loan_purpose",
    how="inner"
)

print("Loan rows:", loans.count())
print("Inner join rows:", inner_df.count())

inner_df.show(10)


print("\nLEFT JOIN")

left_df = loans.join(
    reference,
    on="loan_purpose",
    how="left"
)

print("Loan rows:", loans.count())
print("Left join rows:", left_df.count())

left_df.show(10)


print("\nRIGHT JOIN")

right_df = loans.join(
    reference,
    on="loan_purpose",
    how="right"
)

print("Right join rows:", right_df.count())

right_df.show(10)


print("\nFULL OUTER JOIN")

full_df = loans.join(
    reference,
    on="loan_purpose",
    how="full_outer"
)

print("Full join rows:", full_df.count())

full_df.show(10)


print("\nUNMATCHED LOAN PURPOSES")

unmatched = loans.join(
    reference,
    on="loan_purpose",
    how="left_anti"
)

unmatched.show(20)


print("\nNULL MATCH CHECK")

left_df.filter(
    F.col("purpose_category").isNull()
).select(
    "loan_purpose"
).show()


print("\nAGGREGATION")

summary = (
    left_df
    .groupBy(
        "purpose_category"
    )
    .agg(
        F.count("*").alias("total_applications"),
        F.sum("loan_amount").alias("total_loan_amount"),
        F.avg("loan_amount").alias("average_loan_amount"),
        F.avg("credit_score").alias("average_credit_score"),
        F.min("loan_amount").alias("minimum_loan"),
        F.max("loan_amount").alias("maximum_loan")
    )
)

summary.show(truncate=False)


print("\nSORTED SUMMARY")

sorted_summary = summary.orderBy(
    F.col("total_loan_amount").desc(),
    F.col("purpose_category").asc()
)

sorted_summary.show(truncate=False)


print("\nBUSINESS RESULT")

sorted_summary.select(
    "purpose_category",
    "total_applications",
    "total_loan_amount",
    "average_loan_amount"
).show(truncate=False)


spark.stop()
