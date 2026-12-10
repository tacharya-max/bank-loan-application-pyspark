from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

spark = (
    SparkSession.builder
    .appName("Module4-Plan-Comparison")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

loans = spark.read.csv(
    str(BASE_DIR / "data" / "loan_applications.csv"),
    header=True,
    schema=LOAN_SCHEMA
)

reference = spark.read.csv(
    str(BASE_DIR / "data" / "loan_purpose_reference.csv"),
    header=True,
    schema="loan_purpose STRING, purpose_category STRING, risk_level STRING"
)


loans.createOrReplaceTempView("loans")
reference.createOrReplaceTempView("loan_reference")


dataframe_result = (
    loans.join(reference, on="loan_purpose", how="left")
    .groupBy("purpose_category")
    .agg(
        F.count("*").alias("total_applications"),
        F.sum("loan_amount").alias("total_loan_amount"),
        F.avg("loan_amount").alias("average_loan_amount")
    )
    .orderBy("purpose_category")
)


sql_result = spark.sql("""
    SELECT
        r.purpose_category,
        COUNT(*) AS total_applications,
        SUM(l.loan_amount) AS total_loan_amount,
        AVG(l.loan_amount) AS average_loan_amount
    FROM loans l
    LEFT JOIN loan_reference r
        ON l.loan_purpose = r.loan_purpose
    GROUP BY r.purpose_category
    ORDER BY r.purpose_category
""")


print("\nDATAFRAME API RESULT")
dataframe_result.show(truncate=False)

print("\nSPARK SQL RESULT")
sql_result.show(truncate=False)


print("\nRESULT COMPARISON")

same_result = dataframe_result.collect() == sql_result.collect()

print("Both results are identical:", same_result)

assert same_result, "SQL and DataFrame results do not match"


print("\nDATAFRAME API EXECUTION PLAN")
dataframe_result.explain()

print("\nSPARK SQL EXECUTION PLAN")
sql_result.explain()


spark.stop()