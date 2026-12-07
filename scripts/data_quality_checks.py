
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from loan_schema import LOAN_SCHEMA

BASE_DIR = Path(__file__).resolve().parents[1]
CSV_PATH = BASE_DIR / "data" / "loan_applications.csv"

spark = SparkSession.builder \
    .appName("Data Quality Checks") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

df = spark.read \
    .schema(LOAN_SCHEMA) \
    .option("header", True) \
    .csv(str(CSV_PATH))

null_ids = df.filter(F.col("applicant_id").isNull()).count()

duplicate_groups = df.groupBy("applicant_id") \
    .count() \
    .filter(F.col("count") > 1)

duplicate_id_groups = duplicate_groups.count()

duplicate_extra_rows = duplicate_groups \
    .select(F.sum(F.col("count") - 1)) \
    .first()[0] or 0

print("\nNULL VALUE CHECK")
print("NULL applicant IDs:", null_ids)
print("NULL annual income:", df.filter(F.col("annual_income").isNull()).count())
print("NULL employment status:", df.filter(F.col("employment_status").isNull()).count())

print("\nDUPLICATE ID CHECK")
print("Duplicate ID groups:", duplicate_id_groups)
print("Extra duplicate rows:", duplicate_extra_rows)

duplicate_groups.show(10, truncate=False)

# Show all records having duplicate applicant IDs
print("\nDUPLICATE ID RECORD DETAILS")

duplicate_records = df.join(
    duplicate_groups.select("applicant_id"),
    on="applicant_id",
    how="inner"
)

duplicate_records.orderBy("applicant_id").show(
    20,
    truncate=False
)

# Check exact duplicate rows
print("\nEXACT DUPLICATE ROW CHECK")

print(
    "Unique records:",
    df.dropDuplicates().count()
)

print(
    "Total records:",
    df.count()
)

date_df = df.withColumn(
    "parsed_date",
    F.coalesce(
        F.try_to_timestamp("application_date", F.lit("yyyy-MM-dd")),
        F.try_to_timestamp("application_date", F.lit("MM/dd/yyyy")),
        F.try_to_timestamp("application_date", F.lit("dd-MM-yyyy"))
    )
)

unparsed_dates = date_df.filter(
    F.col("application_date").isNotNull()
    & F.col("parsed_date").isNull()
).count()

print("\nDATE VALIDATION")
print("Total records:", df.count())
print("Unparsed dates:", unparsed_dates)

date_df.filter(
    F.col("application_date").isNotNull()
    & F.col("parsed_date").isNull()
).select("application_date").show(10, truncate=False)


spark.stop()
