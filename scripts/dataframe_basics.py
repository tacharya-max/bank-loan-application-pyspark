
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]
CSV_PATH = BASE_DIR / "data" / "loan_applications.csv"


spark = (
    SparkSession.builder
    .appName("Module3-DataFrame-Basics")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


start = perf_counter()

df_inferred = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv(str(CSV_PATH))
)

df_inferred.count()
inferred_time = perf_counter() - start

print("\nINFERRED SCHEMA")
df_inferred.printSchema()


start = perf_counter()

df = (
    spark.read
    .option("header", True)
    .schema(LOAN_SCHEMA)
    .csv(str(CSV_PATH))
)

df.count()
explicit_time = perf_counter() - start

print("\nEXPLICIT SCHEMA")
df.printSchema()

print("\nLOAD TIME COMPARISON")
print("Inferred:", round(inferred_time, 3), "seconds")
print("Explicit:", round(explicit_time, 3), "seconds")


print("\nTOTAL ROWS:", df.count())

print("\nFIRST 5 ROWS")
df.show(5, truncate=False)

print("\nDATA DESCRIPTION")
df.describe().show()


# 5. SELECT - choose columns

print("\nSELECT COLUMNS")

df.select(
    "applicant_id",
    "age",
    "annual_income",
    "loan_amount",
    "loan_status"
).show(5)


print("\nAPPROVED LOANS")

approved_df = df.filter(
    F.col("loan_status") == "Approved"
)

approved_df.select(
    "applicant_id",
    "loan_amount",
    "loan_status"
).show(10)


print("\nDERIVED COLUMNS")

derived_df = (
    df
    .withColumn(
        "loan_to_income_ratio",
        F.round(
            F.col("loan_amount") / F.col("annual_income"),
            2
        )
    )
    .withColumn(
        "loan_amount_band",
        F.when(F.col("loan_amount") < 200000, "Low")
        .when(F.col("loan_amount") < 700000, "Medium")
        .otherwise("High")
    )
    .withColumn(
        "age_group",
        F.when(F.col("age") < 30, "Young")
        .when(F.col("age") < 50, "Middle")
        .otherwise("Senior")
    )
)

derived_df.select(
    "applicant_id",
    "age",
    "loan_amount",
    "annual_income",
    "loan_to_income_ratio",
    "loan_amount_band",
    "age_group"
).show(10, truncate=False)


print("\nNORMALIZED APPLICATION DATE")

date_df = derived_df.withColumn(
    "application_date",
    F.coalesce(
        F.try_to_timestamp("application_date", F.lit("yyyy-MM-dd")),
        F.try_to_timestamp("application_date", F.lit("MM/dd/yyyy")),
        F.try_to_timestamp("application_date", F.lit("dd-MM-yyyy"))
    ).cast("date")
)

date_df.select(
    "applicant_id",
    "application_date"
).show(10)



print("\nALIAS EXAMPLE")

alias_df = df.select(
    F.col("applicant_id").alias("customer_id"),
    F.col("loan_amount").alias("requested_amount")
)

alias_df.show(5)



print("\nDROP EXAMPLE")

clean_df = derived_df.drop("employment_status")

clean_df.printSchema()




print("\nBUSINESS QUESTION RESULT")

result = (
    derived_df
    .filter(
        (F.col("loan_status") == "Approved") &
        (F.col("loan_amount") > 500000)
    )
    .select(
        "applicant_id",
        "age",
        "loan_amount",
        "loan_purpose",
        "loan_status"
    )
)

result.show(20, truncate=False)


spark.stop()
