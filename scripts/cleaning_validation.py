from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loan_schema import LOAN_SCHEMA


spark = SparkSession.builder \
    .appName("Loan Cleaning Pipeline") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


# 1. Read raw data
raw_df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    schema=LOAN_SCHEMA
)

raw_df.cache()

raw_count = raw_df.count()

print("\nRaw Records:", raw_count)


# 2. Remove exact duplicates
df = raw_df.dropDuplicates()

unique_count = df.count()

print("Unique Records:", unique_count)
print("Duplicates Removed:", raw_count - unique_count)


# 3. Handle missing values
df = df.withColumn(
    "income_missing",
    F.col("annual_income").isNull()
)

df = df.na.fill({
    "employment_status": "UNKNOWN"
})


# 4. Standardize strings
df = df.withColumn(
    "employment_status",
    F.upper(F.trim("employment_status"))
)


# 5. Normalize dates
df = df.withColumn(
    "application_date",
    F.coalesce(
        F.try_to_date("application_date", "yyyy-MM-dd"),
        F.try_to_date("application_date", "dd-MM-yyyy")
    )
)


# 6. Credit risk classification
df = df.withColumn(
    "risk_level",
    F.when(F.col("credit_score").isNull(), "Unknown")
     .when(F.col("credit_score") >= 750, "Low")
     .when(F.col("credit_score") >= 650, "Medium")
     .otherwise("High")
)


# 7. Loan amount classification
df = df.withColumn(
    "loan_amount_band",
    F.when(F.col("loan_amount").isNull(), "Unknown")
     .when(F.col("loan_amount") < 300000, "Small")
     .when(F.col("loan_amount") < 800000, "Medium")
     .otherwise("Large")
)


# 8. Loan-to-income ratio
df = df.withColumn(
    "loan_to_income_ratio",
    F.when(
        F.col("annual_income") > 0,
        F.round(
            F.col("loan_amount") / F.col("annual_income"),
            2
        )
    ).otherwise(None)
)


# 9. Age group classification
df = df.withColumn(
    "age_group",
    F.when(F.col("age").isNull(), "Unknown")
     .when(F.col("age") < 30, "Young")
     .when(F.col("age") < 50, "Middle")
     .otherwise("Senior")
)


df.cache()

cleaned_count = df.count()


# 10. Data quality validation
checks = {
    "Missing Applicant IDs":
        df.filter(F.col("applicant_id").isNull()).count(),

    "Duplicate Applicant IDs":
        cleaned_count - df.select("applicant_id").distinct().count(),

    "Missing Employment Status":
        df.filter(F.col("employment_status").isNull()).count(),

    "Invalid Employment Status":
        df.filter(
            ~F.col("employment_status").isin(
                "SALARIED", "SELF-EMPLOYED",
                "BUSINESS", "UNKNOWN"
            )
        ).count(),

    "Invalid Dates":
        df.filter(F.col("application_date").isNull()).count(),

    "Invalid Loan Amount":
        df.filter(
            F.col("loan_amount").isNull() |
            (F.col("loan_amount") <= 0)
        ).count(),

    "Invalid Credit Score":
        df.filter(
            F.col("credit_score").isNull() |
            ~F.col("credit_score").between(300, 850)
        ).count(),

    "Incorrect Income Flags":
        df.filter(
            ~F.col("income_missing").eqNullSafe(
                F.col("annual_income").isNull()
            )
        ).count(),

    "Invalid Income Ratio":
        df.filter(
            (
                F.col("annual_income").isNull() |
                (F.col("annual_income") <= 0)
            ) &
            F.col("loan_to_income_ratio").isNotNull()
        ).count()
}


print("\nData Quality Validation:")

for name, count in checks.items():

    print(f"{name}: {count}")

    assert count == 0, f"Validation failed: {name}"


assert cleaned_count == unique_count, "Record count mismatch!"


print("\nMissing Income Records Retained:")

print(df.filter(F.col("income_missing")).count())


print("\nAll Data Quality Checks Passed!")


# 11. Save cleaned dataset
output_path = "data/output/cleaned_loans"

df.write.mode("overwrite").parquet(output_path)

print("\nCleaned Dataset Saved:", output_path)


# 12. Verify saved dataset
saved_df = spark.read.parquet(output_path)

saved_count = saved_df.count()

assert saved_count == cleaned_count, "Saved record count mismatch!"


print("\nFinal Records:", saved_count)

print("\nFinal Schema:")

saved_df.printSchema()

print("\nFinal Sample Data:")

saved_df.show(5, truncate=False)


df.unpersist()

raw_df.unpersist()

spark.stop()