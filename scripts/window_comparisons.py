from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder \
    .appName("Loan Window Comparisons") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.parquet(
    "data/output/cleaned_loans"
)

print("\nTotal Records:", df.count())


approved_df = df.filter(
    F.col("loan_status") == "Approved"
)


approved_df = approved_df.withColumn(
    "application_month",
    F.date_format("application_date", "yyyy-MM")
)


monthly_df = approved_df.groupBy(
    "loan_purpose",
    "application_month"
).agg(
    F.count("*").alias("monthly_loan_count"),
    F.sum("loan_amount").alias("monthly_loan_amount")
)

print("\nMonthly Records:", monthly_df.count())


monthly_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    "application_month"
)


result_df = monthly_df.withColumn(
    "previous_month_amount",
    F.lag("monthly_loan_amount", 1).over(monthly_window)
)


result_df = result_df.withColumn(
    "next_month_amount",
    F.lead("monthly_loan_amount", 1).over(monthly_window)
)


result_df = result_df.withColumn(
    "previous_month_count",
    F.lag("monthly_loan_count", 1).over(monthly_window)
)


result_df = result_df.withColumn(
    "amount_difference",
    F.col("monthly_loan_amount") -
    F.col("previous_month_amount")
)


result_df = result_df.withColumn(
    "growth_percentage",
    F.when(
        F.col("previous_month_amount") > 0,
        F.round(
            (
                F.col("amount_difference") /
                F.col("previous_month_amount")
            ) * 100,
            2
        )
    ).otherwise(None)
)


result_df = result_df.withColumn(
    "growth_trend",
    F.when(
        F.col("previous_month_amount").isNull(),
        "No Previous Data"
    ).when(
        F.col("amount_difference") > 0,
        "Increasing"
    ).when(
        F.col("amount_difference") < 0,
        "Decreasing"
    ).otherwise("Stable")
)

result_df.cache()


print("\nHome Loan Monthly Comparison:")

result_df.filter(
    F.col("loan_purpose") == "Home"
).select(
    "application_month",
    "monthly_loan_amount",
    "previous_month_amount",
    "next_month_amount",
    "growth_percentage",
    "growth_trend"
).orderBy(
    "application_month"
).show(12, truncate=False)


print("\nGrowth Trend Distribution:")

result_df.groupBy(
    "growth_trend"
).count().show()


first_month_nulls = result_df.filter(
    F.col("previous_month_amount").isNull()
).count()

last_month_nulls = result_df.filter(
    F.col("next_month_amount").isNull()
).count()

purpose_count = df.select(
    "loan_purpose"
).distinct().count()


print("\nPrevious Month NULL Records:", first_month_nulls)

print("Next Month NULL Records:", last_month_nulls)


assert first_month_nulls == purpose_count, \
    "Previous month validation failed!"

assert last_month_nulls == purpose_count, \
    "Next month validation failed!"

assert result_df.count() == monthly_df.count(), \
    "Monthly record count mismatch!"


print("\nWindow Comparison Validation Passed!")


output_path = "data/output/window_comparisons"

result_df.write.mode("overwrite").parquet(output_path)

print("\nMonthly Comparison Saved:", output_path)


result_df.unpersist()

spark.stop()