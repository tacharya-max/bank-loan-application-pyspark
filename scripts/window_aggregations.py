from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder \
    .appName("Loan Window Aggregations") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.parquet(
    "data/output/cleaned_loans"
)

print("\nTotal Records:", df.count())


approved_df = df.filter(
    F.col("loan_status") == "Approved"
)

print("\nApproved Loans:", approved_df.count())


daily_df = approved_df.groupBy(
    "loan_purpose",
    "application_date"
).agg(
    F.count("*").alias("daily_loan_count"),
    F.sum("loan_amount").alias("daily_loan_amount")
)

daily_df.cache()

print("\nDaily Aggregated Records:", daily_df.count())


running_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    "application_date"
).rowsBetween(
    Window.unboundedPreceding,
    Window.currentRow
)


moving_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    "application_date"
).rowsBetween(-2, 0)


purpose_window = Window.partitionBy(
    "loan_purpose"
)


result_df = daily_df.withColumn(
    "running_total",
    F.sum("daily_loan_amount").over(running_window)
).withColumn(
    "running_loan_count",
    F.sum("daily_loan_count").over(running_window)
).withColumn(
    "moving_avg_3_rows",
    F.round(
        F.avg("daily_loan_amount").over(moving_window),
        2
    )
).withColumn(
    "max_daily_amount",
    F.max("daily_loan_amount").over(purpose_window)
)


result_df = result_df.withColumn(
    "day_number",
    F.datediff(
        F.col("application_date"),
        F.lit("1970-01-01")
    )
)

range_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    "day_number"
).rangeBetween(-2, 0)


result_df = result_df.withColumn(
    "moving_avg_3_days",
    F.round(
        F.avg("daily_loan_amount").over(range_window),
        2
    )
).drop("day_number")


print("\nHome Loan Running Total and Moving Average:")

result_df.filter(
    F.col("loan_purpose") == "Home"
).select(
    "application_date",
    "daily_loan_count",
    "daily_loan_amount",
    "running_total",
    "moving_avg_3_rows",
    "moving_avg_3_days"
).orderBy(
    "application_date"
).show(10, truncate=False)


sample_df = spark.createDataFrame([
    (1, 100),
    (2, 200),
    (5, 300)
], ["day", "amount"])


rows_window = Window.orderBy(
    "day"
).rowsBetween(-2, 0)

days_window = Window.orderBy(
    "day"
).rangeBetween(-2, 0)


print("\nrowsBetween vs rangeBetween:")

sample_df.withColumn(
    "rows_sum",
    F.sum("amount").over(rows_window)
).withColumn(
    "range_sum",
    F.sum("amount").over(days_window)
).orderBy("day").show()


original_count = daily_df.count()

window_count = result_df.count()

assert original_count == window_count, \
    "Window record count mismatch!"

print("\nBefore Window:", original_count)
print("After Window:", window_count)

print("Row Preservation Validation Passed!")


output_path = "data/output/window_aggregations"

result_df.write.mode("overwrite").parquet(
    output_path
)

print("\nWindow Aggregations Saved:", output_path)


daily_df.unpersist()

spark.stop()