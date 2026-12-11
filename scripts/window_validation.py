from decimal import Decimal, ROUND_HALF_UP

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder \
    .appName("Loan Window Validation") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.parquet(
    "data/output/cleaned_loans"
)

daily_df = spark.read.parquet(
    "data/output/window_aggregations"
)

monthly_df = spark.read.parquet(
    "data/output/window_comparisons"
)

approved_df = df.filter(
    F.col("loan_status") == "Approved"
)


ranking_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    F.col("loan_amount").desc(),
    F.col("applicant_id").asc()
)

top_df = df.withColumn(
    "row_number",
    F.row_number().over(ranking_window)
).filter(
    F.col("row_number") <= 3
)

purposes = [
    row.loan_purpose
    for row in df.select("loan_purpose").distinct().collect()
]

for purpose in purposes:

    expected = df.filter(
        F.col("loan_purpose") == purpose
    ).orderBy(
        F.col("loan_amount").desc(),
        F.col("applicant_id").asc()
    ).select(
        "applicant_id", "loan_amount"
    ).limit(3).collect()

    actual = top_df.filter(
        F.col("loan_purpose") == purpose
    ).orderBy(
        "row_number"
    ).select(
        "applicant_id", "loan_amount"
    ).collect()

    assert expected == actual, \
        f"Top 3 mismatch: {purpose}"

print("\nTop 3 Validation Passed!")
print("Total Top Records:", top_df.count())


home_rows = daily_df.filter(
    F.col("loan_purpose") == "Home"
).orderBy(
    "application_date"
).collect()

running_total = Decimal("0.00")

amounts = []

for row in home_rows:

    running_total += row.daily_loan_amount

    assert running_total == row.running_total, \
        f"Running total mismatch: {row.application_date}"

    amounts.append(row.daily_loan_amount)

    recent_amounts = amounts[-3:]

    expected_avg = (
        sum(recent_amounts) / len(recent_amounts)
    ).quantize(
        Decimal("0.01"),
        rounding=ROUND_HALF_UP
    )

    assert expected_avg == row.moving_avg_3_rows, \
        f"Moving average mismatch: {row.application_date}"


print("\nRunning Total Validation Passed!")

print("Moving Average Validation Passed!")

print("Home Loan Days Validated:", len(home_rows))

print("Final Home Running Total:", running_total)


original_total = approved_df.agg(
    F.sum("loan_amount")
).first()[0]

daily_total = daily_df.agg(
    F.sum("daily_loan_amount")
).first()[0]

monthly_total = monthly_df.agg(
    F.sum("monthly_loan_amount")
).first()[0]


print("\nAmount Reconciliation:")

print("Original Approved Amount:", original_total)

print("Daily Aggregated Amount:", daily_total)

print("Monthly Aggregated Amount:", monthly_total)


assert original_total == daily_total == monthly_total, \
    "Total amount mismatch!"

print("Amount Reconciliation Passed!")


original_count = approved_df.count()

daily_count = daily_df.agg(
    F.sum("daily_loan_count")
).first()[0]

monthly_count = monthly_df.agg(
    F.sum("monthly_loan_count")
).first()[0]


assert original_count == daily_count == monthly_count, \
    "Approved loan count mismatch!"

print("\nLoan Count Reconciliation Passed!")

print("Total Approved Loans:", original_count)


validated_months = 0

for purpose in purposes:

    rows = monthly_df.filter(
        F.col("loan_purpose") == purpose
    ).orderBy(
        "application_month"
    ).collect()

    assert len(rows) == 12, \
        f"Missing monthly records: {purpose}"

    for i, row in enumerate(rows):

        expected_month = f"2025-{i + 1:02d}"

        assert row.application_month == expected_month

        expected_previous = (
            rows[i - 1].monthly_loan_amount
            if i > 0 else None
        )

        expected_next = (
            rows[i + 1].monthly_loan_amount
            if i < len(rows) - 1 else None
        )

        assert row.previous_month_amount == expected_previous

        assert row.next_month_amount == expected_next

        if expected_previous is not None:

            expected_growth = (
                (
                    row.monthly_loan_amount -
                    expected_previous
                ) / expected_previous * 100
            ).quantize(
                Decimal("0.01"),
                rounding=ROUND_HALF_UP
            )

            assert row.growth_percentage == expected_growth

        else:

            assert row.growth_percentage is None

        validated_months += 1


print("\nLag and Lead Validation Passed!")

print("Growth Percentage Validation Passed!")

print("Monthly Records Validated:", validated_months)


print("\n" + "=" * 50)

print("ALL WINDOW VALIDATIONS PASSED!")

print("=" * 50)

spark.stop()