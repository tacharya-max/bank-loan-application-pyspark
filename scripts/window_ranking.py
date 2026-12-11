from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


spark = SparkSession.builder \
    .appName("Loan Window Ranking") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.parquet(
    "data/output/cleaned_loans"
)

print("\nTotal Records:", df.count())


sample_df = spark.createDataFrame([
    ("A", 900000),
    ("B", 800000),
    ("C", 800000),
    ("D", 600000),
    ("E", 500000)
], ["applicant_id", "loan_amount"])


sample_window = Window.orderBy(
    F.col("loan_amount").desc()
)

sample_row_window = Window.orderBy(
    F.col("loan_amount").desc(),
    F.col("applicant_id").asc()
)


sample_ranked = sample_df \
    .withColumn(
        "row_number",
        F.row_number().over(sample_row_window)
    ) \
    .withColumn(
        "rank",
        F.rank().over(sample_window)
    ) \
    .withColumn(
        "dense_rank",
        F.dense_rank().over(sample_window)
    )


print("\nRanking Functions Comparison:")

sample_ranked.orderBy("row_number").show()


purpose_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    F.col("loan_amount").desc()
)


row_window = Window.partitionBy(
    "loan_purpose"
).orderBy(
    F.col("loan_amount").desc(),
    F.col("applicant_id").asc()
)

ranked_df = df.withColumn(
    "row_number",
    F.row_number().over(row_window)
).withColumn(
    "rank",
    F.rank().over(purpose_window)
).withColumn(
    "dense_rank",
    F.dense_rank().over(purpose_window)
)

top_loans = ranked_df.filter(
    F.col("row_number") <= 3
)


print("\nTop 3 Loan Applications Per Purpose:")

top_loans.select(
    "applicant_id",
    "loan_purpose",
    "loan_amount",
    "row_number",
    "rank",
    "dense_rank"
).orderBy(
    "loan_purpose",
    "row_number"
).show(30)



print("\nTop 3 Count Per Purpose:")

group_counts = top_loans.groupBy(
    "loan_purpose"
).count()

group_counts.show()


invalid_groups = group_counts.filter(
    F.col("count") != 3
).count()


assert invalid_groups == 0, "Top 3 validation failed!"

assert group_counts.count() == df.select(
    "loan_purpose"
).distinct().count(), "Missing loan purpose!"


print("\nTotal Top Loan Records:", top_loans.count())

print("Top 3 Validation Passed!")

print("\nWindow Execution Plan:")

top_loans.explain()


spark.stop()