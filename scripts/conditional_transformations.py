from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loan_schema import LOAN_SCHEMA


spark = SparkSession.builder \
    .appName("Loan Conditional Transformations") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    schema=LOAN_SCHEMA
).dropDuplicates()


# 1. Credit risk classification
df = df.withColumn(
    "risk_level",
    F.when(F.col("credit_score").isNull(), "Unknown")
     .when(F.col("credit_score") >= 750, "Low")
     .when(F.col("credit_score") >= 650, "Medium")
     .otherwise("High")
)


# 2. Loan amount classification
df = df.withColumn(
    "loan_amount_band",
    F.when(F.col("loan_amount").isNull(), "Unknown")
     .when(F.col("loan_amount") < 300000, "Small")
     .when(F.col("loan_amount") < 800000, "Medium")
     .otherwise("Large")
)


# 3. Loan-to-income ratio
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


# 4. Age group classification
df = df.withColumn(
    "age_group",
    F.when(F.col("age").isNull(), "Unknown")
     .when(F.col("age") < 30, "Young")
     .when(F.col("age") < 50, "Middle")
     .otherwise("Senior")
)


df.cache()

print("\nTotal Records:", df.count())

print("\nRisk Level Distribution:")
df.groupBy("risk_level").count().show()

print("\nLoan Amount Distribution:")
df.groupBy("loan_amount_band").count().show()

print("\nAge Group Distribution:")
df.groupBy("age_group").count().show()

print("\nTransformed Sample Data:")

df.select(
    "applicant_id",
    "credit_score",
    "risk_level",
    "loan_amount",
    "loan_amount_band",
    "annual_income",
    "loan_to_income_ratio",
    "age_group"
).show(10)

print("\nRisk Level Analysis:")

df.groupBy("risk_level").agg(
    F.count("*").alias("total_applicants"),
    F.round(F.avg("loan_amount"), 2).alias("avg_loan_amount")
).show()


df.unpersist()

spark.stop()