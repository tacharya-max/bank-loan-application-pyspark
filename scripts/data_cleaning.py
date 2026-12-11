from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loan_schema import LOAN_SCHEMA


spark = SparkSession.builder \
    .appName("Loan Data Cleaning") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    schema=LOAN_SCHEMA
)


cleaned_df = df.withColumn(
    "income_missing",
    F.col("annual_income").isNull()
)


cleaned_df = cleaned_df.na.fill({
    "employment_status": "UNKNOWN"
})


cleaned_df = cleaned_df.withColumn(
    "employment_status",
    F.upper(F.trim("employment_status"))
)


cleaned_df = cleaned_df.withColumn(
    "application_date",
    F.coalesce(
        F.try_to_date("application_date", "yyyy-MM-dd"),
        F.try_to_date("application_date", "dd-MM-yyyy")
    )
)


cleaned_df.cache()

print("\nTotal Records:", cleaned_df.count())

print("\nCleaned Employment Status:")
cleaned_df.groupBy("employment_status").count().show()

print("\nMissing Income Flags:")
cleaned_df.groupBy("income_missing").count().show()

print("\nInvalid Dates:")
print(
    cleaned_df.filter(
        F.col("application_date").isNull()
    ).count()
)

print("\nCleaned Sample Data:")
cleaned_df.select(
    "applicant_id",
    "annual_income",
    "income_missing",
    "employment_status",
    "application_date"
).show(10)

print("\nUpdated Schema:")
cleaned_df.printSchema()


cleaned_df.unpersist()

spark.stop()