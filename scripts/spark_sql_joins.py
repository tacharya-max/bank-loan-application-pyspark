from pathlib import Path

from pyspark.sql import SparkSession

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

LOAN_PATH = BASE_DIR / "data" / "loan_applications.csv"
REFERENCE_PATH = BASE_DIR / "data" / "loan_purpose_reference.csv"


spark = (
    SparkSession.builder
    .appName("Module4-SQL-Joins")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


loans = spark.read.csv(
    str(LOAN_PATH),
    header=True,
    schema=LOAN_SCHEMA
)

reference = spark.read.csv(
    str(REFERENCE_PATH),
    header=True,
    schema="loan_purpose STRING, purpose_category STRING, risk_level STRING"
)


# Register both DataFrames as temporary views
loans.createOrReplaceTempView("loans")
reference.createOrReplaceTempView("loan_reference")


print("\nREGISTERED VIEWS")

for table in spark.catalog.listTables():
    print(table.name)


print("\nSQL INNER JOIN")

inner_df = spark.sql("""
    SELECT
        l.applicant_id,
        l.loan_purpose,
        l.loan_amount,
        r.purpose_category,
        r.risk_level
    FROM loans l
    INNER JOIN loan_reference r
        ON l.loan_purpose = r.loan_purpose
""")

inner_df.show(10, truncate=False)

print("Original rows:", loans.count())
print("Inner join rows:", inner_df.count())


print("\nSQL LEFT JOIN")

left_df = spark.sql("""
    SELECT
        l.*,
        r.purpose_category,
        r.risk_level
    FROM loans l
    LEFT JOIN loan_reference r
        ON l.loan_purpose = r.loan_purpose
""")

left_df.show(5, truncate=False)

print("Left join rows:", left_df.count())


print("\nUNMATCHED LOAN PURPOSES")

spark.sql("""
    SELECT l.applicant_id, l.loan_purpose
    FROM loans l
    LEFT ANTI JOIN loan_reference r
        ON l.loan_purpose = r.loan_purpose
""").show()


print("\nCATEGORY WISE LOAN SUMMARY")

summary = spark.sql("""
    SELECT
        r.purpose_category,
        COUNT(*) AS total_applications,
        SUM(l.loan_amount) AS total_loan_amount,
        AVG(l.loan_amount) AS average_loan_amount,
        AVG(l.credit_score) AS average_credit_score,
        MIN(l.loan_amount) AS minimum_loan,
        MAX(l.loan_amount) AS maximum_loan
    FROM loans l
    LEFT JOIN loan_reference r
        ON l.loan_purpose = r.loan_purpose
    GROUP BY r.purpose_category
    ORDER BY total_loan_amount DESC,
             r.purpose_category ASC
""")

summary.show(truncate=False)


spark.stop()