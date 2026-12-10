from pathlib import Path

from pyspark.sql import SparkSession

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

LOAN_PATH = BASE_DIR / "data" / "loan_applications.csv"


spark = (
    SparkSession.builder
    .appName("Module4-Spark-SQL")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


loans = (
    spark.read
    .option("header", True)
    .schema(LOAN_SCHEMA)
    .csv(str(LOAN_PATH))
)


loans.createOrReplaceTempView("loans")


print("\nLOAN RECORDS")

spark.sql("""
    SELECT *
    FROM loans
    LIMIT 5
""").show()


print("\nTOTAL APPLICATIONS")

spark.sql("""
    SELECT COUNT(*) AS total_applications
    FROM loans
""").show()


print("\nAPPROVED LOANS")

spark.sql("""
    SELECT applicant_id, loan_amount, loan_status
    FROM loans
    WHERE loan_status = 'Approved'
    LIMIT 10
""").show()


print("\nLOAN STATUS SUMMARY")

spark.sql("""
    SELECT
        loan_status,
        COUNT(*) AS total_applications,
        SUM(loan_amount) AS total_loan_amount,
        AVG(loan_amount) AS average_loan_amount
    FROM loans
    GROUP BY loan_status
""").show(truncate=False)


print("\nSQL WITH DATAFRAME API")

approved_loans = spark.sql("""
    SELECT *
    FROM loans
    WHERE loan_status = 'Approved'
""")

approved_loans.select(
    "applicant_id",
    "loan_amount"
).show(5)


print("\nREGISTERED TABLES AND VIEWS")

spark.catalog.listTables()

for table in spark.catalog.listTables():
    print(table.name, table.tableType)


print("\nDOES LOANS VIEW EXIST?")

print(spark.catalog.tableExists("loans"))


spark.catalog.dropTempView("loans")

print("\nVIEW EXISTS AFTER DROP?")

print(spark.catalog.tableExists("loans"))


spark.stop()