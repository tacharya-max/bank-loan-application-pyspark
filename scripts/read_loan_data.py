
from pyspark.sql import SparkSession

# Create SparkSession
spark = SparkSession.builder \
    .appName("BankLoanApplication") \
    .master("local[*]") \
    .getOrCreate()

# Load loan application CSV
df = spark.read.csv(
    "data/loan_applications.csv",
    header=True,
    inferSchema=True
)

# Print Spark version
print("Spark Version:", spark.version)

# Display schema
print("\nLoan Application Schema:")
df.printSchema()

# Display first 10 records
print("\nFirst 10 Loan Applications:")
df.show(10, truncate=False)

# Total records
print("Total Loan Records:", df.count())

## Transformation 1
filtered_df = df.filter(df.age > 30)

# Transformation 2
selected_df = filtered_df.select(
    "applicant_id",
    "age",
    "annual_income"
)

# Action 1
selected_df.show()

# Action 2
print("Applicants above age 30:", selected_df.count())

# Keep Spark UI running
input("Press Enter to stop Spark...")

spark.stop()