from pyspark.sql import SparkSession

# Create SparkSession
spark = SparkSession.builder \
    .master("local[*]") \
    .appName("EmployeeData") \
    .getOrCreate()

# Read CSV file
df = spark.read.csv("employees.csv", header=True, inferSchema=True)

#print("Step 1: Starting")

# Show employees
print("Using show():")
df.show()

# Collect employees
print("Using collect():")
employees = df.collect()

print(employees)