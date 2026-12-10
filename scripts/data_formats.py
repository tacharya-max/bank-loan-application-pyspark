from pathlib import Path

from pyspark.sql import SparkSession

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

CSV_PATH = BASE_DIR / "data/large/loan_applications.csv"

JSON_PATH = BASE_DIR / "data/large/loan_applications.json"

PARQUET_PATH = BASE_DIR / "data/output/loan_applications_parquet"


spark = (
    SparkSession.builder
    .appName("Module4-Data-Formats")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# 1. Read CSV
print("\nREADING CSV")

csv_df = (
    spark.read
    .option("header", True)
    .option("mode", "FAILFAST")
    .schema(LOAN_SCHEMA)
    .csv(str(CSV_PATH))
)

csv_df.show(5)

csv_count = csv_df.count()

print("CSV records:", csv_count)


# 2. Read JSON
print("\nREADING JSON")

json_df = (
    spark.read
    .option("multiLine", False)
    .option("mode", "FAILFAST")
    .schema(LOAN_SCHEMA)
    .json(str(JSON_PATH))
)

json_df.show(5)

json_count = json_df.count()

print("JSON records:", json_count)


# 3. Convert CSV to Parquet
print("\nWRITING PARQUET")

csv_df.write.mode("overwrite").parquet(
    str(PARQUET_PATH)
)

print("Parquet generated successfully")


# 4. Read Parquet
print("\nREADING PARQUET")

parquet_df = spark.read.parquet(str(PARQUET_PATH))

parquet_df.show(5)

parquet_count = parquet_df.count()

print("Parquet records:", parquet_count)


# 5. Check Parquet schema
print("\nPARQUET SCHEMA")

parquet_df.printSchema()


# 6. Validate record counts
print("\nRECORD COUNT VALIDATION")

assert csv_count == json_count == parquet_count

print("All formats have identical record counts")


# 7. Compare file sizes
print("\nFILE SIZE COMPARISON")

csv_size = CSV_PATH.stat().st_size

json_size = JSON_PATH.stat().st_size

parquet_size = sum(
    file.stat().st_size
    for file in PARQUET_PATH.rglob("*.parquet")
)

print(f"CSV: {csv_size / 1024**2:.2f} MB")

print(f"JSON: {json_size / 1024**2:.2f} MB")

print(f"Parquet: {parquet_size / 1024**2:.2f} MB")


reduction = (1 - parquet_size / csv_size) * 100

print(f"Storage reduction vs CSV: {reduction:.2f}%")


spark.stop()