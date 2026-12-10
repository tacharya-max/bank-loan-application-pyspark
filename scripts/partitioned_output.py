from pathlib import Path
from time import perf_counter
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parents[1]

PARQUET_PATH = BASE_DIR / "data/output/loan_applications_parquet"

PARTITIONED_PATH = BASE_DIR / "data/output/partitioned_loans"


spark = (
    SparkSession.builder
    .appName("Module4-Partitioning")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


# Read existing Parquet
df = spark.read.parquet(str(PARQUET_PATH))


# 1. Check partition column values
print("\nLOAN STATUS DISTRIBUTION")

df.groupBy("loan_status").count().show()

print("Distinct loan statuses:",
      df.select("loan_status").distinct().count())

print("Distinct applicant IDs:",
      df.select("applicant_id").distinct().count())


# 2. Write partitioned Parquet
print("\nWRITING PARTITIONED DATA")

df.write.mode("overwrite").partitionBy(
    "loan_status"
).parquet(str(PARTITIONED_PATH))


# 3. Inspect generated folders
print("\nPARTITION FOLDERS")

for folder in sorted(PARTITIONED_PATH.iterdir()):

    if folder.is_dir():

        files = list(folder.glob("*.parquet"))

        print(f"{folder.name}: {len(files)} files")


# 4. Read partitioned data
partitioned_df = spark.read.parquet(
    str(PARTITIONED_PATH)
)


# 5. Validate total records
print("\nRECORD COUNT VALIDATION")

original_count = df.count()

partitioned_count = partitioned_df.count()

print("Original records:", original_count)

print("Partitioned records:", partitioned_count)

assert original_count == partitioned_count


# 6. Same query for both datasets
def loan_query(dataframe):

    return (
        dataframe
        .filter(F.col("loan_status") == "Approved")
        .agg(
            F.count("*").alias("total_approved"),
            F.avg("loan_amount").alias("average_loan_amount")
        )
    )


# 7. Compare query results
normal_result = loan_query(df).collect()

partitioned_result = loan_query(partitioned_df).collect()

assert normal_result == partitioned_result

print("\nBoth query results are identical")

print(normal_result)


# 8. Compare performance
print("\nPERFORMANCE COMPARISON")

for name, dataset in [
    ("Normal Parquet", df),
    ("Partitioned Parquet", partitioned_df)
]:

    times = []

    for _ in range(3):

        start = perf_counter()

        loan_query(dataset).collect()

        times.append(perf_counter() - start)

    print(f"{name}: {median(times):.4f} seconds")


# 9. Compare execution plans
print("\nNORMAL PARQUET EXECUTION PLAN")

loan_query(df).explain()


print("\nPARTITIONED PARQUET EXECUTION PLAN")

loan_query(partitioned_df).explain()


spark.stop()