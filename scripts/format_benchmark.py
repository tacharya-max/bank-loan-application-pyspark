from pathlib import Path
from time import perf_counter
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from loan_schema import LOAN_SCHEMA


BASE_DIR = Path(__file__).resolve().parents[1]

spark = (
    SparkSession.builder
    .appName("Module4-Format-Benchmark")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


csv_df = spark.read.csv(
    str(BASE_DIR / "data/large/loan_applications.csv"),
    header=True,
    schema=LOAN_SCHEMA
)


json_df = spark.read.json(
    str(BASE_DIR / "data/large/loan_applications.json"),
    schema=LOAN_SCHEMA
)


parquet_df = spark.read.parquet(
    str(BASE_DIR / "data/output/loan_applications_parquet")
)


def loan_query(df):

    return (
        df.filter(F.col("loan_status") == "Approved")
        .agg(
            F.count("*").alias("total_approved"),
            F.avg("loan_amount").alias("average_loan_amount")
        )
    )


datasets = {
    "CSV": csv_df,
    "JSON": json_df,
    "Parquet": parquet_df
}


timings = {
    name: [] for name in datasets
}

results = {}


print("\nWARM-UP")

for name, df in datasets.items():

    loan_query(df).collect()

    print(f"{name} warm-up completed")


for i in range(3):

    print(f"\nBENCHMARK ROUND {i + 1}")

    for name, df in datasets.items():

        start = perf_counter()

        result = loan_query(df).collect()

        elapsed = perf_counter() - start

        timings[name].append(elapsed)

        results[name] = result

        print(f"{name}: {elapsed:.4f} seconds")


print("\nRESULT VALIDATION")

assert results["CSV"] == results["JSON"] == results["Parquet"]

print("All query results are identical")

print(results["CSV"])


print("\nFINAL PERFORMANCE COMPARISON")

for name, values in timings.items():

    print(f"{name}: {median(values):.4f} seconds")


for name, df in datasets.items():

    print(f"\n{name} EXECUTION PLAN")

    loan_query(df).explain()


spark.stop()