from time import perf_counter
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from loan_schema import LOAN_SCHEMA


spark = SparkSession.builder \
    .appName("Loan UDF Benchmark") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")


# Read dataset
df = spark.read.csv(
    "data/large/loan_applications.csv",
    header=True,
    schema=LOAN_SCHEMA
).dropDuplicates().select(
    "applicant_id",
    "credit_score"
)

df.cache()

print("\nTotal Records:", df.count())


# 1. Built-in function
builtin_df = df.withColumn(
    "risk_level",
    F.when(F.col("credit_score").isNull(), "Unknown")
     .when(F.col("credit_score") >= 750, "Low")
     .when(F.col("credit_score") >= 650, "Medium")
     .otherwise("High")
)


# 2. Python UDF
@F.udf(returnType="string", useArrow=False)
def classify_risk(score):

    if score is None:
        return "Unknown"

    if score >= 750:
        return "Low"

    if score >= 650:
        return "Medium"

    return "High"


udf_df = df.withColumn(
    "risk_level",
    classify_risk("credit_score")
)


# 3. Benchmark function
def benchmark(dataframe):

    # Warm-up execution
    dataframe.groupBy("risk_level").count().collect()

    times = []

    for _ in range(5):

        start = perf_counter()

        result = dataframe.groupBy(
            "risk_level"
        ).count().collect()

        times.append(perf_counter() - start)

    print("Execution Times:", [
        round(t, 4) for t in times
    ])

    return median(times), result


# 4. Compare execution time
print("\nRunning Built-in Benchmark:")

builtin_time, builtin_result = benchmark(builtin_df)


print("\nRunning Python UDF Benchmark:")

udf_time, udf_result = benchmark(udf_df)


print("\nBuilt-in Result:")
print(builtin_result)

print("\nPython UDF Result:")
print(udf_result)


print("\nPerformance Comparison:")

print(f"Built-in Time: {builtin_time:.4f} seconds")

print(f"Python UDF Time: {udf_time:.4f} seconds")

print(
    f"UDF / Built-in Time Ratio: "
    f"{udf_time / builtin_time:.2f}x"
)


# 5. Validate both implementations
comparison = builtin_df.select(
    F.col("risk_level").alias("builtin_risk"),
    classify_risk("credit_score").alias("udf_risk")
)


mismatch_count = comparison.filter(
    ~F.col("builtin_risk").eqNullSafe(
        F.col("udf_risk")
    )
).count()


print("\nMismatched Records:", mismatch_count)

assert mismatch_count == 0, "Risk classification mismatch!"

print("Validation Passed!")


# 6. Compare execution plans
print("\nBuilt-in Execution Plan:")

builtin_df.groupBy("risk_level").count().explain()


print("\nPython UDF Execution Plan:")

udf_df.groupBy("risk_level").count().explain()


# Release cached data
df.unpersist()

spark.stop()