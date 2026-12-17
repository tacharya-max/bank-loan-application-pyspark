from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


BASE_DIR = Path(__file__).resolve().parent.parent

LOAN_FILE = BASE_DIR / "data/large/loan_applications.csv"

REFERENCE_FILE = BASE_DIR / "data/loan_purpose_reference.csv"


spark = (
    SparkSession.builder
    .appName("Module 7 - Broadcast Threshold")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.adaptive.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


loans = spark.read.csv(
    str(LOAN_FILE),
    header=True,
    inferSchema=True
)

reference = spark.read.csv(
    str(REFERENCE_FILE),
    header=True,
    inferSchema=True
)


print("\nReference File Size:", REFERENCE_FILE.stat().st_size, "bytes")

print(
    "Initial Threshold:",
    spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
)


def test_threshold(threshold, manual=False):

    spark.conf.set(
        "spark.sql.autoBroadcastJoinThreshold",
        str(threshold)
    )

    print("\n" + "=" * 60)

    print("Threshold:", threshold)
    print("Manual Broadcast:", manual)

    right_table = (
        F.broadcast(reference)
        if manual
        else reference
    )

    result = loans.join(
        right_table,
        on="loan_purpose",
        how="inner"
    )

    plan = result._jdf.queryExecution().executedPlan().toString()

    if "BroadcastHashJoin" in plan:

        print("Join Strategy: BroadcastHashJoin")

    elif "SortMergeJoin" in plan:

        print("Join Strategy: SortMergeJoin")

    else:

        print("Join Strategy: Other")

    print("\nExecution Plan:")

    result.explain()

    print("\nJoined Records:", result.count())


test_threshold(-1)


test_threshold(1)


test_threshold(10 * 1024 * 1024)


test_threshold(-1, manual=True)


print("\nAll threshold tests completed.")

spark.stop()