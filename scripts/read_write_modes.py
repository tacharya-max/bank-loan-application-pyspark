from pathlib import Path

from pyspark.sql import SparkSession


BASE_DIR = Path(__file__).resolve().parents[1]

OUTPUT_DIR = BASE_DIR / "data/output/modes_demo"

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CSV_PATH = OUTPUT_DIR / "malformed_loans.csv"

WRITE_PATH = OUTPUT_DIR / "write_test"


spark = (
    SparkSession.builder
    .appName("Module4-Read-Write-Modes")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")


CSV_PATH.write_text(
    "applicant_id,loan_amount\n"
    "1,50000\n"
    "2,invalid_amount\n"
    "3,75000\n"
)


schema = "applicant_id INT, loan_amount INT"


for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"]:

    print(f"\nREAD MODE: {mode}")

    try:

        df = (
            spark.read
            .option("header", True)
            .option("mode", mode)
            .schema(schema)
            .csv(str(CSV_PATH))
        )

        df.show()

    except Exception:

        print("Malformed record detected. Reading failed.")


df = spark.createDataFrame(
    [(1, 50000), (2, 75000)],
    ["applicant_id", "loan_amount"]
)


print("\nWRITE MODE: OVERWRITE")

df.write.mode("overwrite").parquet(str(WRITE_PATH))

print("Records:", spark.read.parquet(str(WRITE_PATH)).count())


print("\nWRITE MODE: APPEND")

df.write.mode("append").parquet(str(WRITE_PATH))

print("Records:", spark.read.parquet(str(WRITE_PATH)).count())


print("\nWRITE MODE: IGNORE")

df.write.mode("ignore").parquet(str(WRITE_PATH))

print("Records:", spark.read.parquet(str(WRITE_PATH)).count())


print("\nWRITE MODE: ERROR")

try:

    df.write.mode("error").parquet(str(WRITE_PATH))

except Exception:

    print("Output already exists. Writing failed.")


print("\nWRITE MODE: OVERWRITE AGAIN")

df.write.mode("overwrite").parquet(str(WRITE_PATH))

print("Records:", spark.read.parquet(str(WRITE_PATH)).count())


spark.stop()