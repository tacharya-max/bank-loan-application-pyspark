
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Join Validation") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

loans = spark.createDataFrame([
    (1, "Home"),
    (2, "Car"),
    (3, "Medical")
], ["applicant_id", "loan_purpose"])

reference = spark.createDataFrame([
    ("Home", "Low"),
    ("Car", "Medium"),
    ("Education", "High")
], ["loan_purpose", "risk_level"])

print("\nLOAN DATA")
loans.show()

print("\nREFERENCE DATA")
reference.show()

for join_type in ["inner", "left", "right", "full_outer"]:

    result = loans.join(
        reference,
        on="loan_purpose",
        how=join_type
    )

    print(f"\n{join_type.upper()} JOIN")
    print("Total rows:", result.count())
    result.show()

# Disable automatic broadcast for shuffle demonstration
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)

print("\nJOIN EXECUTION PLAN")

loans.join(
    reference,
    on="loan_purpose",
    how="inner"
).explain("formatted")

spark.stop()
