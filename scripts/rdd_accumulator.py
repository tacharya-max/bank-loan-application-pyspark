
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LoanRDD-Accumulator") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("data/loan_applications.csv")

header = rdd.first()

data_rdd = rdd.filter(lambda line: line != header)

invalid_records = sc.accumulator(0)

def validate_record(line):

    fields = line.split(",")

    if len(fields) != 11:
        invalid_records.add(1)
        return False

    try:
        age = int(fields[1])
        income = float(fields[2])
        credit_score = int(fields[4])

        if age <= 0 or income <= 0 or credit_score <= 0:
            invalid_records.add(1)
            return False

        return True

    except (ValueError, TypeError):
        invalid_records.add(1)
        return False


valid_rdd = data_rdd.filter(validate_record)

print("Valid records:", valid_rdd.count())

print("Invalid records:", invalid_records.value)

spark.stop()
