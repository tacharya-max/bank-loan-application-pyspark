from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RDD_Transformations") \
    .getOrCreate()

sc = spark.sparkContext

# 1. Read loan CSV as RDD
loan_rdd = sc.textFile("data/loan_applications.csv")

# Remove header
header = loan_rdd.first()

data_rdd = loan_rdd.filter(lambda line: line != header)

# 2. MAP: Extract loan status from each record
status_rdd = data_rdd.map(
    lambda line: line.split(",")[9]
)

print("Loan Statuses:", status_rdd.take(10))

# 3. FILTER: Select approved loans
approved_rdd = data_rdd.filter(
    lambda line: line.split(",")[9] == "Approved"
)

print("Approved Loans:", approved_rdd.count())

# 4. FLATMAP: Extract words from loan purpose
purpose_rdd = data_rdd.flatMap(
    lambda line: line.split(",")[6].split()
)

print("Loan Purpose Words:", purpose_rdd.take(20))

# 5. REDUCEBYKEY: Count loan applications by status

status_count_rdd = data_rdd.map(
    lambda line: (line.split(",")[9], 1)
).reduceByKey(
    lambda a, b: a + b
)

print("Loan Status Counts:", sorted(status_count_rdd.collect()))

spark.stop()