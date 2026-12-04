
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("LoanRDD-Broadcast") \
    .master("local[*]") \
    .getOrCreate()

sc = spark.sparkContext

rdd = sc.textFile("data/loan_applications.csv")

header = rdd.first()

data_rdd = rdd.filter(lambda line: line != header)

# Small lookup dictionary
status_lookup = {
    "Approved": "Loan Accepted",
    "Rejected": "Loan Declined",
    "Pending": "Under Review"
}

# Broadcast to executors
broadcast_lookup = sc.broadcast(status_lookup)

def enrich_record(line):
    fields = line.split(",")

    status = fields[9]

    description = broadcast_lookup.value.get(
        status,
        "Unknown Status"
    )

    return (
        fields[0],
        status,
        description
    )

enriched_rdd = data_rdd.map(enrich_record)

print("Enriched loan records:")
for record in enriched_rdd.take(10):
    print(record)

broadcast_lookup.unpersist()

spark.stop()
