from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("RDD_Creation") \
    .getOrCreate()

sc = spark.sparkContext

numbers = [10, 20, 30, 40, 50]

numbers_rdd = sc.parallelize(numbers)

print("Numbers RDD:", numbers_rdd.collect())
print("Numbers Partitions:", numbers_rdd.getNumPartitions())

loan_rdd = sc.textFile("data/loan_applications.csv")

print("Total Loan Records (including header):", loan_rdd.count())
print("First Loan Record:", loan_rdd.first())
print("Loan File Partitions:", loan_rdd.getNumPartitions())

spark.stop()