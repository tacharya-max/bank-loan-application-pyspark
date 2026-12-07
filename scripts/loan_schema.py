
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    DecimalType
)

LOAN_SCHEMA = StructType([
    StructField("applicant_id", StringType(), False),
    StructField("age", IntegerType(), True),
    StructField("annual_income", DecimalType(12, 2), True),
    StructField("employment_status", StringType(), True),
    StructField("credit_score", IntegerType(), True),
    StructField("loan_amount", DecimalType(12, 2), True),
    StructField("loan_purpose", StringType(), True),
    StructField("loan_term", IntegerType(), True),
    StructField("application_date", StringType(), True),
    StructField("loan_status", StringType(), True),
    StructField("default_status", StringType(), True)
])
