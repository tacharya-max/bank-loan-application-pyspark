# Project Design Decisions – Bank Loan Application

## 1. Why Distributed Processing?

A bank can receive hundreds of thousands or millions of loan applications.

As the dataset grows, processing everything on a single machine can become slow and may exceed available RAM.

Apache Spark can distribute data processing across multiple workers, making large-scale processing more manageable.

## 2. Main Dataset

Loan Applications – This is the main dataset because it contains applicant details, income, credit scores, loan amounts and loan statuses.

## 3. Data Quality Challenges

- Missing annual income
- Duplicate applications
- Inconsistent employment status formats
- Different date formats

## 4. Design Decisions

- Generate synthetic loan data using Python.
- Use random seed 42 for reproducibility.
- Keep record count configurable.
- Use CSV as the initial data source.
- Use PySpark to load and process the dataset.

## 5. Module 3 – Part A: DataFrame Basics

### Schema Design

- Use an explicit StructType schema instead of relying on inferSchema for predictable data types.
- Use StringType for applicant IDs because they are identifiers, not numerical values used for calculations.
- Use DecimalType for annual income and loan amounts to maintain financial precision.
- Allow nullable fields where source data may contain missing values.
- Normalize different application date formats using safe date parsing.

### Derived Columns

- Loan-to-income ratio: Calculate the requested loan amount relative to the applicant's annual income.
- Loan amount band: Categorize loans into Low, Medium and High based on the requested amount.
- Age group: Categorize applicants into Young, Middle and Senior groups.

### Business Question

Identify approved loan applications where the requested loan amount is greater than 500,000.

### Data Quality Validation

- Total loan records: 2042.
- Unique applicant IDs: 2000.
- Repeated applicant IDs: 42.
- Missing annual income values: 78.
- Missing employment status values: 28.
- Exact duplicate records: 0.
- Unparsed application dates: 0.
- Preserve the original dataset for future data cleaning operations.

## 6. Module 3 – Part B: Joins and Aggregations

### Reference Dataset

- Created loan_purpose_reference.csv as a reference dataset.
- The reference dataset contains loan purpose, purpose category and risk level.
- Use loan_purpose as the common joining key.

### Join Strategy

- Implemented Inner, Left, Right and Full Outer joins.
- Prefer Left Join for loan reporting because all loan applications should be retained even when reference information is unavailable.
- Missing reference information should appear as NULL rather than silently removing loan applications.
- Verified that the reference dataset contains no duplicate joining keys.

### Aggregation and Sorting

- Group loan applications by purpose category.
- Calculate total applications, total loan amount, average loan amount, average credit score, minimum loan amount and maximum loan amount in a single aggregation.
- Sort results by total loan amount in descending order and purpose category in ascending order.

### Join Validation

- Records before join: 2042.
- Records after join: 2042.
- Unmatched loan purposes: 0.
- No unintended row multiplication.
- Verified NULL behaviour using separate sample datasets containing unmatched records.

### Shuffle and Execution Plan

- Used explain("formatted") to inspect the physical execution plan.
- Disabled automatic broadcast joins in the validation script to demonstrate shuffle-based joins.
- Observed Exchange, Sort and SortMergeJoin operations in the physical plan.
- Shuffle-based joins redistribute data across partitions so that matching keys can be processed together.

## Module 4 - Part A: Spark SQL

### Temporary Views

Registered loan applications and loan purpose reference
DataFrames as temporary views to execute SQL queries
without requiring an external database.

### SQL Joins and Aggregations

Used SQL INNER JOIN, LEFT JOIN and LEFT ANTI JOIN
to combine loan applications with reference data.

Validation results:

- Original loan records: 2042
- Inner join records: 2042
- Left join records: 2042
- Unmatched records: 0

### SQL vs DataFrame API

Implemented the same category-wise aggregation using
both Spark SQL and the DataFrame API.

Both results were identical.

### Execution Plan Comparison

Both physical plans used equivalent operations:

- FileScan
- BroadcastHashJoin
- HashAggregate
- Exchange
- Sort
- AdaptiveSparkPlan

Spark selected only the required columns and used
a broadcast join for the small reference dataset.

Adaptive Query Execution combined small shuffle
partitions during execution.

### Design Decision

SQL is preferred for readable business reporting
and analytical queries.

The DataFrame API is preferred for reusable and
dynamic Python-based data processing pipelines.

Both use the same Spark optimization and execution
engine.

## Module 4 - Part B: Data Sources and File Formats

### Dataset Generation

- Increased the dataset size from 2042 to 204039 records.
- Generated 200000 original records and 4039 duplicate records.
- Generated identical datasets in CSV and JSON Lines formats.
- Preserved the original Module 3 dataset.
- Used configurable record counts and random seed 42.

### File Format Selection

Compared CSV, JSON and Parquet using the same dataset.

| Format | Records | File Size |
|--------|---------|-----------|
| CSV | 204039 | 14.23 MB |
| JSON | 204039 | 52.60 MB |
| Parquet | 204039 | 4.05 MB |

Parquet reduced storage usage by 71.58% compared
to CSV and approximately 92.30% compared to JSON.

Parquet is preferred for analytical workloads because
of columnar storage, compression and embedded schema.

### Performance Benchmarking

Executed the same query on all three formats to
calculate approved loan count and average loan amount.

Performed warm-up execution and three benchmark
rounds using median execution time.

| Format | Median Execution Time |
|--------|----------------------|
| CSV | 0.2926 seconds |
| JSON | 0.3653 seconds |
| Parquet | 0.1471 seconds |

All formats returned identical results:

- Approved loan applications: 68249
- Average loan amount: 771107.514264

Parquet was approximately 1.99 times as fast as CSV
and 2.48 times as fast as JSON in the local benchmark.

Actual performance depends on dataset size, hardware,
caching and query patterns.

### Column Pruning and Predicate Pushdown

- Used explain() to inspect physical execution plans.
- Observed that Spark selected only loan_amount and
  loan_status from the 11 available columns.
- Verified pushed filters for approved loan applications.
- Observed vectorized reading in Parquet with Batched: true.
- Parquet can avoid reading unnecessary column data
  and skip irrelevant row groups when possible.

### Partitioning Strategy

Selected loan_status as the partition column because
it has only three distinct values and is useful for
status-based loan reporting.

Partition distribution:

- Approved: 68249 records
- Rejected: 67767 records
- Pending: 68023 records

Generated four Parquet files in each partition folder.

Avoided partitioning by applicant_id because it has
200000 distinct values and could generate excessive
folders and small files.

### Partition Pruning

Verified PartitionFilters in the physical execution plan.

For approved loan queries, Spark selected the Approved
partition and excluded Rejected and Pending partitions.

Performance comparison:

- Normal Parquet: 0.1532 seconds
- Partitioned Parquet: 0.1349 seconds
- Execution time reduction: approximately 11.95%

Both datasets contained 204039 records and returned
identical query results.

### Reading Modes

Practiced malformed record handling using:

- PERMISSIVE: Replaced the invalid loan amount with NULL.
- DROPMALFORMED: Removed the malformed record.
- FAILFAST: Raised an exception during processing.

### Writing Modes

Verified the behaviour of different writing modes:

- overwrite: Replaced existing output.
- append: Added records to existing output.
- ignore: Skipped writing when output already existed.
- error: Raised an exception when output already existed.

### Final Design Decisions

- Use CSV and JSON for raw data ingestion.
- Prefer Parquet for analytical data storage.
- Use explicit schemas for raw data validation.
- Partition data using low-cardinality columns that
  are frequently used in filters.
- Avoid unnecessary partitions and small files.
- Validate record counts and query results after conversion.
- Exclude large generated datasets and Spark output
  from Git version control.

  ## Module 5 – Data Cleaning, UDFs and Window Functions

### Part A – Data Cleaning, Transformation and UDFs

#### 1. Data Inspection

- Used the large dataset containing 204,039 records.
- Identified missing income, missing employment status, duplicate records, inconsistent casing and mixed date formats.

#### 2. Missing Value Handling

- Retained missing annual income values instead of replacing them with artificial values.
- Added an `income_missing` flag to identify incomplete income information.
- Replaced missing employment status with `UNKNOWN`.
- Retained 5,984 unique records with missing income after deduplication.

#### 3. Data Deduplication

- Compared exact-row deduplication with business-key deduplication.
- Removed 4,039 duplicate records, resulting in 200,000 unique applications.
- Used `applicant_id` as the business key because the synthetic dataset contains one original application per applicant.
- In a real banking system, a unique application ID would be more appropriate.
- Validated that no duplicate applicant IDs remained.

#### 4. Data Standardization

- Used `trim()` and `upper()` to standardize employment status.
- Converted mixed date formats into a consistent DateType column using `try_to_date()` and `coalesce()`.

#### 5. Conditional Transformations

- Used `when()` and `otherwise()` to derive risk levels, loan amount bands and age groups.
- Calculated the loan-to-income ratio only when annual income was positive.
- Classification thresholds were selected for demonstration purposes and do not represent actual banking policies.

#### 6. Built-in Functions vs Python UDF

Compared identical risk classification logic on 200,000 records.

| Implementation | Median execution time |
|---|---:|
| Spark built-in functions | 0.5887 seconds |
| Python UDF | 1.6738 seconds |

- Python UDF execution took approximately 2.84 times as long.
- Both implementations produced identical results with zero mismatched records.
- The UDF execution plan contained `BatchEvalPython`, indicating additional Python execution overhead.
- Preferred built-in functions in the final pipeline because Spark can optimize their expressions more effectively.
- Benchmark results are specific to the current dataset and execution environment.

#### 7. Final Cleaning Pipeline

- Combined cleaning, deduplication and transformations into a single pipeline.
- Successfully passed all nine data quality checks.
- Saved 200,000 cleaned records with 16 columns in Parquet format.
- Preserved the original raw dataset.

Output: `data/output/cleaned_loans`

### Part B – Window Functions and Advanced Aggregations

#### 1. Ranking Functions

- Compared `row_number()`, `rank()` and `dense_rank()` using sample data containing ties.
- Used `Window.partitionBy()` to group applications by loan purpose.
- Used descending loan amount ordering for ranking.
- Added applicant ID as a deterministic tie-breaker for `row_number()`.
- Selected exactly three applications per loan purpose.
- Successfully validated 15 top applications across five loan purposes.

#### 2. Running Total and Moving Average

- Aggregated approved applications by loan purpose and application date.
- Generated 1,825 daily aggregated records.
- Used an explicit window frame from unbounded preceding to the current row for running totals.
- Used `rowsBetween(-2, 0)` for a three-row moving average.
- Used `rangeBetween(-2, 0)` with a numeric day column for a three-day value-based window.
- Demonstrated the difference between row-based and range-based frames using dates with gaps.
- Preserved all aggregated records after applying window functions.

Output: `data/output/window_aggregations`

#### 3. Monthly Comparisons

- Generated 60 monthly aggregated records across five loan purposes.
- Used `lag()` and `lead()` to access previous and next available monthly values.
- Calculated month-over-month growth percentages.
- Preserved NULL values when previous or next month data was unavailable.
- Protected growth calculations against division by zero.
- Identified 30 increasing trends, 25 decreasing trends and five records without previous month data.

Output: `data/output/window_comparisons`

#### 4. Final Validation and Reconciliation

- Independently verified top-three rankings using sorting and limit operations.
- Validated running totals and moving averages for all 365 days of the Home loan category.
- Verified lag, lead and growth calculations across all 60 monthly records.
- Reconciled original, daily and monthly approved loan counts.

Total approved applications: 66,897

| Processing stage | Total approved loan amount |
|---|---:|
| Original cleaned dataset | 51,594,123,766.00 |
| Daily aggregation | 51,594,123,766.00 |
| Monthly aggregation | 51,594,123,766.00 |

All final window validations passed successfully.

#### 5. Key Design Decisions

- Preferred built-in Spark functions over unnecessary Python UDFs.
- Used Parquet as the intermediate analytical storage format.
- Used `row_number()` when an exact number of records was required per group.
- Used window functions when calculations needed to preserve individual rows.
- Used explicit window frames to ensure predictable calculations.
- Used Decimal arithmetic for financial validation.
- Limited `collect()` operations to small validation datasets.
- Kept generated datasets and analytical outputs outside Git tracking.