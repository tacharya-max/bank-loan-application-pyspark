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