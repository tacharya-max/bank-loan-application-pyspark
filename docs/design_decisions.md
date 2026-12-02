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