import argparse
import csv
import json
import random

from datetime import date, timedelta
from pathlib import Path


random.seed(42)

parser = argparse.ArgumentParser()

parser.add_argument("--rows", type=int, default=200000)
parser.add_argument("--skewed", action="store_true")

args = parser.parse_args()

TOTAL_RECORDS = args.rows

BASE_DIR = Path(__file__).resolve().parent.parent

OUTPUT_DIR = BASE_DIR / "data" / (
    "skewed" if args.skewed else "large"
)

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CSV_FILE = OUTPUT_DIR / "loan_applications.csv"
JSON_FILE = OUTPUT_DIR / "loan_applications.json"


employment_types = ["Salaried", "Self-Employed", "Business"]

loan_purposes = ["Home", "Car", "Education", "Personal", "Business"]

loan_statuses = ["Approved", "Rejected", "Pending"]


FIELDS = [
    "applicant_id",
    "age",
    "annual_income",
    "employment_status",
    "credit_score",
    "loan_amount",
    "loan_purpose",
    "loan_term",
    "application_date",
    "loan_status",
    "default_status"
]


def generate_record(i):

    income = random.randint(200000, 2000000)
    employment = random.choice(employment_types)

    application_date = date(2025, 1, 1) + timedelta(
        days=random.randint(0, 364)
    )

    
    if random.random() < 0.03:
        income = None

    
    if random.random() < 0.02:
        employment = employment.lower()

    if random.random() < 0.02:
        employment = None

    
    formatted_date = application_date.isoformat()

    if random.random() < 0.02:
        formatted_date = application_date.strftime("%d-%m-%Y")

    return {
        "applicant_id": str(i),
        "age": random.randint(21, 65),
        "annual_income": income,
        "employment_status": employment,
        "credit_score": random.randint(300, 850),
        "loan_amount": random.randint(50000, 1500000),
        
        "loan_purpose": (
            random.choices(
                loan_purposes,
                weights=[3, 3, 3, 88, 3],
                k=1
            )[0]
            if args.skewed
            else random.choice(loan_purposes)
        ),

        "loan_term": random.choice([12, 24, 36, 48, 60]),
        "application_date": formatted_date,
        "loan_status": random.choice(loan_statuses),
        "default_status": random.choice(["Yes", "No"])
    }


duplicate_count = 0

with open(CSV_FILE, "w", newline="") as csv_file, \
     open(JSON_FILE, "w") as json_file:

    writer = csv.DictWriter(csv_file, fieldnames=FIELDS)

    writer.writeheader()

    for i in range(1, TOTAL_RECORDS + 1):

        record = generate_record(i)

        writer.writerow(record)

        json_file.write(json.dumps(record) + "\n")

        
        if random.random() < 0.02:

            writer.writerow(record)

            json_file.write(json.dumps(record) + "\n")

            duplicate_count += 1


print("\nLoan datasets generated successfully!")

print("Dataset type:", "Skewed" if args.skewed else "Normal")

print("Original records:", TOTAL_RECORDS)
print("Duplicate records:", duplicate_count)
print("Total records:", TOTAL_RECORDS + duplicate_count)

print("CSV file:", CSV_FILE)
print("JSON file:", JSON_FILE)

print(f"CSV size: {CSV_FILE.stat().st_size / 1024**2:.2f} MB")
print(f"JSON size: {JSON_FILE.stat().st_size / 1024**2:.2f} MB")