import sys
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

TOTAL_RECORDS = int(sys.argv[1]) if len(sys.argv) > 1 else 2000


BASE_DIR = Path(__file__).resolve().parent.parent
OUTPUT_FILE = BASE_DIR / "data" / "loan_applications.csv"

employment_types = ["Salaried", "Self-Employed", "Business"]
loan_purposes = ["Home", "Car", "Education", "Personal", "Business"]
loan_statuses = ["Approved", "Rejected", "Pending"]

OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)

with open(OUTPUT_FILE, "w", newline="") as file:
    writer = csv.writer(file)

    writer.writerow([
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
    ])

    for i in range(1, TOTAL_RECORDS + 1):

        income = random.randint(200000, 2000000)
        employment = random.choice(employment_types)

        application_date = date(2025, 1, 1) + timedelta(
            days=random.randint(0, 364)
        )

        # Add realistic missing values
        if random.random() < 0.03:
            income = ""

        # Add inconsistent employment formats
        if random.random() < 0.02:
            employment = employment.lower()

        if random.random() < 0.02:
            employment = ""

        # Add inconsistent date formats
        formatted_date = application_date.isoformat()

        if random.random() < 0.02:
            formatted_date = application_date.strftime("%d-%m-%Y")

        writer.writerow([
            i,
            random.randint(21, 65),
            income,
            employment,
            random.randint(300, 850),
            random.randint(50000, 1500000),
            random.choice(loan_purposes),
            random.choice([12, 24, 36, 48, 60]),
            formatted_date,
            random.choice(loan_statuses),
            random.choice(["Yes", "No"])
        ])

        # Add some duplicate applications
        if random.random() < 0.02:
            writer.writerow([
                i,
                random.randint(21, 65),
                income,
                employment,
                random.randint(300, 850),
                random.randint(50000, 1500000),
                random.choice(loan_purposes),
                random.choice([12, 24, 36, 48, 60]),
                formatted_date,
                random.choice(loan_statuses),
                random.choice(["Yes", "No"])
            ])

print("Loan dataset generated successfully!")
print(f"File: {OUTPUT_FILE}")
