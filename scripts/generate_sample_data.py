"""
Generate a small sample of PaySim-style data for testing when full dataset is unavailable.

Run: python scripts/generate_sample_data.py
"""

import csv
import random
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_PATH = PROJECT_ROOT / "data" / "samples" / "sample_transactions.csv"

# PaySim transaction types
TYPES = ["PAYMENT", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT"]

# Sample accounts
def make_account(prefix: str, i: int) -> str:
    return f"{prefix}{i:08d}"


def generate_sample(num_rows: int = 5000, fraud_ratio: float = 0.001) -> None:
    """Generate sample PaySim-style CSV."""
    SAMPLE_PATH.parent.mkdir(parents=True, exist_ok=True)

    accounts = [make_account("C", i) for i in range(100)] + [
        make_account("M", i) for i in range(20)
    ]

    with open(SAMPLE_PATH, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "step", "type", "amount", "nameOrig", "oldbalanceOrg", "newbalanceOrig",
            "nameDest", "oldbalanceDest", "newbalanceDest", "isFraud", "isFlaggedFraud",
        ])

        for i in range(num_rows):
            step = 1 + (i // 100)
            txn_type = random.choice(TYPES)
            amount = round(random.uniform(1, 50000), 2)
            orig = random.choice(accounts)
            dest = random.choice([a for a in accounts if a != orig])

            old_org = random.uniform(0, 100000)
            new_org = max(0, old_org - amount) if txn_type in ("PAYMENT", "TRANSFER", "CASH_OUT", "DEBIT") else old_org + amount

            old_dest = random.uniform(0, 100000)
            new_dest = old_dest + amount if txn_type in ("TRANSFER", "CASH_IN") else old_dest

            is_fraud = 1 if random.random() < fraud_ratio else 0
            is_flagged = 1 if is_fraud and amount > 200000 else 0

            writer.writerow([
                step, txn_type, amount, orig, round(old_org, 2), round(new_org, 2),
                dest, round(old_dest, 2), round(new_dest, 2), is_fraud, is_flagged,
            ])

    print(f"Generated {num_rows} rows at {SAMPLE_PATH}")


if __name__ == "__main__":
    generate_sample()
