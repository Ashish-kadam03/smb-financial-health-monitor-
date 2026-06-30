"""
SMB Financial Transaction Data Generator
Generates ~15,000 realistic but DIRTY transactions over 2 years.
Intentional issues injected for ETL pipeline practice:
  - Missing values
  - Duplicates
  - Outliers / amount spikes
  - Inconsistent category casing
  - Amount stored as string with currency symbol
  - Future-dated transactions
  - Sign errors (negative income, positive expense)
"""

import pandas as pd
import numpy as np
import random
from faker import Faker
from datetime import datetime, timedelta
import os

fake = Faker("en_IN")
random.seed(42)
np.random.seed(42)

# ─────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────
START_DATE = datetime(2023, 1, 1)
END_DATE   = datetime(2024, 12, 31)
TARGET_ROWS = 15000

OUTPUT_DIR = "/home/claude/data"
os.makedirs(OUTPUT_DIR, exist_ok=True)

# ─────────────────────────────────────────────
# BUSINESS CATEGORIES
# ─────────────────────────────────────────────
INCOME_CATEGORIES = ["Sales Revenue", "Service Income", "Consulting Fees",
                     "Interest Income", "Rental Income", "Other Income"]

EXPENSE_CATEGORIES = ["Rent", "Salaries", "Utilities", "Inventory Purchase",
                      "Marketing", "Travel", "Office Supplies", "Maintenance",
                      "Insurance", "Taxes", "Software Subscriptions", "Miscellaneous"]

# Dirty variants (inconsistent casing/spelling)
DIRTY_INCOME = ["sales revenue", "SALES REVENUE", "Sales revenue",
                "service income", "SERVICE INCOME", "Consulting fees",
                "consulting fees", "Other income", "OTHER INCOME"]

DIRTY_EXPENSE = ["rent", "RENT", "Rent ", " Salaries", "salaries",
                 "SALARIES", "utilities", "UTILITIES", "inventory purchase",
                 "Inventory purchase", "marketing", "MARKETING",
                 "Travel ", "office supplies", "OFFICE SUPPLIES",
                 "maintainance",   # intentional typo
                 "Maintanence",    # intentional typo
                 "insurence",      # intentional typo
                 "taxes", "TAXES", "software subscriptions",
                 "miscellaneous", "MISCELLANEOUS"]

# ─────────────────────────────────────────────
# AMOUNT RANGES (INR) per category
# ─────────────────────────────────────────────
AMOUNT_RANGES = {
    "Sales Revenue":          (50_000,  8_00_000),
    "Service Income":         (20_000,  3_00_000),
    "Consulting Fees":        (15_000,  2_00_000),
    "Interest Income":        (500,     10_000),
    "Rental Income":          (10_000,  50_000),
    "Other Income":           (1_000,   20_000),
    "Rent":                   (30_000,  1_50_000),
    "Salaries":               (1_00_000,10_00_000),
    "Utilities":              (5_000,   40_000),
    "Inventory Purchase":     (20_000,  5_00_000),
    "Marketing":              (10_000,  2_00_000),
    "Travel":                 (2_000,   50_000),
    "Office Supplies":        (1_000,   20_000),
    "Maintenance":            (3_000,   80_000),
    "Insurance":              (5_000,   60_000),
    "Taxes":                  (10_000,  3_00_000),
    "Software Subscriptions": (2_000,   30_000),
    "Miscellaneous":          (500,     15_000),
}

PAYMENT_METHODS = ["UPI", "Bank Transfer", "Cash", "Cheque", "Credit Card", "Debit Card"]
VENDORS = [fake.company() for _ in range(60)]
CUSTOMERS = [fake.name() for _ in range(80)]

# ─────────────────────────────────────────────
# HELPER: random date in range
# ─────────────────────────────────────────────
def random_date(start, end):
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))

# ─────────────────────────────────────────────
# HELPER: seasonal multiplier (higher in Q4, dip in Q1)
# ─────────────────────────────────────────────
def seasonal_factor(date):
    month = date.month
    factors = {1:0.8, 2:0.85, 3:0.9, 4:1.0, 5:1.0, 6:0.95,
               7:0.9, 8:0.95, 9:1.0, 10:1.1, 11:1.2, 12:1.3}
    return factors.get(month, 1.0)

# ─────────────────────────────────────────────
# GENERATE ONE CLEAN TRANSACTION
# ─────────────────────────────────────────────
def make_transaction(txn_id, date):
    is_income = random.random() < 0.40   # 40% income, 60% expense

    if is_income:
        category = random.choice(INCOME_CATEGORIES)
        txn_type = "Income"
        party = random.choice(CUSTOMERS)
    else:
        category = random.choice(EXPENSE_CATEGORIES)
        txn_type = "Expense"
        party = random.choice(VENDORS)

    lo, hi = AMOUNT_RANGES.get(category, (1000, 50000))
    amount  = round(random.uniform(lo, hi) * seasonal_factor(date), 2)

    return {
        "transaction_id":  f"TXN{txn_id:06d}",
        "date":            date.strftime("%Y-%m-%d"),
        "type":            txn_type,
        "category":        category,
        "amount":          amount,
        "payment_method":  random.choice(PAYMENT_METHODS),
        "party_name":      party,
        "description":     fake.bs().capitalize(),
        "branch":          random.choice(["Mumbai HQ", "Pune Branch", "Nashik Branch"]),
        "created_by":      fake.name(),
    }

# ─────────────────────────────────────────────
# GENERATE CLEAN BASE DATASET
# ─────────────────────────────────────────────
print("Generating clean base transactions...")
transactions = []
txn_id = 1

# Weight toward weekdays (business days)
date_pool = []
d = START_DATE
while d <= END_DATE:
    weight = 1 if d.weekday() >= 5 else 3   # weekdays 3x more likely
    date_pool.extend([d] * weight)
    d += timedelta(days=1)

for _ in range(TARGET_ROWS):
    date = random.choice(date_pool)
    transactions.append(make_transaction(txn_id, date))
    txn_id += 1

df = pd.DataFrame(transactions)
df = df.sort_values("date").reset_index(drop=True)
print(f"  Clean rows: {len(df)}")

# ─────────────────────────────────────────────
# INJECT DIRTY DATA
# ─────────────────────────────────────────────
print("Injecting dirty data...")
dirty_df = df.copy()

total = len(dirty_df)

# 1. MISSING VALUES (~4% of rows across random columns)
missing_cols = ["category", "amount", "payment_method", "party_name", "description"]
for col in missing_cols:
    miss_idx = dirty_df.sample(frac=0.008).index
    dirty_df.loc[miss_idx, col] = np.nan
print(f"  Missing values injected")

# 2. DUPLICATES (~2% of rows duplicated)
dup_rows = dirty_df.sample(frac=0.02)
dirty_df = pd.concat([dirty_df, dup_rows], ignore_index=True)
print(f"  Duplicates injected: {len(dup_rows)} rows")

# 3. OUTLIER AMOUNTS (~1% — 10x to 50x normal amount)
outlier_idx = dirty_df.sample(frac=0.01).index
dirty_df.loc[outlier_idx, "amount"] = dirty_df.loc[outlier_idx, "amount"] * random.uniform(10, 50)
print(f"  Outliers injected")

# 4. INCONSISTENT CATEGORY CASING (~8% of rows)
incon_idx = dirty_df.sample(frac=0.08).index
def dirty_category(cat):
    if pd.isna(cat):
        return cat
    variants = [cat.lower(), cat.upper(), cat.title(), cat.swapcase(), cat + " "]
    return random.choice(variants)
dirty_df.loc[incon_idx, "category"] = dirty_df.loc[incon_idx, "category"].apply(dirty_category)
print(f"  Inconsistent casing injected")

# 5. AMOUNT AS STRING WITH CURRENCY SYMBOL (~5% of rows)
dirty_df["amount"] = dirty_df["amount"].astype(object)  # allow mixed types
str_idx = dirty_df.sample(frac=0.05).index
def amount_to_string(amt):
    if pd.isna(amt):
        return amt
    return f"₹ {amt:,.2f}"
dirty_df.loc[str_idx, "amount"] = dirty_df.loc[str_idx, "amount"].apply(amount_to_string)
print(f"  Currency string amounts injected")

# 6. FUTURE-DATED TRANSACTIONS (~0.5%)
future_idx = dirty_df.sample(frac=0.005).index
future_dates = [(datetime.now() + timedelta(days=random.randint(1, 90))).strftime("%Y-%m-%d")
                for _ in range(len(future_idx))]
dirty_df.loc[future_idx, "date"] = future_dates
print(f"  Future dates injected")

# 7. SIGN ERRORS — negative income, positive expense (~1%)
sign_idx = dirty_df.sample(frac=0.01).index
def flip_sign(row):
    try:
        val = float(str(row["amount"]).replace("₹","").replace(",","").strip())
        return -abs(val) if row["type"] == "Income" else abs(val)
    except:
        return row["amount"]
dirty_df.loc[sign_idx, "amount"] = dirty_df.loc[sign_idx].apply(flip_sign, axis=1)
print(f"  Sign errors injected")

# 8. WRONG DATE FORMAT (~2%)
fmt_idx = dirty_df.sample(frac=0.02).index
def mangle_date(d):
    try:
        dt = datetime.strptime(str(d), "%Y-%m-%d")
        fmt = random.choice(["%d/%m/%Y", "%m-%d-%Y", "%d-%b-%Y"])
        return dt.strftime(fmt)
    except:
        return d
dirty_df.loc[fmt_idx, "date"] = dirty_df.loc[fmt_idx, "date"].apply(mangle_date)
print(f"  Mixed date formats injected")

# Shuffle so dirty rows aren't all at the bottom
dirty_df = dirty_df.sample(frac=1, random_state=42).reset_index(drop=True)

# ─────────────────────────────────────────────
# SAVE
# ─────────────────────────────────────────────
out_path = f"{OUTPUT_DIR}/smb_transactions_raw.csv"
dirty_df.to_csv(out_path, index=False)
print(f"\n✅ Raw dirty dataset saved → {out_path}")
print(f"   Total rows  : {len(dirty_df):,}")
print(f"   Date range  : {START_DATE.date()} to {END_DATE.date()}")
print(f"   Columns     : {list(dirty_df.columns)}")

# ─────────────────────────────────────────────
# QUICK DIRTY DATA SUMMARY REPORT
# ─────────────────────────────────────────────
print("\n── Dirty Data Summary ──────────────────────────")
print(f"  Missing values per column:")
for col in dirty_df.columns:
    n = dirty_df[col].isna().sum()
    if n > 0:
        print(f"    {col:<22}: {n:>5} ({n/len(dirty_df)*100:.1f}%)")

dup_count = dirty_df.duplicated(subset=["transaction_id"]).sum()
print(f"  Duplicate transaction_ids : {dup_count}")

str_amt = dirty_df["amount"].apply(lambda x: isinstance(x, str) and "₹" in str(x)).sum()
print(f"  String-formatted amounts  : {str_amt}")

try:
    numeric_amt = pd.to_numeric(
        dirty_df["amount"].apply(lambda x: str(x).replace("₹","").replace(",","").strip()),
        errors="coerce"
    )
    neg_income = ((dirty_df["type"] == "Income") & (numeric_amt < 0)).sum()
    print(f"  Negative income entries   : {neg_income}")
except:
    pass

print("─────────────────────────────────────────────────")
print("\nNext step → run etl.py to clean this dataset ✅")
