"""
SMB Financial Health Monitor — ETL Pipeline
============================================
We build this stage by stage:
  Stage 1 — EXTRACT   : Read raw CSV, profile it, log everything
  Stage 2 — CLEAN     : Fix every dirty issue (coming next)
  Stage 3 — VALIDATE  : Apply business rules
  Stage 4 — TRANSFORM : Build summary tables
  Stage 5 — LOAD      : Save clean CSVs (MySQL later)
"""

import pandas as pd
import numpy as np
import logging
import os
from datetime import datetime

# ==========================================================
# CONFIG — all file paths and settings live HERE, at the top
# Never hardcode paths inside functions.
# If the file moves, you change it in ONE place only.
# ==========================================================
RAW_PATH   = "smb_transactions_raw.csv"
CLEAN_PATH = "smb_transactions_clean.csv"
LOG_DIR    = "logs"

# ==========================================================
# LOGGING SETUP
# We use logging instead of print() because:
#   1. Every message is timestamped automatically
#   2. Logs are saved to a file — permanent record
#   3. You can filter by level: INFO, WARNING, ERROR
#   4. In real companies, no one uses print() in pipelines
# ==========================================================
os.makedirs(LOG_DIR, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,

    # Format: "2024-01-15 10:32:01 | INFO | Reading file..."
    format="%(asctime)s | %(levelname)s | %(message)s",

    handlers=[
        # Handler 1: write to a dated log file
        logging.FileHandler(
            f"{LOG_DIR}/etl_{datetime.now().strftime('%Y%m%d')}.log"
        ),
        # Handler 2: also print to terminal so you can watch live
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)
# __name__ = the name of this file/module ("etl")
# This means if you import this module elsewhere, logs still
# correctly identify where they came from.


# ==========================================================
# STAGE 1 — EXTRACT
# ==========================================================
def extract(filepath: str) -> pd.DataFrame:
    """
    Read the raw CSV and return a DataFrame.

    Rules of Extract:
      - Read the file exactly as-is (dtype=str)
      - Profile what we found (nulls, duplicates, shape)
      - Log everything
      - Do NOT modify a single value — that's Clean's job

    Why return the DataFrame?
      So the next stage (clean) can receive it as input.
      Each function takes data in, does its job, passes data out.
      This is called a pipeline pattern.
    """
    log.info("=" * 55)
    log.info("STAGE 1 — EXTRACT")
    log.info("=" * 55)

    # -- Read CSV ------------------------------------------
    # dtype=str means: read EVERY column as plain text.
    # Why? Our amount column has a mix of numbers (50000.0)
    # and strings ("Rs. 1,200.00"). If pandas tries to auto-
    # detect the type, it will fail or silently drop values.
    # We take control: read raw, convert types ourselves later.
    log.info(f"Reading: {filepath}")
    df = pd.read_csv(filepath, dtype=str)

    # -- Shape --------------------------------------------─
    # df.shape -> (rows, columns)  e.g. (15300, 10)
    # The :, format adds comma separators -> "15,300"
    rows, cols = df.shape
    log.info(f"Raw shape : {rows:,} rows × {cols} columns")
    log.info(f"Columns   : {list(df.columns)}")

    # -- Missing values ------------------------------------
    # df.isnull() -> True/False DataFrame for every cell
    # .sum()      -> count Trues per column
    # We then filter to only columns that HAVE nulls
    log.info("-- Missing values per column:")
    nulls = df.isnull().sum()
    has_nulls = nulls[nulls > 0]  # only show columns with missing data
    if has_nulls.empty:
        log.info("  None found [OK]")
    else:
        for col, count in has_nulls.items():
            pct = count / len(df) * 100
            # :<22 = left-align in 22-char wide field (makes it neat)
            # :>5  = right-align count in 5-char wide field
            log.info(f"  {col:<22}: {count:>5} missing ({pct:.1f}%)")

    # -- Duplicates ----------------------------------------
    # df.duplicated(subset=["transaction_id"])
    #   -> returns True for every row where transaction_id
    #     has already appeared in a previous row
    # We check ONLY transaction_id — not all columns —
    # because two rows CAN have the same amount/date/category
    # but can NEVER share the same unique transaction ID.
    dup_count = df.duplicated(subset=["transaction_id"]).sum()
    log.info(f"-- Duplicate transaction_ids : {dup_count:,}")

    # -- Unique values check (useful for category column) --
    # This shows us how many distinct categories exist,
    # including all the dirty variants (RENT, rent, Rent)
    if "category" in df.columns:
        unique_cats = df["category"].nunique()
        log.info(f"-- Unique categories (raw)  : {unique_cats}")
        # Show top 10 most frequent category values
        top_cats = df["category"].value_counts().head(10)
        log.info("   Top 10 category values:")
        for val, cnt in top_cats.items():
            log.info(f"     '{val}' -> {cnt} rows")

    # -- Sample of messy amounts --------------------------─
    # Show a few rows where amount contains "Rs." symbol
    # This confirms our dirty data injection worked
    if "amount" in df.columns:
        str_amounts = df[df["amount"].str.contains("Rs.", na=False)]["amount"].head(5)
        if not str_amounts.empty:
            log.info(f"-- Sample string-format amounts (first 5):")
            for val in str_amounts:
                log.info(f"     '{val}'")

    log.info(f"EXTRACT complete [OK]  ({rows:,} rows loaded)")
    log.info("")  # blank line separator in log
    return df


# ==========================================================
# STAGE 2 — CLEAN
# ==========================================================

# -- Typo correction map ----------------------------------─
# After .str.title(), typos will look like this:
# "maintainance" -> "Maintainance", "insurence" -> "Insurence"
# We map each bad spelling to the correct one.
# This dictionary lives outside the function because it's
# config — business knowledge, not logic.
TYPO_MAP = {
    "Maintainance": "Maintenance",
    "Maintanence":  "Maintenance",
    "Insurence":    "Insurance",
}

# -- Valid category master list ----------------------------
# After cleaning, any category NOT in this list is suspicious.
# We'll flag or remap those to "Uncategorized".
VALID_CATEGORIES = {
    # Income
    "Sales Revenue", "Service Income", "Consulting Fees",
    "Interest Income", "Rental Income", "Other Income",
    # Expense
    "Rent", "Salaries", "Utilities", "Inventory Purchase",
    "Marketing", "Travel", "Office Supplies", "Maintenance",
    "Insurance", "Taxes", "Software Subscriptions", "Miscellaneous",
}


def clean(df: pd.DataFrame) -> pd.DataFrame:
    """
    Fix every data quality issue in the raw DataFrame.

    Cleaning order matters:
      1. Copy raw data (never modify original)
      2. Fix dates      -> datetime type
      3. Fix amounts    -> float type
      4. Fix categories -> standardized strings
      5. Fix type column
      6. Fix sign errors (after amounts are numeric)
      7. Remove duplicates (after categories standardized)
      8. Handle nulls   (after duplicates removed)
      9. Final type enforcement + report
    """
    log.info("=" * 55)
    log.info("STAGE 2 — CLEAN")
    log.info("=" * 55)

    # -- Step 0: Copy --------------------------------------
    # Golden rule: NEVER modify the input DataFrame.
    # raw_df stays untouched throughout the entire pipeline.
    # If clean() crashes halfway, raw_df is still intact.
    df = df.copy()
    original_rows = len(df)
    log.info(f"Starting with {original_rows:,} rows")

    # =======================================================
    # STEP 1 — FIX DATES
    # =======================================================
    log.info("-- Step 1: Parsing dates")

    # pd.to_datetime() is smart — it recognises many formats.
    # dayfirst=True -> tells it "15/01/2024" means Jan 15,
    #                 not Jan that doesn't exist on the 15th month
    # errors="coerce" -> if a value can't be parsed at all,
    #                   set it to NaT (Not a Time = null for dates)
    #                   NEVER use errors="raise" in a pipeline —
    #                   one corrupt cell would crash all 15,000 rows
    # Why try multiple formats?
    # Our dirty data has 4 mixed formats. pd.to_datetime with a
    # single pass misses some. We try each format in order and
    # fill in only the NaT gaps — called a "fallback chain".
    date_formats = [
        "%Y-%m-%d",   # 2024-01-15  ISO standard
        "%d/%m/%Y",   # 15/01/2024  Indian / European
        "%m-%d-%Y",   # 01-15-2024  American
        "%d-%b-%Y",   # 15-Jan-2024 abbreviated month
    ]

    parsed = pd.Series([pd.NaT] * len(df), index=df.index)
    remaining = df["date"].copy()

    for fmt in date_formats:
        still_nat = parsed.isna()
        attempt = pd.to_datetime(remaining[still_nat], format=fmt, errors="coerce")
        parsed[still_nat] = attempt
        success = attempt.notna().sum()
        log.info(f"  Format {fmt:<12}: parsed {success:>5} rows")

    df["date"] = parsed
    nat_count = df["date"].isna().sum()
    log.info(f"  Still unparseable (NaT)     : {nat_count}")

    # Remove FUTURE-dated transactions.
    # normalize() sets time to midnight so we compare
    # dates only, not date+time (avoids edge cases today)
    today = pd.Timestamp.today().normalize()
    future_mask = df["date"] > today

    future_count = future_mask.sum()
    df = df[~future_mask]   # ~ means NOT — keep rows where date is NOT future
    log.info(f"  Future-dated rows removed    : {future_count}")

    # =======================================================
    # STEP 2 — FIX AMOUNTS
    # =======================================================
    log.info("-- Step 2: Parsing amounts")

    def parse_amount(val):
        """
        Convert any amount representation to a clean float.

        Handles:
          "Rs. 2,76,263.08"  -> 276263.08
          "50000.0"         -> 50000.0
          "-15000"          -> -15000.0   (sign kept for now, fixed later)
          NaN               -> NaN        (preserved for null handling)
          "abc"             -> NaN        (corrupt -> null, not crash)

        Why a separate function?
          We apply this row-by-row using .apply().
          Putting logic in a named function makes it readable,
          testable, and reusable elsewhere.
        """
        if pd.isna(val):
            return float("nan")  # preserve existing nulls

        # Convert to string first (val might already be float
        # if pandas loaded it without the Rs. symbol)
        val_str = str(val)

        # Remove Rs. symbol — it's just a display character
        val_str = val_str.replace("Rs.", "")

        # Remove ALL commas — Indian format: "2,76,263" means 276263
        # float("2,76,263") would crash; float("276263") works
        val_str = val_str.replace(",", "")

        # Strip any remaining whitespace around the number
        val_str = val_str.strip()

        # Now try converting to float.
        # If it still fails (e.g., "abc"), return NaN — don't crash.
        try:
            return float(val_str)
        except ValueError:
            return float("nan")

    # .apply() runs parse_amount() on every single cell in the column
    df["amount"] = df["amount"].apply(parse_amount)

    # How many amounts failed to parse?
    bad_amounts = df["amount"].isna().sum()
    log.info(f"  Unparseable amounts set to NaN : {bad_amounts}")

    # =======================================================
    # STEP 3 — FIX CATEGORIES
    # =======================================================
    log.info("-- Step 3: Normalizing categories")

    # Before: "RENT", " rent ", "Rent", "maintainance"
    # .str.strip()  -> removes leading/trailing spaces: " Rent " -> "Rent"
    # .str.title()  -> title cases every word: "rent" -> "Rent",
    #                 "office supplies" -> "Office Supplies"
    # .str.strip() again after title() in case title() adds spaces (edge case)
    df["category"] = (
        df["category"]
        .str.strip()
        .str.title()
        .str.strip()
    )

    # Fix known typos using our map.
    # .replace(dict) swaps keys for values across the whole column.
    # "Maintainance" -> "Maintenance" etc.
    df["category"] = df["category"].replace(TYPO_MAP)

    # Anything still not in our valid list -> "Uncategorized"
    # This catches unexpected values we didn't anticipate.
    # ~ means NOT, .isin() checks set membership
    invalid_mask = ~df["category"].isin(VALID_CATEGORIES) & df["category"].notna()
    invalid_count = invalid_mask.sum()
    if invalid_count > 0:
        log.warning(f"  {invalid_count} unrecognised categories -> 'Uncategorized'")
        # Log what they were (useful for debugging)
        bad_cats = df.loc[invalid_mask, "category"].value_counts().head(10)
        for cat, cnt in bad_cats.items():
            log.warning(f"    '{cat}' ({cnt} rows)")
        df.loc[invalid_mask, "category"] = "Uncategorized"

    unique_after = df["category"].nunique()
    log.info(f"  Unique categories after clean : {unique_after} (expected ≤19)")

    # =======================================================
    # STEP 4 — FIX TYPE COLUMN (Income / Expense)
    # =======================================================
    log.info("-- Step 4: Normalizing type column")

    # Same approach as category — strip + title case
    df["type"] = df["type"].str.strip().str.title()

    # Enforce only valid values: Income or Expense
    valid_types = {"Income", "Expense"}
    bad_type_mask = ~df["type"].isin(valid_types) & df["type"].notna()
    if bad_type_mask.sum() > 0:
        log.warning(f"  {bad_type_mask.sum()} invalid type values found -> set to NaN")
        df.loc[bad_type_mask, "type"] = None

    # =======================================================
    # STEP 5 — FIX SIGN ERRORS
    # =======================================================
    # We do this AFTER amounts are numeric (Step 2)
    # and AFTER type is cleaned (Step 4).
    # Why? We need both columns to be reliable before comparing them.
    log.info("-- Step 5: Fixing sign errors")

    # Business rule 1: Income must ALWAYS be positive
    # A negative income means money left the business — that's an Expense.
    # Most likely it's a data entry error, so we just flip the sign.
    income_neg_mask = (df["type"] == "Income") & (df["amount"] < 0)
    income_fixed = income_neg_mask.sum()
    df.loc[income_neg_mask, "amount"] = df.loc[income_neg_mask, "amount"].abs()
    # .abs() = absolute value -> -50000 becomes 50000

    # Business rule 2: Expenses must ALWAYS be positive
    # (We store sign information in the "type" column, not the amount)
    # A negative expense stored as negative would double-count when summing.
    expense_neg_mask = (df["type"] == "Expense") & (df["amount"] < 0)
    expense_fixed = expense_neg_mask.sum()
    df.loc[expense_neg_mask, "amount"] = df.loc[expense_neg_mask, "amount"].abs()

    log.info(f"  Income sign errors fixed  : {income_fixed}")
    log.info(f"  Expense sign errors fixed : {expense_fixed}")

    # =======================================================
    # STEP 6 — REMOVE DUPLICATES
    # =======================================================
    # We do this AFTER standardizing categories and types.
    # Why? Before cleaning, "RENT" and "Rent" looked like
    # different rows. Now they're both "Rent", so duplicates
    # are correctly detected.
    log.info("-- Step 6: Removing duplicates")

    before_dedup = len(df)

    # keep="first" -> among duplicate transaction_ids, keep the
    # first occurrence (assumed to be the original entry) and
    # drop all subsequent ones (assumed re-exports/double-clicks)
    df = df.drop_duplicates(subset=["transaction_id"], keep="first")

    dupes_dropped = before_dedup - len(df)
    log.info(f"  Duplicate rows removed : {dupes_dropped:,}")

    # =======================================================
    # STEP 7 — HANDLE NULL VALUES
    # =======================================================
    # We do this LAST — after deduplication.
    # Why? No point filling nulls in rows we're about to delete anyway.
    log.info("-- Step 7: Handling null values")

    # amount nulls -> DROP the row entirely
    # Reasoning: a financial transaction with no amount is meaningless.
    # You cannot guess or fill it — any value you invent corrupts totals.
    before = len(df)
    df = df.dropna(subset=["amount"])
    log.info(f"  Rows dropped (null amount) : {before - len(df)}")

    # date nulls -> DROP the row entirely
    # Reasoning: a transaction with no date cannot be placed in time.
    # It's useless for any time-series analysis.
    before = len(df)
    df = df.dropna(subset=["date"])
    log.info(f"  Rows dropped (null date)   : {before - len(df)}")

    # category nulls -> FILL with "Uncategorized"
    # Reasoning: the transaction still happened and has a real amount.
    # Dropping it loses real money from our analysis.
    # We keep it but flag it as unclassified.
    cat_nulls = df["category"].isna().sum()
    df["category"] = df["category"].fillna("Uncategorized")
    log.info(f"  Null categories filled     : {cat_nulls}")

    # payment_method nulls -> FILL with "Unknown"
    # Reasoning: purely descriptive — doesn't affect financial totals.
    pm_nulls = df["payment_method"].isna().sum()
    df["payment_method"] = df["payment_method"].fillna("Unknown")
    log.info(f"  Null payment methods filled: {pm_nulls}")

    # party_name nulls -> FILL with "Unknown Party"
    pn_nulls = df["party_name"].isna().sum()
    df["party_name"] = df["party_name"].fillna("Unknown Party")
    log.info(f"  Null party names filled    : {pn_nulls}")

    # description nulls -> FILL with empty string (not "Unknown")
    # Reasoning: description is free text, an empty string is fine
    df["description"] = df["description"].fillna("")

    # =======================================================
    # STEP 8 — ENFORCE FINAL TYPES + ROUND
    # =======================================================
    log.info("-- Step 8: Enforcing final data types")

    # Round amounts to 2 decimal places (paisa precision)
    df["amount"] = df["amount"].round(2)

    # Add a clean_flag column — marks this as ETL-processed data
    # Useful when merging clean + raw for comparison later
    df["is_clean"] = True

    # Sort by date ascending — natural order for time series
    df = df.sort_values("date").reset_index(drop=True)

    # =======================================================
    # CLEAN SUMMARY REPORT
    # =======================================================
    final_rows = len(df)
    rows_removed = original_rows - final_rows

    log.info("")
    log.info("-- CLEAN SUMMARY ------------------------------")
    log.info(f"  Rows in              : {original_rows:,}")
    log.info(f"  Rows out             : {final_rows:,}")
    log.info(f"  Total rows removed   : {rows_removed:,} ({rows_removed/original_rows*100:.1f}%)")
    log.info(f"  Unique categories    : {df['category'].nunique()}")
    log.info(f"  Date range           : {df['date'].min().date()} -> {df['date'].max().date()}")
    log.info(f"  Amount range         : Rs.{df['amount'].min():,.2f} -> Rs.{df['amount'].max():,.2f}")
    log.info(f"  Remaining nulls      : {df.isnull().sum().sum()}")
    log.info("----------------------------------------------─")
    log.info("CLEAN complete [OK]")
    log.info("")
    return df


# ==========================================================
# MAIN — orchestrates all stages in order
# ==========================================================


# ==========================================================
# STAGE 3 — VALIDATE
# ==========================================================

# -- Category-level spend limits (business rules) ----------
# These are the MAXIMUM reasonable amounts for each category
# for a General SMB. Anything above this is suspicious.
# Why put this in config (not inside the function)?
#   Because a business analyst — not a programmer — might
#   need to update these thresholds. Config at the top
#   means they never touch the logic.
CATEGORY_LIMITS = {
    "Rent":                   500_000,   # Rs.5L max per transaction
    "Salaries":             1_500_000,   # Rs.15L (bulk payroll run)
    "Utilities":               80_000,
    "Inventory Purchase":   1_000_000,
    "Marketing":              400_000,
    "Travel":                 100_000,
    "Office Supplies":         40_000,
    "Maintenance":            150_000,
    "Insurance":              120_000,
    "Taxes":                  600_000,
    "Software Subscriptions":  60_000,
    "Miscellaneous":           30_000,
    "Sales Revenue":        5_000_000,
    "Service Income":       2_000_000,
    "Consulting Fees":      1_500_000,
    "Interest Income":         20_000,
    "Rental Income":          100_000,
    "Other Income":           100_000,
}

# IQR multiplier — controls how aggressive outlier detection is.
# 1.5 = strict (flags more rows), 3.0 = loose (flags fewer)
# 2.5 = good balance for financial data
IQR_MULTIPLIER = 2.5


def validate(df: pd.DataFrame) -> pd.DataFrame:
    """
    Apply statistical and business-rule validation.

    This stage does NOT remove rows.
    Instead it adds columns that LABEL problems:
      - alert_flag    : what kind of issue (if any)
      - alert_severity: CLEAN / LOW / MEDIUM / HIGH
      - outlier_score : how extreme the amount is (as a multiple)

    Why label instead of drop?
      Because dropping suspicious rows silently is dangerous.
      A Rs.1.8 crore transaction might be wrong — or it might be
      the biggest sale of the year. We FLAG it and let a human decide.
      Power BI will display these flags on the alert panel.
    """
    log.info("=" * 55)
    log.info("STAGE 3 — VALIDATE")
    log.info("=" * 55)

    df = df.copy()

    # Initialise alert columns — every row starts as CLEAN.
    # We overwrite only the rows that fail a check.
    df["alert_flag"]     = "CLEAN"
    df["alert_severity"] = "CLEAN"
    df["outlier_score"]  = 0.0   # how many times above the IQR fence

    total_flagged = 0

    # =======================================================
    # CHECK 1 — IQR OUTLIER DETECTION (per category)
    # =======================================================
    # Why per category?
    # A Rs.5L salary is completely normal.
    # A Rs.5L Office Supplies transaction is shocking.
    # If you ran IQR across ALL transactions together, salaries
    # would dominate and small-category outliers would be missed.
    # Running it per category gives a fair, context-aware result.
    log.info("-- Check 1: IQR outlier detection (per category)")

    outlier_flags = pd.Series(["CLEAN"] * len(df), index=df.index)
    outlier_scores = pd.Series([0.0] * len(df), index=df.index)

    categories = df["category"].unique()
    total_outliers = 0

    for cat in categories:
        # Get all rows for this category
        mask = df["category"] == cat
        amounts = df.loc[mask, "amount"]

        if len(amounts) < 10:
            # Too few rows to compute meaningful statistics.
            # IQR on 3 rows is meaningless — skip it.
            continue

        # Calculate IQR boundaries
        # np.percentile gives the value at a given percentile
        Q1 = amounts.quantile(0.25)   # 25th percentile
        Q3 = amounts.quantile(0.75)   # 75th percentile
        IQR = Q3 - Q1                 # the "normal spread"

        # Upper fence: anything above this is an outlier.
        # We only check upper (too HIGH) — too low isn't a
        # financial risk and is usually a small petty cash entry.
        upper_fence = Q3 + (IQR_MULTIPLIER * IQR)

        # Find outlier rows for this category
        outlier_mask = mask & (df["amount"] > upper_fence)
        n_outliers = outlier_mask.sum()

        if n_outliers > 0:
            total_outliers += n_outliers
            outlier_flags[outlier_mask] = "OUTLIER_AMOUNT"
            # outlier_score: how many times above the fence is this?
            # e.g. fence = Rs.50,000 and amount = Rs.2,00,000 -> score = 4.0
            # Useful in Power BI to sort by severity
            outlier_scores[outlier_mask] = (
                df.loc[outlier_mask, "amount"] / upper_fence
            ).round(2)
            log.info(
                f"  {cat:<25}: {n_outliers:>3} outliers "
                f"(fence = Rs.{upper_fence:,.0f})"
            )

    df["alert_flag"]    = outlier_flags
    df["outlier_score"] = outlier_scores
    log.info(f"  Total outliers flagged : {total_outliers}")
    total_flagged += total_outliers

    # =======================================================
    # CHECK 2 — CATEGORY HARD LIMITS (business rules)
    # =======================================================
    # IQR is data-driven (uses your own data's distribution).
    # Hard limits are knowledge-driven (what a human says is max).
    # Both are needed — they catch different things:
    #   IQR catches: "this is unusual for YOUR data"
    #   Hard limit catches: "this is impossible for ANY SMB"
    log.info("-- Check 2: Category hard limit checks")

    hard_limit_count = 0
    for cat, limit in CATEGORY_LIMITS.items():
        mask = (
            (df["category"] == cat) &
            (df["amount"] > limit) &
            (df["alert_flag"] == "CLEAN")   # don't double-flag
        )
        n = mask.sum()
        if n > 0:
            df.loc[mask, "alert_flag"] = "EXCEEDS_CATEGORY_LIMIT"
            hard_limit_count += n
            log.info(f"  {cat:<25}: {n:>3} rows exceed Rs.{limit:,}")

    log.info(f"  Total hard-limit breaches : {hard_limit_count}")
    total_flagged += hard_limit_count

    # =======================================================
    # CHECK 3 — MONTHLY CASH FLOW RISK
    # =======================================================
    # This is the most important business check.
    # We look at each month's total income vs total expenses.
    # If expenses > 90% of income in a month -> AMBER warning
    # If expenses > income (net loss month) -> RED alert
    #
    # Why a ratio and not a fixed number?
    # A Rs.1L expense is fine if revenue is Rs.10L.
    # A Rs.1L expense is catastrophic if revenue is Rs.90K.
    # The RATIO captures this relativity.
    log.info("-- Check 3: Monthly cash flow risk")

    # Add year-month column for grouping
    # pd.to_datetime handles the date column safely
    df["year_month"] = pd.to_datetime(df["date"]).dt.to_period("M")

    # Separate income and expense rows
    income_df  = df[df["type"] == "Income"]
    expense_df = df[df["type"] == "Expense"]

    # Sum by month
    monthly_income  = income_df.groupby("year_month")["amount"].sum()
    monthly_expense = expense_df.groupby("year_month")["amount"].sum()

    # Align both series on the same months
    # fill_value=0: if a month has income but no expense (or vice versa)
    monthly_expense = monthly_expense.reindex(monthly_income.index, fill_value=0)

    # Calculate expense ratio: what fraction of income is spent?
    # Avoid division by zero with .replace(0, float("nan"))
    monthly_ratio = (
        monthly_expense / monthly_income.replace(0, float("nan"))
    ).round(4)

    # Flag months where ratio is dangerous
    amber_months = monthly_ratio[monthly_ratio > 0.90].index.tolist()
    red_months   = monthly_ratio[monthly_ratio >= 1.00].index.tolist()

    log.info(f"  Months with expense > 90% of income : {len(amber_months)}")
    log.info(f"  Months with net loss (expense ≥ revenue): {len(red_months)}")

    # Build a separate month-level alerts summary DataFrame.
    # Why NOT tag every transaction in a bad month?
    # Because a bad month has thousands of perfectly normal rows.
    # Tagging them all as HIGH would bury your real outliers.
    # Instead: tag only the EXPENSE rows in bad months —
    # those are the rows driving the problem.
    amber_only = [m for m in amber_months if m not in red_months]

    # Only flag EXPENSE rows (they're causing the cash flow problem)
    # and only if not already flagged by a more specific check
    amber_expense_mask = (
        df["year_month"].isin(amber_only) &
        (df["type"] == "Expense") &
        (df["alert_flag"] == "CLEAN")
    )
    red_expense_mask = (
        df["year_month"].isin(red_months) &
        (df["type"] == "Expense") &
        (df["alert_flag"] == "CLEAN")
    )
    df.loc[amber_expense_mask, "alert_flag"] = "CASH_FLOW_RISK"
    df.loc[red_expense_mask,   "alert_flag"] = "NET_LOSS_MONTH"

    amber_tagged = amber_expense_mask.sum()
    red_tagged   = red_expense_mask.sum()
    log.info(f"  Expense rows tagged CASH_FLOW_RISK : {amber_tagged}")
    log.info(f"  Expense rows tagged NET_LOSS_MONTH : {red_tagged}")

    # =======================================================
    # ASSIGN SEVERITY LEVELS
    # =======================================================
    # Map each flag type to a severity level.
    # This is what drives the [RED][AMBER][GREEN] colours in Power BI.
    # HIGH   -> red card
    # MEDIUM -> amber card
    # LOW    -> yellow card
    # CLEAN  -> green (no action needed)
    severity_map = {
        "CLEAN":                  "CLEAN",
        "OUTLIER_AMOUNT":         "HIGH",
        "EXCEEDS_CATEGORY_LIMIT": "HIGH",
        "NET_LOSS_MONTH":         "HIGH",
        "CASH_FLOW_RISK":         "MEDIUM",
    }
    df["alert_severity"] = df["alert_flag"].map(severity_map).fillna("LOW")

    # =======================================================
    # VALIDATE SUMMARY
    # =======================================================
    severity_counts = df["alert_severity"].value_counts()
    flag_counts     = df["alert_flag"].value_counts()

    log.info("")
    log.info("-- VALIDATE SUMMARY ----------------------------")
    log.info("  By severity:")
    for sev, cnt in severity_counts.items():
        pct = cnt / len(df) * 100
        icon = {"CLEAN":"[GREEN]","MEDIUM":"[AMBER]","HIGH":"[RED]"}.get(sev, "[NONE]")
        log.info(f"    {icon} {sev:<8}: {cnt:>5} rows ({pct:.1f}%)")
    log.info("  By flag type:")
    for flag, cnt in flag_counts.items():
        log.info(f"    {flag:<30}: {cnt:>5}")
    log.info("----------------------------------------------─")
    log.info("VALIDATE complete [OK]")
    log.info("")

    # Drop helper column — year_month was only needed here
    df = df.drop(columns=["year_month"])

    return df



# ==========================================================
# STAGE 4 — TRANSFORM
# ==========================================================

# Output paths for the 4 summary tables.
# These are what Power BI will connect to directly.
MONTHLY_SUMMARY_PATH    = "data/monthly_summary.csv"
CASH_FLOW_PATH          = "data/cash_flow_table.csv"
CATEGORY_BREAKDOWN_PATH = "data/category_breakdown.csv"
ALERTS_SUMMARY_PATH     = "data/alerts_summary.csv"


def transform(df: pd.DataFrame) -> dict:
    """
    Build 4 pre-aggregated summary tables from the validated
    transaction data. Returns a dict of DataFrames so the
    caller (main) can save each one independently.

    Why return a dict instead of 4 separate return values?
    A function can only return ONE thing in Python.
    A dict lets us return all 4 tables in one object,
    named clearly: result["monthly_summary"], etc.
    Clean, readable, extensible — if we add a 5th table
    later, we just add one more key to the dict.
    """
    log.info("=" * 55)
    log.info("STAGE 4 — TRANSFORM")
    log.info("=" * 55)

    # Ensure date is datetime type (it should be, but be safe —
    # if someone loads the CSV back in, dates become strings again)
    df = df.copy()
    df["date"] = pd.to_datetime(df["date"])

    # Add time dimension columns — used in every table below.
    # Period("M") gives "2024-01" format — great for grouping.
    # Period("Q") gives "2024Q1" — great for quarterly breakdown.
    df["year_month"] = df["date"].dt.to_period("M")
    df["year_quarter"] = df["date"].dt.to_period("Q")
    df["year"] = df["date"].dt.year

    # =======================================================
    # TABLE 1 — MONTHLY SUMMARY (P&L per month)
    # =======================================================
    log.info("-- Building Table 1: monthly_summary")

    # Separate income and expense rows.
    # Why split instead of groupby type+month together?
    # Because we want BOTH income and expense as COLUMNS
    # in the same row (one row per month), not stacked.
    # Splitting and then merging gives us that wide format.
    income_df  = df[df["type"] == "Income"]
    expense_df = df[df["type"] == "Expense"]

    # Sum income per month
    # .agg() lets you apply multiple functions at once
    monthly_income = (
        income_df
        .groupby("year_month")["amount"]
        .agg(total_income="sum", income_txn_count="count")
        .reset_index()
        # reset_index() turns the groupby key (year_month)
        # back into a regular column instead of the index
    )

    # Sum expenses per month
    monthly_expense = (
        expense_df
        .groupby("year_month")["amount"]
        .agg(total_expenses="sum", expense_txn_count="count")
        .reset_index()
    )

    # Merge income and expense into one row per month.
    # how="outer" keeps ALL months even if one side has
    # no data (e.g., a month with only expenses, no income)
    # fill_value=0 ensures missing values become 0 not NaN —
    # a month with no income genuinely earned Rs.0, not "unknown"
    monthly = pd.merge(
        monthly_income, monthly_expense,
        on="year_month", how="outer"
    ).fillna(0)

    # Derived metrics — the columns your Power BI KPI cards need
    monthly["net_profit"] = monthly["total_income"] - monthly["total_expenses"]

    # Profit margin: what % of income is kept as profit?
    # Formula: net_profit / total_income × 100
    # np.where handles divide-by-zero: if income is 0, margin is 0
    # Without this, Python would give NaN or Infinity
    monthly["profit_margin_pct"] = np.where(
        monthly["total_income"] > 0,
        (monthly["net_profit"] / monthly["total_income"] * 100).round(2),
        0
    )

    # Expense ratio: what fraction of income is being spent?
    # 0.80 means 80 paise of every rupee earned is spent
    # If > 1.0, the business is spending more than it earns
    monthly["expense_ratio"] = np.where(
        monthly["total_income"] > 0,
        (monthly["total_expenses"] / monthly["total_income"]).round(4),
        0
    )

    # Month-over-month revenue growth %
    # .pct_change() calculates (current - previous) / previous
    # First month will be NaN (no previous month to compare)
    # .round(4) gives 4 decimal places: 0.0823 = 8.23% growth
    monthly = monthly.sort_values("year_month")
    monthly["mom_revenue_growth_pct"] = (
        monthly["total_income"].pct_change().round(4) * 100
    )

    # 3-month rolling average of income — smooths out spikes
    # min_periods=1 means: even if there's only 1 month of data,
    # still calculate (instead of returning NaN for first 2 months)
    monthly["rolling_3m_income"] = (
        monthly["total_income"]
        .rolling(window=3, min_periods=1)
        .mean()
        .round(2)
    )

    monthly["rolling_3m_expenses"] = (
        monthly["total_expenses"]
        .rolling(window=3, min_periods=1)
        .mean()
        .round(2)
    )

    # Convert Period to string for CSV compatibility.
    # Period objects don't save cleanly to CSV —
    # "2024-01" as a string works everywhere
    monthly["year_month"] = monthly["year_month"].astype(str)

    log.info(f"  Rows: {len(monthly)} months")
    log.info(f"  Avg monthly income  : Rs.{monthly['total_income'].mean():,.0f}")
    log.info(f"  Avg monthly expenses: Rs.{monthly['total_expenses'].mean():,.0f}")
    log.info(f"  Profitable months   : {(monthly['net_profit'] > 0).sum()}")
    log.info(f"  Loss months         : {(monthly['net_profit'] < 0).sum()}")

    # =======================================================
    # TABLE 2 — CASH FLOW TABLE
    # =======================================================
    log.info("-- Building Table 2: cash_flow_table")

    # Group ALL transactions by month regardless of type,
    # then separate inflow (income) and outflow (expense)
    cashflow = (
        df.groupby(["year_month", "type"])["amount"]
        .sum()
        .reset_index()
    )

    # Pivot: turn the "type" rows into columns
    # Before pivot:                After pivot:
    #   month  type     amount     month  Income  Expense
    #   Jan    Income   500000  ->  Jan    500000  380000
    #   Jan    Expense  380000     Feb    420000  410000
    cashflow = cashflow.pivot(
        index="year_month",
        columns="type",
        values="amount"
    ).reset_index().fillna(0)

    # Rename columns to clearer names
    cashflow.columns.name = None  # remove the "type" axis label
    cashflow = cashflow.rename(columns={
        "Income":  "total_inflow",
        "Expense": "total_outflow"
    })

    # Net cash flow for the month
    cashflow["net_cashflow"] = cashflow["total_inflow"] - cashflow["total_outflow"]

    # Cumulative position — running total of all net cash flows.
    # This is the single most important number for business health.
    # If this goes negative, the business is technically insolvent.
    cashflow = cashflow.sort_values("year_month")
    cashflow["cumulative_position"] = cashflow["net_cashflow"].cumsum().round(2)

    # 3-month rolling average of net cash flow.
    # Smooths out the monthly noise to show the trend direction.
    cashflow["rolling_3m_net"] = (
        cashflow["net_cashflow"]
        .rolling(window=3, min_periods=1)
        .mean()
        .round(2)
    )

    # Cash flow health label per month — human readable
    # for Power BI conditional formatting
    def cashflow_health(row):
        # If cumulative position is negative: critical
        if row["cumulative_position"] < 0:
            return "CRITICAL"
        # If this month was a loss month: warning
        elif row["net_cashflow"] < 0:
            return "WARNING"
        # If expense ratio > 85%: watch
        elif row["total_outflow"] / max(row["total_inflow"], 1) > 0.85:
            return "WATCH"
        else:
            return "HEALTHY"

    cashflow["health_status"] = cashflow.apply(cashflow_health, axis=1)
    # axis=1 means: apply this function ROW by ROW
    # axis=0 would mean column by column

    cashflow["year_month"] = cashflow["year_month"].astype(str)

    log.info(f"  Rows: {len(cashflow)} months")
    status_counts = cashflow["health_status"].value_counts()
    for status, count in status_counts.items():
        icon = {"HEALTHY":"[GREEN]","WATCH":"[AMBER]","WARNING":"[ORANGE]","CRITICAL":"[RED]"}.get(status,"[NONE]")
        log.info(f"  {icon} {status}: {count} months")

    # =======================================================
    # TABLE 3 — CATEGORY BREAKDOWN (expenses by quarter)
    # =======================================================
    log.info("-- Building Table 3: category_breakdown")

    # Focus on EXPENSES only — this is the cost analysis table.
    # Income categories don't need a breakdown in the same way.
    expense_only = df[df["type"] == "Expense"]

    # Aggregate by quarter AND category
    cat_breakdown = (
        expense_only
        .groupby(["year_quarter", "category"])["amount"]
        .agg(
            total_amount="sum",
            txn_count="count",
            avg_transaction="mean",
            max_transaction="max"
        )
        .reset_index()
    )

    # Calculate what % of that quarter's total expenses
    # each category represents.
    # Transform is a special groupby method:
    # instead of collapsing to one row per group,
    # it keeps the original shape and fills each row
    # with the group's total. This lets us divide
    # each row's amount by its quarter's total.
    cat_breakdown["quarterly_total"] = (
        cat_breakdown
        .groupby("year_quarter")["total_amount"]
        .transform("sum")
    )

    cat_breakdown["pct_of_quarterly_expenses"] = (
        cat_breakdown["total_amount"] / cat_breakdown["quarterly_total"] * 100
    ).round(2)

    cat_breakdown["avg_transaction"] = cat_breakdown["avg_transaction"].round(2)
    cat_breakdown["max_transaction"] = cat_breakdown["max_transaction"].round(2)

    # Drop the helper column — Power BI doesn't need it
    cat_breakdown = cat_breakdown.drop(columns=["quarterly_total"])

    cat_breakdown["year_quarter"] = cat_breakdown["year_quarter"].astype(str)

    log.info(f"  Rows: {len(cat_breakdown)} (category × quarter combinations)")
    top_expense = (
        cat_breakdown.groupby("category")["total_amount"]
        .sum()
        .sort_values(ascending=False)
        .head(3)
    )
    log.info("  Top 3 expense categories (all time):")
    for cat, amt in top_expense.items():
        log.info(f"    {cat:<25}: Rs.{amt:,.0f}")

    # =======================================================
    # TABLE 4 — ALERTS SUMMARY (for Power BI health panel)
    # =======================================================
    log.info("-- Building Table 4: alerts_summary")

    # Count alerts per month
    alerts = (
        df.groupby("year_month")
        .agg(
            total_txns=("transaction_id", "count"),
            clean_count=("alert_flag", lambda x: (x == "CLEAN").sum()),
            high_count=("alert_severity", lambda x: (x == "HIGH").sum()),
            medium_count=("alert_severity", lambda x: (x == "MEDIUM").sum()),
            outlier_count=("alert_flag", lambda x: (x == "OUTLIER_AMOUNT").sum()),
            net_loss_count=("alert_flag", lambda x: (x == "NET_LOSS_MONTH").sum()),
        )
        .reset_index()
    )
    # lambda x: (x == "CLEAN").sum() — this is an anonymous function
    # x represents the group's column values as a Series
    # (x == "CLEAN") gives a True/False Series
    # .sum() counts the Trues (True = 1, False = 0 in Python)

    # Dominant flag — what's the most common problem this month?
    def dominant_flag(month_str):
        month_period = pd.Period(month_str, freq="M")
        month_flags = df[df["year_month"] == month_period]["alert_flag"]
        non_clean = month_flags[month_flags != "CLEAN"]
        if len(non_clean) == 0:
            return "NONE"
        return non_clean.value_counts().index[0]

    alerts["dominant_flag"] = alerts["year_month"].apply(dominant_flag)

    # Overall month health — simplified for Power BI card colours
    def month_health(row):
        high_pct = row["high_count"] / max(row["total_txns"], 1)
        if high_pct > 0.5:
            return "RED"      # more than half the transactions flagged HIGH
        elif high_pct > 0.2 or row["medium_count"] > 5:
            return "AMBER"
        else:
            return "GREEN"

    alerts["health_status"] = alerts.apply(month_health, axis=1)
    alerts["year_month"] = alerts["year_month"].astype(str)

    health_counts = alerts["health_status"].value_counts()
    log.info(f"  Rows: {len(alerts)} months")
    log.info("  Month health distribution:")
    for status, count in health_counts.items():
        icon = {"GREEN":"[GREEN]","AMBER":"[AMBER]","RED":"[RED]"}.get(status,"[NONE]")
        log.info(f"    {icon} {status}: {count} months")

    # =======================================================
    # TRANSFORM SUMMARY
    # =======================================================
    log.info("")
    log.info("-- TRANSFORM SUMMARY --------------------------─")
    log.info(f"  monthly_summary    : {len(monthly)} rows × {len(monthly.columns)} cols")
    log.info(f"  cash_flow_table    : {len(cashflow)} rows × {len(cashflow.columns)} cols")
    log.info(f"  category_breakdown : {len(cat_breakdown)} rows × {len(cat_breakdown.columns)} cols")
    log.info(f"  alerts_summary     : {len(alerts)} rows × {len(alerts.columns)} cols")
    log.info("----------------------------------------------─")
    log.info("TRANSFORM complete [OK]")
    log.info("")

    return {
        "monthly_summary":    monthly,
        "cash_flow_table":    cashflow,
        "category_breakdown": cat_breakdown,
        "alerts_summary":     alerts,
    }



# ==========================================================
# STAGE 5 — LOAD
# ==========================================================

def load(validated_df: pd.DataFrame, tables: dict) -> None:
    """
    Save all pipeline outputs to organised CSV files.

    Why is "save to CSV" a whole stage?
    Because Load is not just saving — it is:
      1. Organising outputs into a clean folder structure
      2. Writing a pipeline run manifest (what was saved, when, how many rows)
      3. Validating outputs are not empty before saving
      4. Being the single point of failure for I/O errors

    When you move to MySQL later, ONLY this function changes.
    Stages 1-4 stay identical. That is the power of separation.

    Why a manifest?
    Six months later when someone asks "what did the pipeline
    produce on March 15th?" — the manifest tells you instantly.
    Without it, you are guessing from file timestamps.
    """
    log.info("=" * 55)
    log.info("STAGE 5 — LOAD")
    log.info("=" * 55)

    # -- Output folder structure --------------------------─
    # We organise outputs into subfolders by type.
    # transactions/ -> row-level data
    # summaries/    -> aggregated tables for Power BI
    # manifests/    -> pipeline run records
    TRANSACTIONS_DIR = "output/transactions"
    SUMMARIES_DIR    = "output/summaries"
    MANIFEST_DIR     = "output/manifests"

    for folder in [TRANSACTIONS_DIR, SUMMARIES_DIR, MANIFEST_DIR]:
        os.makedirs(folder, exist_ok=True)

    # -- Timestamp for this run ----------------------------
    # Every file gets a timestamp in its name.
    # Why? So you can run the pipeline daily and keep history.
    # Without timestamps: today's run overwrites yesterday's.
    # With timestamps: you have a full audit trail.
    run_ts = datetime.now().strftime("%Y%m%d_%H%M%S")

    saved_files = []   # track everything we save for the manifest

    # =======================================================
    # SAVE 1 — VALIDATED TRANSACTION TABLE
    # =======================================================
    log.info("-- Saving transaction-level data")

    # Guard: never save an empty DataFrame silently
    # This catches upstream failures before they corrupt your output
    if validated_df.empty:
        log.error("  validated_df is EMPTY — aborting load. Check upstream stages.")
        raise ValueError("Cannot load empty DataFrame")

    txn_path = f"{TRANSACTIONS_DIR}/transactions_{run_ts}.csv"
    validated_df.to_csv(txn_path, index=False)
    log.info(f"  [OK] transactions    : {len(validated_df):,} rows -> {txn_path}")
    saved_files.append(("transactions", txn_path, len(validated_df)))

    # Also save a "latest" version — always points to most recent run.
    # Power BI connects to this fixed path so dashboards
    # auto-refresh without reconfiguring the data source.
    latest_txn_path = f"{TRANSACTIONS_DIR}/transactions_latest.csv"
    validated_df.to_csv(latest_txn_path, index=False)

    # =======================================================
    # SAVE 2 — SUMMARY TABLES
    # =======================================================
    log.info("-- Saving summary tables")

    summary_config = {
        # table_name          : (dataframe key, description)
        "monthly_summary"    : ("monthly_summary",    "P&L per month"),
        "cash_flow_table"    : ("cash_flow_table",    "Cash flow + cumulative position"),
        "category_breakdown" : ("category_breakdown", "Expenses by category & quarter"),
        "alerts_summary"     : ("alerts_summary",     "Alert counts per month"),
    }

    for table_name, (dict_key, description) in summary_config.items():
        df_to_save = tables[dict_key]

        # Guard: check the table isn't empty
        if df_to_save.empty:
            log.warning(f"  [WARN]  {table_name} is empty — skipping")
            continue

        # Timestamped version (history)
        ts_path = f"{SUMMARIES_DIR}/{table_name}_{run_ts}.csv"
        df_to_save.to_csv(ts_path, index=False)

        # Latest version (for Power BI to connect to)
        latest_path = f"{SUMMARIES_DIR}/{table_name}_latest.csv"
        df_to_save.to_csv(latest_path, index=False)

        log.info(f"  [OK] {table_name:<22}: {len(df_to_save):>4} rows — {description}")
        saved_files.append((table_name, ts_path, len(df_to_save)))

    # =======================================================
    # SAVE 3 — PIPELINE MANIFEST
    # =======================================================
    # The manifest is a tiny CSV that records:
    # - When the pipeline ran
    # - What files were produced
    # - How many rows each file has
    # - Pipeline version
    #
    # This is what data engineers call "data lineage" —
    # knowing where data came from and when it was produced.
    # Essential for debugging, auditing, and compliance.
    log.info("-- Writing pipeline manifest")

    manifest_rows = []
    for table_name, file_path, row_count in saved_files:
        manifest_rows.append({
            "run_timestamp":  run_ts,
            "table_name":     table_name,
            "file_path":      file_path,
            "row_count":      row_count,
            "pipeline_stage": "ETL v1.0",
            "status":         "SUCCESS",
        })

    manifest_df = pd.DataFrame(manifest_rows)
    manifest_path = f"{MANIFEST_DIR}/manifest_{run_ts}.csv"
    manifest_df.to_csv(manifest_path, index=False)
    log.info(f"  [OK] Manifest saved  -> {manifest_path}")

    # =======================================================
    # LOAD SUMMARY
    # =======================================================
    total_rows = sum(r for _, _, r in saved_files)

    log.info("")
    log.info("-- LOAD SUMMARY --------------------------------")
    log.info(f"  Run timestamp      : {run_ts}")
    log.info(f"  Files saved        : {len(saved_files)}")
    log.info(f"  Total rows written : {total_rows:,}")
    log.info(f"  Output folder      : output/")
    log.info("----------------------------------------------─")
    log.info("LOAD complete [OK]")
    log.info("")
    log.info("=" * 55)
    log.info("PIPELINE RUN COMPLETE [OK]")
    log.info("Next step: connect output/summaries/*_latest.csv to Power BI")
    log.info("=" * 55)


if __name__ == "__main__":
    # -- Stage 1: Extract ----------------------------------
    raw_df = extract(RAW_PATH)

    # -- Stage 2: Clean ----------------------------------─
    clean_df = clean(raw_df)

    # -- Stage 3: Validate --------------------------------
    validated_df = validate(clean_df)

    # -- Stage 4: Transform ------------------------------─
    tables = transform(validated_df)

    # -- Stage 5: Load ------------------------------------
    load(validated_df, tables)
