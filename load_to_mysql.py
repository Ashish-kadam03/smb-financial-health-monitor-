"""
load_to_mysql.py
Connects to MySQL, creates database + tables, seeds dims, loads all data.
Run after etl.py has completed.
"""

import pandas as pd
import pymysql
from sqlalchemy import create_engine, text
import logging
import os
from datetime import datetime

# ══════════════════════════════════════════════════════════
# CONFIG — update password to match your MySQL setup
# ══════════════════════════════════════════════════════════
DB_HOST     = "localhost"
DB_PORT     = 3306
DB_USER     = "root"
DB_PASSWORD = "password"  
DB_NAME     = "smb_financial"

OUTPUT_DIR  = "output"
INPUT_FILES = {
    "fact_transactions":       f"{OUTPUT_DIR}/transactions/transactions_latest.csv",
    "fact_monthly_summary":    f"{OUTPUT_DIR}/summaries/monthly_summary_latest.csv",
    "fact_cash_flow":          f"{OUTPUT_DIR}/summaries/cash_flow_table_latest.csv",
    "fact_category_breakdown": f"{OUTPUT_DIR}/summaries/category_breakdown_latest.csv",
    "fact_alerts_summary":     f"{OUTPUT_DIR}/summaries/alerts_summary_latest.csv",
}

# ══════════════════════════════════════════════════════════
# LOGGING
# ══════════════════════════════════════════════════════════
os.makedirs("logs", exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler(f"logs/mysql_{datetime.now().strftime('%Y%m%d')}.log",
                            encoding="utf-8"),
        logging.StreamHandler()
    ]
)
log = logging.getLogger(__name__)


# ══════════════════════════════════════════════════════════
# STEP 1 — CREATE DATABASE (connect without specifying DB)
# ══════════════════════════════════════════════════════════
def create_database():
    """
    Connect to MySQL server WITHOUT a database selected,
    then create the database if it doesn't exist.
    This avoids the 'Unknown database' error.
    """
    log.info("Step 1 -- Creating database if not exists...")
    # No database in connection string here -- just server
    conn = pymysql.connect(
        host=DB_HOST, port=DB_PORT,
        user=DB_USER, password=DB_PASSWORD,
        charset="utf8mb4"
    )
    cursor = conn.cursor()
    cursor.execute(
        f"CREATE DATABASE IF NOT EXISTS `{DB_NAME}` "
        f"CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
    )
    conn.commit()
    cursor.close()
    conn.close()
    log.info(f"  Database '{DB_NAME}' ready [OK]")


# ══════════════════════════════════════════════════════════
# STEP 2 — GET ENGINE (now database exists)
# ══════════════════════════════════════════════════════════
def get_engine():
    conn_str = (
        f"mysql+pymysql://{DB_USER}:{DB_PASSWORD}"
        f"@{DB_HOST}:{DB_PORT}/{DB_NAME}?charset=utf8mb4"
    )
    engine = create_engine(conn_str, pool_pre_ping=True)
    log.info("  SQLAlchemy engine created [OK]")
    return engine


# ══════════════════════════════════════════════════════════
# STEP 3 — CREATE ALL TABLES
# ══════════════════════════════════════════════════════════
def create_tables(engine):
    """Create all tables directly from Python -- no .sql file parsing."""
    log.info("Step 3 -- Creating tables...")

    tables = [
        # Drop order matters -- child tables first (they reference parents)
        "DROP TABLE IF EXISTS fact_category_breakdown",
        "DROP TABLE IF EXISTS fact_transactions",
        "DROP TABLE IF EXISTS fact_monthly_summary",
        "DROP TABLE IF EXISTS fact_cash_flow",
        "DROP TABLE IF EXISTS fact_alerts_summary",
        "DROP TABLE IF EXISTS dim_category",
        "DROP TABLE IF EXISTS dim_branch",

        """CREATE TABLE dim_category (
            category_id   INT PRIMARY KEY,
            category_name VARCHAR(100) NOT NULL,
            category_type ENUM('Income','Expense') NOT NULL,
            spend_limit   DECIMAL(15,2) DEFAULT NULL,
            created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )""",

        """CREATE TABLE dim_branch (
            branch_id   INT PRIMARY KEY,
            branch_name VARCHAR(100) NOT NULL UNIQUE,
            city        VARCHAR(50) DEFAULT NULL,
            created_at  TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )""",

        """CREATE TABLE fact_transactions (
            transaction_id  VARCHAR(20)  NOT NULL PRIMARY KEY,
            txn_date        DATE         NOT NULL,
            category_id     INT          NOT NULL,
            txn_type        ENUM('Income','Expense') NOT NULL,
            amount          DECIMAL(15,2) NOT NULL,
            payment_method  VARCHAR(50)  DEFAULT 'Unknown',
            party_name      VARCHAR(200) DEFAULT 'Unknown Party',
            description     TEXT         DEFAULT NULL,
            branch_id       INT          DEFAULT NULL,
            created_by      VARCHAR(100) DEFAULT NULL,
            alert_flag      VARCHAR(50)  DEFAULT 'CLEAN',
            alert_severity  VARCHAR(20)  DEFAULT 'CLEAN',
            outlier_score   DECIMAL(8,2) DEFAULT 0.00,
            loaded_at       TIMESTAMP    DEFAULT CURRENT_TIMESTAMP,
            FOREIGN KEY (category_id) REFERENCES dim_category(category_id),
            FOREIGN KEY (branch_id)   REFERENCES dim_branch(branch_id)
        )""",

        "CREATE INDEX idx_txn_date     ON fact_transactions(txn_date)",
        "CREATE INDEX idx_txn_category ON fact_transactions(category_id)",
        "CREATE INDEX idx_txn_type     ON fact_transactions(txn_type)",
        "CREATE INDEX idx_txn_alert    ON fact_transactions(alert_severity)",

        """CREATE TABLE fact_monthly_summary (
            summary_id             INT AUTO_INCREMENT PRIMARY KEY,
            `year_month`             VARCHAR(7)    NOT NULL UNIQUE,
            total_income           DECIMAL(15,2) DEFAULT 0.00,
            total_expenses         DECIMAL(15,2) DEFAULT 0.00,
            net_profit             DECIMAL(15,2) DEFAULT 0.00,
            profit_margin_pct      DECIMAL(8,2)  DEFAULT 0.00,
            expense_ratio          DECIMAL(8,4)  DEFAULT 0.00,
            income_txn_count       INT           DEFAULT 0,
            expense_txn_count      INT           DEFAULT 0,
            mom_revenue_growth_pct DECIMAL(8,2)  DEFAULT NULL,
            rolling_3m_income      DECIMAL(15,2) DEFAULT NULL,
            rolling_3m_expenses    DECIMAL(15,2) DEFAULT NULL,
            loaded_at              TIMESTAMP     DEFAULT CURRENT_TIMESTAMP
        )""",

        """CREATE TABLE fact_cash_flow (
            cashflow_id         INT AUTO_INCREMENT PRIMARY KEY,
            `year_month`          VARCHAR(7)    NOT NULL UNIQUE,
            total_inflow        DECIMAL(15,2) DEFAULT 0.00,
            total_outflow       DECIMAL(15,2) DEFAULT 0.00,
            net_cashflow        DECIMAL(15,2) DEFAULT 0.00,
            cumulative_position DECIMAL(15,2) DEFAULT 0.00,
            rolling_3m_net      DECIMAL(15,2) DEFAULT NULL,
            health_status       VARCHAR(20)   DEFAULT 'HEALTHY',
            loaded_at           TIMESTAMP     DEFAULT CURRENT_TIMESTAMP
        )""",

        """CREATE TABLE fact_category_breakdown (
            breakdown_id              INT AUTO_INCREMENT PRIMARY KEY,
            `year_quarter`              VARCHAR(7)    NOT NULL,
            category_id               INT           NOT NULL,
            total_amount              DECIMAL(15,2) DEFAULT 0.00,
            txn_count                 INT           DEFAULT 0,
            avg_transaction           DECIMAL(15,2) DEFAULT 0.00,
            max_transaction           DECIMAL(15,2) DEFAULT 0.00,
            pct_of_quarterly_expenses DECIMAL(8,2)  DEFAULT 0.00,
            loaded_at                 TIMESTAMP     DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY uq_quarter_cat (`year_quarter`, category_id),
            FOREIGN KEY (category_id) REFERENCES dim_category(category_id)
        )""",

        """CREATE TABLE fact_alerts_summary (
            alert_id       INT AUTO_INCREMENT PRIMARY KEY,
            `year_month`     VARCHAR(7)  NOT NULL UNIQUE,
            total_txns     INT         DEFAULT 0,
            clean_count    INT         DEFAULT 0,
            high_count     INT         DEFAULT 0,
            medium_count   INT         DEFAULT 0,
            outlier_count  INT         DEFAULT 0,
            net_loss_count INT         DEFAULT 0,
            dominant_flag  VARCHAR(50) DEFAULT 'NONE',
            health_status  VARCHAR(10) DEFAULT 'GREEN',
            loaded_at      TIMESTAMP   DEFAULT CURRENT_TIMESTAMP
        )""",
    ]

    with engine.connect() as conn:
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 0"))
        for stmt in tables:
            conn.execute(text(stmt))
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 1"))
        conn.commit()

    log.info("  All tables created [OK]")


# ══════════════════════════════════════════════════════════
# STEP 4 — SEED DIMENSION TABLES
# ══════════════════════════════════════════════════════════
def seed_dimensions(engine):
    log.info("Step 4 -- Seeding dimension tables...")

    categories = [
        (1,  "Sales Revenue",          "Income",  5000000.00),
        (2,  "Service Income",         "Income",  2000000.00),
        (3,  "Consulting Fees",        "Income",  1500000.00),
        (4,  "Interest Income",        "Income",    20000.00),
        (5,  "Rental Income",          "Income",   100000.00),
        (6,  "Other Income",           "Income",   100000.00),
        (7,  "Rent",                   "Expense",  500000.00),
        (8,  "Salaries",               "Expense", 1500000.00),
        (9,  "Utilities",              "Expense",   80000.00),
        (10, "Inventory Purchase",     "Expense", 1000000.00),
        (11, "Marketing",              "Expense",  400000.00),
        (12, "Travel",                 "Expense",  100000.00),
        (13, "Office Supplies",        "Expense",   40000.00),
        (14, "Maintenance",            "Expense",  150000.00),
        (15, "Insurance",              "Expense",  120000.00),
        (16, "Taxes",                  "Expense",  600000.00),
        (17, "Software Subscriptions", "Expense",   60000.00),
        (18, "Miscellaneous",          "Expense",   30000.00),
        (19, "Uncategorized",          "Expense",      None),
    ]
    branches = [
        (1, "Mumbai HQ",     "Mumbai"),
        (2, "Pune Branch",   "Pune"),
        (3, "Nashik Branch", "Nashik"),
    ]

    with engine.connect() as conn:
        for row in categories:
            conn.execute(text(
                "INSERT INTO dim_category "
                "(category_id, category_name, category_type, spend_limit) "
                "VALUES (:a, :b, :c, :d)"
            ), {"a": row[0], "b": row[1], "c": row[2], "d": row[3]})

        for row in branches:
            conn.execute(text(
                "INSERT INTO dim_branch (branch_id, branch_name, city) "
                "VALUES (:a, :b, :c)"
            ), {"a": row[0], "b": row[1], "c": row[2]})

        conn.commit()

        cat_count = conn.execute(text("SELECT COUNT(*) FROM dim_category")).scalar()
        br_count  = conn.execute(text("SELECT COUNT(*) FROM dim_branch")).scalar()

    log.info(f"  dim_category : {cat_count} rows [OK]")
    log.info(f"  dim_branch   : {br_count}  rows [OK]")


# ══════════════════════════════════════════════════════════
# STEP 5 — LOAD ALL FACT TABLES
# ══════════════════════════════════════════════════════════
CAT_MAP = {
    "Sales Revenue":1, "Service Income":2, "Consulting Fees":3,
    "Interest Income":4, "Rental Income":5, "Other Income":6,
    "Rent":7, "Salaries":8, "Utilities":9, "Inventory Purchase":10,
    "Marketing":11, "Travel":12, "Office Supplies":13, "Maintenance":14,
    "Insurance":15, "Taxes":16, "Software Subscriptions":17,
    "Miscellaneous":18, "Uncategorized":19,
}
BRANCH_MAP = {"Mumbai HQ":1, "Pune Branch":2, "Nashik Branch":3}


def load_transactions(engine):
    log.info("  Loading fact_transactions...")
    df = pd.read_csv(INPUT_FILES["fact_transactions"], dtype=str)
    df["category_id"]   = df["category"].map(CAT_MAP).fillna(19).astype(int)
    df["branch_id"]     = df["branch"].map(BRANCH_MAP)
    df["txn_date"]      = pd.to_datetime(df["date"]).dt.date
    df["txn_type"]      = df["type"]
    df["amount"]        = pd.to_numeric(df["amount"], errors="coerce").fillna(0)
    df["outlier_score"] = pd.to_numeric(df["outlier_score"], errors="coerce").fillna(0)
    df = df[df["amount"] > 0]

    keep = ["transaction_id","txn_date","category_id","txn_type","amount",
            "payment_method","party_name","description","branch_id",
            "created_by","alert_flag","alert_severity","outlier_score"]
    df = df[[c for c in keep if c in df.columns]]

    with engine.connect() as conn:
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 0"))
        conn.execute(text("TRUNCATE TABLE fact_transactions"))
        conn.commit()

    df.to_sql("fact_transactions", engine, if_exists="append",
              index=False, chunksize=500, method="multi")

    with engine.connect() as conn:
        conn.execute(text("SET FOREIGN_KEY_CHECKS = 1"))
        conn.commit()
        n = conn.execute(text("SELECT COUNT(*) FROM fact_transactions")).scalar()
    log.info(f"  fact_transactions : {n:,} rows [OK]")


def load_simple(engine, csv_path, table_name, numeric_cols=None, int_cols=None):
    """Generic loader for summary tables that need no FK resolution."""
    log.info(f"  Loading {table_name}...")
    df = pd.read_csv(csv_path)
    for col in (numeric_cols or []):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    for col in (int_cols or []):
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0).astype(int)

    with engine.connect() as conn:
        conn.execute(text(f"TRUNCATE TABLE {table_name}"))
        conn.commit()

    df.to_sql(table_name, engine, if_exists="append",
              index=False, chunksize=500, method="multi")

    with engine.connect() as conn:
        n = conn.execute(text(f"SELECT COUNT(*) FROM {table_name}")).scalar()
    log.info(f"  {table_name} : {n} rows [OK]")


def load_category_breakdown(engine):
    log.info("  Loading fact_category_breakdown...")
    df = pd.read_csv(INPUT_FILES["fact_category_breakdown"])
    df["category_id"] = df["category"].map(CAT_MAP).fillna(19).astype(int)
    keep = ["year_quarter","category_id","total_amount","txn_count",
            "avg_transaction","max_transaction","pct_of_quarterly_expenses"]
    df = df[[c for c in keep if c in df.columns]]
    for col in ["total_amount","avg_transaction","max_transaction","pct_of_quarterly_expenses"]:
        df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    with engine.connect() as conn:
        conn.execute(text("TRUNCATE TABLE fact_category_breakdown"))
        conn.commit()

    df.to_sql("fact_category_breakdown", engine, if_exists="append",
              index=False, chunksize=500, method="multi")

    with engine.connect() as conn:
        n = conn.execute(text("SELECT COUNT(*) FROM fact_category_breakdown")).scalar()
    log.info(f"  fact_category_breakdown : {n} rows [OK]")


# ══════════════════════════════════════════════════════════
# STEP 6 — VERIFY
# ══════════════════════════════════════════════════════════
def verify(engine):
    log.info("Step 6 -- Verification:")
    tables = ["dim_category","dim_branch","fact_transactions",
              "fact_monthly_summary","fact_cash_flow",
              "fact_category_breakdown","fact_alerts_summary"]
    with engine.connect() as conn:
        for t in tables:
            n = conn.execute(text(f"SELECT COUNT(*) FROM {t}")).scalar()
            status = "[OK]" if n > 0 else "[EMPTY -- PROBLEM]"
            log.info(f"  {t:<30}: {n:>6} rows {status}")
    log.info("Done -- connect Power BI to MySQL: smb_financial")


# ══════════════════════════════════════════════════════════
# MAIN
# ══════════════════════════════════════════════════════════
if __name__ == "__main__":
    log.info("=" * 55)
    log.info("SMB Financial Health Monitor -- MySQL Loader")
    log.info("=" * 55)

    create_database()           # Step 1: create DB (no DB needed yet)
    engine = get_engine()       # Step 2: engine with DB selected
    create_tables(engine)       # Step 3: all tables from Python
    seed_dimensions(engine)     # Step 4: dim rows from Python

    log.info("Step 5 -- Loading fact tables...")
    load_transactions(engine)
    load_simple(engine, INPUT_FILES["fact_monthly_summary"],
                "fact_monthly_summary",
                numeric_cols=["total_income","total_expenses","net_profit",
                              "profit_margin_pct","expense_ratio",
                              "mom_revenue_growth_pct","rolling_3m_income",
                              "rolling_3m_expenses"],
                int_cols=["income_txn_count","expense_txn_count"])
    load_simple(engine, INPUT_FILES["fact_cash_flow"],
                "fact_cash_flow",
                numeric_cols=["total_inflow","total_outflow","net_cashflow",
                              "cumulative_position","rolling_3m_net"])
    load_category_breakdown(engine)
    load_simple(engine, INPUT_FILES["fact_alerts_summary"],
                "fact_alerts_summary",
                int_cols=["total_txns","clean_count","high_count",
                          "medium_count","outlier_count","net_loss_count"])

    verify(engine)
