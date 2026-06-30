# SMB Financial Health Monitor

An end-to-end data pipeline and analytics dashboard that simulates how a small or medium business can track its financial health — built to demonstrate skills in Python, SQL, database design, and Power BI.

## Overview

Real transaction-level financial data for SMBs is not publicly available, so this project generates a realistic, intentionally imperfect dataset and processes it through a complete ETL pipeline into a business-ready Power BI dashboard.

**Pipeline:** Python (Faker + ETL) → MySQL (Star Schema) → SQL Analysis → Power BI Dashboard

## Dataset

- 15,300+ synthetic financial transactions generated using Python's Faker library
- Intentionally injected data quality issues: missing values, duplicate records, inconsistent date formats, currency formatting errors, sign errors, and category typos — to simulate real-world messy data

## ETL Pipeline (`etl.py`)

Five-stage pipeline, each stage with a single responsibility:

| Stage | Purpose |
|---|---|
| Extract | Read raw data, profile data quality issues, log everything |
| Clean | Fix dates, amounts, categories, sign errors, duplicates, nulls — in a deliberate sequence |
| Validate | Flag (not delete) suspicious transactions using per-category IQR outlier detection and business-rule hard limits |
| Transform | Build four summary tables: monthly P&L, cash flow, category breakdown, alerts |
| Load | Save outputs with timestamped + "latest" versions and a pipeline run manifest |

## Database Design (`load_to_mysql.py`)

MySQL database designed as a **Star Schema**:

- **Dimension tables:** `dim_category`, `dim_branch`
- **Fact tables:** `fact_transactions`, `fact_monthly_summary`, `fact_cash_flow`, `fact_category_breakdown`, `fact_alerts_summary`

Loader handles database/table creation, dimension seeding, foreign key-safe loading order, and post-load verification.

## SQL Analysis (`sql_queries/analysis_queries.sql`)

Analytical queries using CTEs, window functions (RANK, LAG, SUM OVER), and year-over-year comparisons to answer questions like:
- Which expense category is growing fastest?
- What does the monthly cash flow trend look like?
- Which branches are most profitable?

## Power BI Dashboard

Four-page interactive dashboard connected via Import Mode:

1. **Executive Overview** — Revenue, expenses, profit margin, branch and category performance at a glance
2. **Cash Flow Monitor** — Cumulative and monthly cash flow trends
3. **Expense Breakdown** — Category-wise expense analysis with budget limit tracking
4. **Alert Panel** — Flagged transactions by risk level (RED/AMBER/GREEN) and outlier detection

![Executive Overview](dashboard_screenshots/01_executive_overview.png)

## Tech Stack

`Python` `Pandas` `MySQL` `SQL` `Power BI` `DAX` `Faker`

## Key Learnings

- Designed a Star Schema and resolved a real foreign key / category_id mapping issue between text-based source data and numeric database IDs
- Implemented per-category statistical outlier detection (IQR) instead of a single global threshold
- Built a re-runnable, idempotent loading pipeline using TRUNCATE + chunked inserts

## Author

Ashish Kadam — www.linkedin.com/in/ashish-kadam03 | Ashishkadam2004@gmail.com
