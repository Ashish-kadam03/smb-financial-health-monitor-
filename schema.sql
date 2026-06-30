-- ═══════════════════════════════════════════════════════════
-- SMB FINANCIAL HEALTH MONITOR — Analytical SQL Queries
-- ═══════════════════════════════════════════════════════════
-- Database : smb_financial
-- These queries answer real business questions and
-- demonstrate: CTEs, Window Functions, RANK(), rolling
-- averages, conditional aggregation, and correlated logic.
-- ═══════════════════════════════════════════════════════════

USE smb_financial;


-- ═══════════════════════════════════════════════════════════
-- QUERY 1 — Monthly P&L with MoM Growth and Running Total
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "How is the business performing month by month?
--    Are we growing or declining? What's our total
--    accumulated profit/loss since we started?"
--
-- SQL concepts used:
--   CTE            : clean separation of steps
--   LAG()          : look at the previous row's value
--   SUM() OVER()   : cumulative (running) total
--   ROUND()        : clean decimal output
-- ═══════════════════════════════════════════════════════════

WITH monthly_base AS (
    -- Step 1: aggregate raw transactions into monthly P&L
    -- We use conditional aggregation with CASE WHEN inside SUM()
    -- This is more efficient than two separate subqueries
    -- because we scan fact_transactions only ONCE.
    --
    -- CASE WHEN inside SUM():
    --   For each row, if it's Income → add the amount, else add 0
    --   MySQL sums all those values → total income for the month
    SELECT
        DATE_FORMAT(txn_date, '%Y-%m') AS `year_month`,
        -- DATE_FORMAT turns "2024-01-15" → "2024-01"
        -- consistent with your ETL output format

        SUM(CASE WHEN txn_type = 'Income'
                 THEN amount ELSE 0 END)        AS total_income,

        SUM(CASE WHEN txn_type = 'Expense'
                 THEN amount ELSE 0 END)        AS total_expenses,

        COUNT(CASE WHEN txn_type = 'Income'
                   THEN 1 END)                  AS income_count,
        -- COUNT(CASE ... THEN 1 END) counts only matching rows
        -- NULL values are ignored by COUNT — so non-matching
        -- rows (where ELSE gives NULL) are automatically skipped

        COUNT(CASE WHEN txn_type = 'Expense'
                   THEN 1 END)                  AS expense_count

    FROM fact_transactions
    GROUP BY DATE_FORMAT(txn_date, '%Y-%m')
    ORDER BY `year_month`
),

monthly_with_profit AS (
    -- Step 2: calculate derived metrics from step 1
    -- We separate this into its own CTE so we can reuse
    -- net_profit below without repeating the formula
    SELECT
        `year_month`,
        total_income,
        total_expenses,
        income_count,
        expense_count,

        -- Net profit: straightforward subtraction
        (total_income - total_expenses)         AS net_profit,

        -- Profit margin %: what % of revenue is kept?
        -- NULLIF(total_income, 0): if income is 0, return NULL
        -- This prevents division by zero (which crashes MySQL)
        -- NULL / anything = NULL, which is safer than an error
        ROUND(
            (total_income - total_expenses)
            / NULLIF(total_income, 0) * 100
        , 2)                                    AS profit_margin_pct,

        -- Expense ratio: what fraction of income is spent?
        ROUND(
            total_expenses / NULLIF(total_income, 0)
        , 4)                                    AS expense_ratio

    FROM monthly_base
)

-- Step 3: add window functions on top of step 2
SELECT
    `year_month`,
    total_income,
    total_expenses,
    net_profit,
    profit_margin_pct,
    expense_ratio,
    income_count,
    expense_count,

    -- LAG(): look at the previous row's value
    -- LAG(col, 1) = 1 row back (previous month)
    -- OVER (ORDER BY year_month): defines the order of "previous"
    -- The result: each row knows last month's income
    LAG(total_income, 1) OVER (ORDER BY `year_month`)
                                                AS prev_month_income,

    -- Month-over-month revenue growth %
    -- Formula: (this month - last month) / last month × 100
    -- NULLIF handles the first month (no previous month = NULL)
    ROUND(
        (total_income - LAG(total_income, 1) OVER (ORDER BY `year_month`))
        / NULLIF(LAG(total_income, 1) OVER (ORDER BY `year_month`), 0)
        * 100
    , 2)                                        AS mom_growth_pct,

    -- Cumulative net profit since day one
    -- SUM() OVER (ORDER BY ...) with no PARTITION BY means:
    -- sum everything from the first row up to and including
    -- the current row — a running total
    -- This is the single most important business health signal:
    -- when this goes negative, the business is in trouble
    SUM(net_profit) OVER (ORDER BY `year_month`
                          ROWS BETWEEN UNBOUNDED PRECEDING
                          AND CURRENT ROW)      AS cumulative_profit,
    -- ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW:
    -- "from the very first row to this row"
    -- This is the explicit way to write a running total.
    -- Without this clause, MySQL might include future rows too.

    -- 3-month rolling average of income (smooths seasonal spikes)
    ROUND(
        AVG(total_income) OVER (
            ORDER BY `year_month`
            ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
            -- "2 PRECEDING AND CURRENT ROW" = this row + 2 before it
            -- = a 3-month window
        )
    , 2)                                        AS rolling_3m_avg_income

FROM monthly_with_profit
ORDER BY `year_month`;


-- ═══════════════════════════════════════════════════════════
-- QUERY 2 — Top 3 Expense Categories per Quarter (RANK)
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "Which categories are eating most of our budget
--    each quarter? Is Salaries always #1? Has Marketing
--    crept up recently?"
--
-- SQL concepts used:
--   CTE              : isolate aggregation step
--   DENSE_RANK()     : rank categories within each quarter
--   PARTITION BY     : rank resets for each quarter
--   Filter on rank   : WHERE in outer query on window result
-- ═══════════════════════════════════════════════════════════

WITH quarterly_spend AS (
    -- Aggregate expenses by quarter and category
    SELECT
        -- QUARTER() returns 1-4; YEAR() returns the year
        -- We combine them into "2024-Q1" format
        CONCAT(YEAR(txn_date), '-Q', QUARTER(txn_date))
                                                AS year_quarter,

        c.category_name,
        c.category_type,

        SUM(t.amount)                           AS total_spend,
        COUNT(*)                                AS txn_count,
        ROUND(AVG(t.amount), 2)                 AS avg_transaction

    FROM fact_transactions t
    -- JOIN to dim_category to get the category name
    -- INNER JOIN: only rows that match in both tables
    -- Every transaction has a category_id, so no rows lost
    INNER JOIN dim_category c
        ON t.category_id = c.category_id

    -- Only look at expenses for this ranking
    WHERE t.txn_type = 'Expense'

    GROUP BY
        CONCAT(YEAR(txn_date), '-Q', QUARTER(txn_date)),
        c.category_name,
        c.category_type
),

ranked_spend AS (
    -- Apply DENSE_RANK() to rank categories within each quarter
    SELECT
        year_quarter,
        category_name,
        total_spend,
        txn_count,
        avg_transaction,

        -- DENSE_RANK(): rank by total_spend descending
        -- PARTITION BY year_quarter: ranking RESETS for each quarter
        --   Without PARTITION BY: ranking is global (useless here)
        --   With PARTITION BY: rank 1 = highest spend in THAT quarter
        -- Why DENSE_RANK not RANK?
        --   RANK:       1, 1, 3 (skips 2 after a tie)
        --   DENSE_RANK: 1, 1, 2 (no gaps — cleaner for top-N)
        DENSE_RANK() OVER (
            PARTITION BY year_quarter
            ORDER BY total_spend DESC
        )                                       AS spend_rank,

        -- What % of that quarter's total expense is this category?
        ROUND(
            total_spend
            / SUM(total_spend) OVER (PARTITION BY year_quarter)
            * 100
        , 2)                                    AS pct_of_quarter_spend
        -- SUM() OVER (PARTITION BY year_quarter): sum for the whole
        -- quarter without collapsing rows — window function magic

    FROM quarterly_spend
)

-- Final output: only top 3 per quarter
-- You CANNOT filter on window function results with WHERE
-- (window functions run after WHERE) — that's why we need
-- the outer query / CTE approach
SELECT
    year_quarter,
    spend_rank,
    category_name,
    total_spend,
    pct_of_quarter_spend,
    txn_count,
    avg_transaction
FROM ranked_spend
WHERE spend_rank <= 3      -- filter AFTER ranking is done
ORDER BY year_quarter, spend_rank;


-- ═══════════════════════════════════════════════════════════
-- QUERY 3 — Cash Flow Risk Detection
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "Which months had dangerously high expense ratios?
--    How many consecutive loss months have there been?
--    What is the business's overall financial trajectory?"
--
-- SQL concepts used:
--   CTE              : multi-step logic
--   LAG()            : compare to previous month
--   CASE WHEN        : business rule logic
--   Conditional flag : derived risk column
-- ═══════════════════════════════════════════════════════════

WITH monthly_cashflow AS (
    SELECT
        DATE_FORMAT(txn_date, '%Y-%m')          AS year_month,
        SUM(CASE WHEN txn_type = 'Income'
                 THEN amount ELSE 0 END)        AS inflow,
        SUM(CASE WHEN txn_type = 'Expense'
                 THEN amount ELSE 0 END)        AS outflow
    FROM fact_transactions
    GROUP BY DATE_FORMAT(txn_date, '%Y-%m')
),

cashflow_with_metrics AS (
    SELECT
        year_month,
        inflow,
        outflow,
        (inflow - outflow)                      AS net_cashflow,

        -- Expense ratio: > 1.0 means spending more than earning
        ROUND(outflow / NULLIF(inflow, 0), 4)   AS expense_ratio,

        -- Cumulative cash position
        SUM(inflow - outflow) OVER (
            ORDER BY year_month
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        )                                       AS cumulative_position,

        -- Was last month also a loss? (LAG to look back 1 row)
        LAG(inflow - outflow, 1) OVER (
            ORDER BY year_month
        )                                       AS prev_month_net,

        -- 3-month rolling average of net cash flow
        ROUND(
            AVG(inflow - outflow) OVER (
                ORDER BY year_month
                ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
            )
        , 2)                                    AS rolling_3m_net

    FROM monthly_cashflow
)

SELECT
    year_month,
    ROUND(inflow, 2)            AS total_inflow,
    ROUND(outflow, 2)           AS total_outflow,
    ROUND(net_cashflow, 2)      AS net_cashflow,
    expense_ratio,
    ROUND(cumulative_position, 2) AS cumulative_position,
    rolling_3m_net,

    -- Risk flag: multi-condition CASE WHEN
    -- Evaluated top to bottom — first match wins
    CASE
        WHEN cumulative_position < 0
            THEN 'CRITICAL — Cumulative loss'
        WHEN net_cashflow < 0 AND prev_month_net < 0
            THEN 'HIGH — Consecutive loss months'
        WHEN expense_ratio > 0.90
            THEN 'MEDIUM — Expenses > 90% of revenue'
        WHEN expense_ratio > 0.75
            THEN 'LOW — Expenses > 75% of revenue'
        ELSE 'HEALTHY'
    END                         AS risk_flag,

    -- Trend direction compared to previous month
    CASE
        WHEN net_cashflow > prev_month_net  THEN 'IMPROVING'
        WHEN net_cashflow < prev_month_net  THEN 'DECLINING'
        WHEN prev_month_net IS NULL         THEN 'FIRST MONTH'
        ELSE                                     'STABLE'
    END                         AS trend_direction

FROM cashflow_with_metrics
ORDER BY year_month;


-- ═══════════════════════════════════════════════════════════
-- QUERY 4 — Outlier Transaction Report
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "Show me all suspicious transactions — what are they,
--    how much above normal are they, and who was involved?"
--
-- SQL concepts used:
--   JOIN              : enrich transaction data
--   PERCENTILE logic  : compare to category average
--   Ordered results   : worst offenders first
-- ═══════════════════════════════════════════════════════════

WITH category_stats AS (
    -- Calculate normal range per category
    -- Used to show how far each outlier deviates
    SELECT
        category_id,
        ROUND(AVG(amount), 2)   AS avg_amount,
        ROUND(MAX(amount), 2)   AS max_amount,
        COUNT(*)                AS total_txns
    FROM fact_transactions
    WHERE alert_flag = 'CLEAN'  -- stats based on normal transactions only
    GROUP BY category_id
)

SELECT
    t.transaction_id,
    t.txn_date,
    c.category_name,
    c.category_type,
    t.txn_type,
    ROUND(t.amount, 2)              AS amount,
    t.alert_flag,
    t.alert_severity,
    t.outlier_score,
    t.party_name,
    b.branch_name,

    -- How many times above the category average?
    ROUND(t.amount / NULLIF(cs.avg_amount, 0), 1)
                                    AS times_above_avg,

    cs.avg_amount                   AS category_avg_amount,

    -- How much extra was spent vs the average?
    ROUND(t.amount - cs.avg_amount, 2)
                                    AS excess_amount

FROM fact_transactions t
INNER JOIN dim_category c
    ON t.category_id = c.category_id
LEFT JOIN dim_branch b
    ON t.branch_id = b.branch_id
    -- LEFT JOIN: keep all transactions even if branch_id is NULL
    -- INNER JOIN would drop transactions without a branch
LEFT JOIN category_stats cs
    ON t.category_id = cs.category_id

WHERE t.alert_flag IN ('OUTLIER_AMOUNT', 'EXCEEDS_CATEGORY_LIMIT')

ORDER BY t.outlier_score DESC, t.amount DESC;
-- Worst offenders (highest outlier_score) first


-- ═══════════════════════════════════════════════════════════
-- QUERY 5 — Vendor / Customer Spend Analysis
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "Who are our top 10 vendors by spend?
--    Which vendors have suspicious transaction patterns
--    (many small payments that add up to a large total)?"
--
-- SQL concepts used:
--   GROUP BY multiple columns
--   HAVING           : filter on aggregated values
--   DENSE_RANK()     : rank vendors by spend
--   Ratio analysis   : avg vs max transaction
-- ═══════════════════════════════════════════════════════════

WITH vendor_summary AS (
    SELECT
        t.party_name,
        c.category_name,

        COUNT(*)                        AS total_transactions,
        ROUND(SUM(t.amount), 2)         AS total_spend,
        ROUND(AVG(t.amount), 2)         AS avg_transaction,
        ROUND(MAX(t.amount), 2)         AS max_transaction,
        ROUND(MIN(t.amount), 2)         AS min_transaction,

        -- How many of this vendor's transactions were flagged?
        SUM(CASE WHEN t.alert_flag != 'CLEAN' THEN 1 ELSE 0 END)
                                        AS flagged_count,

        -- Date range of transactions with this vendor
        MIN(t.txn_date)                 AS first_transaction,
        MAX(t.txn_date)                 AS last_transaction

    FROM fact_transactions t
    INNER JOIN dim_category c
        ON t.category_id = c.category_id
    WHERE t.txn_type = 'Expense'
      AND t.party_name != 'Unknown Party'
    GROUP BY t.party_name, c.category_name

    -- HAVING filters on aggregated values
    -- You CANNOT use WHERE for this because WHERE runs
    -- before GROUP BY (before totals exist).
    -- HAVING runs AFTER GROUP BY (totals already computed).
    -- Rule: WHERE filters rows, HAVING filters groups.
    HAVING COUNT(*) >= 3               -- only vendors with 3+ transactions
)

SELECT
    party_name,
    category_name,
    total_transactions,
    total_spend,
    avg_transaction,
    max_transaction,
    flagged_count,
    first_transaction,
    last_transaction,

    -- Rank vendors by total spend (across all categories)
    DENSE_RANK() OVER (ORDER BY total_spend DESC)
                                        AS spend_rank,

    -- Fragmentation ratio: avg / max
    -- Low ratio (close to 0) = many small payments to same vendor
    -- Could indicate invoice splitting (suspicious in auditing)
    ROUND(avg_transaction / NULLIF(max_transaction, 0), 2)
                                        AS fragmentation_ratio,

    -- Flag potentially fragmented payment patterns
    CASE
        WHEN avg_transaction / NULLIF(max_transaction, 0) < 0.3
         AND total_transactions > 10
            THEN 'REVIEW — Possible invoice splitting'
        WHEN flagged_count > 0
            THEN 'REVIEW — Has flagged transactions'
        ELSE 'NORMAL'
    END                                 AS audit_flag

FROM vendor_summary
ORDER BY total_spend DESC
LIMIT 20;


-- ═══════════════════════════════════════════════════════════
-- QUERY 6 — Year-over-Year Comparison (2023 vs 2024)
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "Is 2024 better or worse than 2023?
--    Which months improved? Which declined?
--    What's the YoY growth rate per category?"
--
-- SQL concepts used:
--   Self-referencing CTEs   : same table queried twice
--   Conditional aggregation : pivot years into columns
--   YoY calculation         : compare two periods
-- ═══════════════════════════════════════════════════════════

WITH monthly_by_year AS (
    -- Get monthly income and expense for each year separately
    -- We use conditional aggregation to "pivot" years into columns
    -- so each month name appears once with both years' data
    SELECT
        DATE_FORMAT(txn_date, '%m')     AS month_num,   -- "01" to "12"

        -- 2023 columns
        SUM(CASE WHEN YEAR(txn_date) = 2023 AND txn_type = 'Income'
                 THEN amount ELSE 0 END) AS income_2023,
        SUM(CASE WHEN YEAR(txn_date) = 2023 AND txn_type = 'Expense'
                 THEN amount ELSE 0 END) AS expense_2023,

        -- 2024 columns
        SUM(CASE WHEN YEAR(txn_date) = 2024 AND txn_type = 'Income'
                 THEN amount ELSE 0 END) AS income_2024,
        SUM(CASE WHEN YEAR(txn_date) = 2024 AND txn_type = 'Expense'
                 THEN amount ELSE 0 END) AS expense_2024

    FROM fact_transactions
    WHERE YEAR(txn_date) IN (2023, 2024)
    GROUP BY DATE_FORMAT(txn_date, '%m')
)

SELECT
    month_num,
    -- Get month name from the number (neat trick)
    MONTHNAME(STR_TO_DATE(month_num, '%m'))  AS month_name,

    ROUND(income_2023, 2)           AS income_2023,
    ROUND(income_2024, 2)           AS income_2024,
    ROUND(expense_2023, 2)          AS expense_2023,
    ROUND(expense_2024, 2)          AS expense_2024,

    -- Net profit both years
    ROUND(income_2023 - expense_2023, 2) AS net_2023,
    ROUND(income_2024 - expense_2024, 2) AS net_2024,

    -- YoY revenue growth
    ROUND(
        (income_2024 - income_2023)
        / NULLIF(income_2023, 0) * 100
    , 2)                            AS revenue_yoy_growth_pct,

    -- Did revenue improve or decline?
    CASE
        WHEN income_2024 > income_2023  THEN '↑ Growth'
        WHEN income_2024 < income_2023  THEN '↓ Decline'
        ELSE                                 '→ Flat'
    END                             AS revenue_trend,

    -- Did profitability improve?
    CASE
        WHEN (income_2024 - expense_2024) > (income_2023 - expense_2023)
            THEN '↑ More profitable'
        WHEN (income_2024 - expense_2024) < (income_2023 - expense_2023)
            THEN '↓ Less profitable'
        ELSE
            '→ Same'
    END                             AS profitability_trend

FROM monthly_by_year
ORDER BY month_num;


-- ═══════════════════════════════════════════════════════════
-- BONUS QUERY — Executive Summary (single-number KPIs)
-- ═══════════════════════════════════════════════════════════
-- Business question:
--   "Give me the 10 numbers I need to know about this
--    business in 30 seconds."
-- This query feeds your Power BI KPI cards directly.
-- ═══════════════════════════════════════════════════════════

SELECT
    -- Total revenue
    ROUND(SUM(CASE WHEN txn_type='Income'  THEN amount ELSE 0 END), 2)
                                AS total_revenue,

    -- Total expenses
    ROUND(SUM(CASE WHEN txn_type='Expense' THEN amount ELSE 0 END), 2)
                                AS total_expenses,

    -- Net profit (can be negative)
    ROUND(
        SUM(CASE WHEN txn_type='Income'  THEN amount ELSE 0 END) -
        SUM(CASE WHEN txn_type='Expense' THEN amount ELSE 0 END)
    , 2)                        AS net_profit,

    -- Overall profit margin
    ROUND(
        (SUM(CASE WHEN txn_type='Income'  THEN amount ELSE 0 END) -
         SUM(CASE WHEN txn_type='Expense' THEN amount ELSE 0 END))
        / NULLIF(SUM(CASE WHEN txn_type='Income' THEN amount ELSE 0 END), 0)
        * 100
    , 2)                        AS overall_margin_pct,

    -- Total transactions
    COUNT(*)                    AS total_transactions,

    -- Flagged transaction count
    SUM(CASE WHEN alert_flag != 'CLEAN' THEN 1 ELSE 0 END)
                                AS flagged_transactions,

    -- Flagged transaction %
    ROUND(
        SUM(CASE WHEN alert_flag != 'CLEAN' THEN 1 ELSE 0 END)
        / COUNT(*) * 100
    , 1)                        AS flagged_pct,

    -- Date range
    MIN(txn_date)               AS data_from,
    MAX(txn_date)               AS data_to,

    -- How many distinct categories used
    COUNT(DISTINCT category_id) AS categories_used

FROM fact_transactions;