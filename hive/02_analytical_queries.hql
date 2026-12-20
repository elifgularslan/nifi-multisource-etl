-- =============================================================================
-- SWE 307 Big Data Project 5 - Analytical Work with HiveQL
-- Cross-Source Analytics joining EC2-1 MongoDB (Expenses) & EC2-2 MySQL (Employee)
-- =============================================================================
USE swe307_analytics;

-- Query 1: Department Payroll vs. Total Expenses (Cross-Source Join)
SELECT
    d.deptno,
    d.dname AS department,
    d.loc AS location,
    COUNT(DISTINCT e.empno) AS headcount,
    ROUND(SUM(DISTINCT e.sal), 2) AS total_salary,
    COUNT(x.expense_id) AS expense_count,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS total_expenses_usd
FROM departments d
LEFT JOIN employees e ON d.deptno = e.deptno
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY d.deptno, d.dname, d.loc
ORDER BY total_expenses_usd DESC;

-- Query 2: Top 10 Employee Spenders & Expense-to-Salary Percentage
SELECT
    e.empno,
    e.ename,
    e.job,
    e.dname,
    e.sal,
    COUNT(x.expense_id) AS tx_count,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS total_expenses_usd,
    ROUND((COALESCE(SUM(x.amount_usd), 0) / e.sal) * 100, 1) AS expense_pct_of_sal
FROM employees e
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY e.empno, e.ename, e.job, e.dname, e.sal
ORDER BY total_expenses_usd DESC
LIMIT 10;

-- Query 3: Expense Breakdown by Category & Approval Status
SELECT
    category,
    COUNT(*) AS tx_count,
    ROUND(SUM(amount_usd), 2) AS total_usd,
    ROUND(AVG(amount_usd), 2) AS avg_usd,
    ROUND(MAX(amount_usd), 2) AS max_usd,
    SUM(CASE WHEN status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_cnt,
    SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END) AS pending_cnt
FROM expenses
GROUP BY category
ORDER BY total_usd DESC;

-- Query 4: Monthly Expense Trend by Partition Key (year_month)
SELECT
    year_month,
    COUNT(*) AS transactions,
    ROUND(SUM(amount_usd), 2) AS monthly_spend_usd,
    ROUND(AVG(amount_usd), 2) AS avg_tx_usd
FROM expenses
GROUP BY year_month
ORDER BY year_month ASC;

-- Query 5: Job Role Compensation & Expense Analytics
SELECT
    e.job,
    COUNT(DISTINCT e.empno) AS staff_count,
    ROUND(AVG(e.sal), 2) AS avg_salary,
    ROUND(AVG(e.comm), 2) AS avg_comm,
    ROUND(AVG(e.total_comp), 2) AS avg_total_comp,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS total_role_expenses
FROM employees e
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY e.job
ORDER BY avg_total_comp DESC;
