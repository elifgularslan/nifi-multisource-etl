-- =============================================================================
-- SWE 307 Big Data Project 5 - Apache Hive Schema Definition (HiveQL)
-- Maps curated HDFS datasets written by Apache NiFi into Hive External Tables
-- =============================================================================

CREATE DATABASE IF NOT EXISTS swe307_analytics
COMMENT 'SWE 307 Project 5: Multi-Source ETL (MongoDB + MySQL -> NiFi -> HDFS -> Hive)';

USE swe307_analytics;

-- 1. Departments (Source: EC2-2 MySQL:3306 -> Converter -> NiFi -> HDFS)
DROP TABLE IF EXISTS departments;
CREATE EXTERNAL TABLE departments (
    deptno      INT,
    dname       STRING,
    loc         STRING,
    source_node STRING,
    ingested_at STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/swe307/curated/departments'
TBLPROPERTIES ("skip.header.line.count"="1");

-- 2. Employees (Source: EC2-2 MySQL:3306 -> Converter -> NiFi -> HDFS)
DROP TABLE IF EXISTS employees;
CREATE EXTERNAL TABLE employees (
    empno       INT,
    ename       STRING,
    job         STRING,
    mgr         INT,
    hiredate    STRING,
    sal         DOUBLE,
    comm        DOUBLE,
    total_comp  DOUBLE,
    deptno      INT,
    dname       STRING,
    loc         STRING,
    img         STRING,
    source_node STRING,
    ingested_at STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/swe307/curated/employees'
TBLPROPERTIES ("skip.header.line.count"="1");

-- 3. Expenses (Source: EC2-1 MongoDB:27017 -> Converter -> NiFi -> HDFS)
DROP TABLE IF EXISTS expenses;
CREATE EXTERNAL TABLE expenses (
    expense_id     STRING,
    empno          INT,
    deptno         INT,
    category       STRING,
    amount_usd     DOUBLE,
    currency       STRING,
    expense_date   STRING,
    year_month     STRING,
    payment_method STRING,
    status         STRING,
    description    STRING,
    source_node    STRING,
    ingested_at    STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/swe307/curated/expenses'
TBLPROPERTIES ("skip.header.line.count"="1");

-- 4. Unified Cross-Source Analytical View (MySQL Employee/Dept + MongoDB Expenses)
CREATE OR REPLACE VIEW vw_employee_expense_summary AS
SELECT
    e.empno,
    e.ename,
    e.job,
    d.dname,
    d.loc,
    e.sal,
    e.comm,
    e.total_comp,
    COUNT(x.expense_id) AS expense_count,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS total_expenses_usd
FROM employees e
JOIN departments d ON e.deptno = d.deptno
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY e.empno, e.ename, e.job, d.dname, d.loc, e.sal, e.comm, e.total_comp;

SHOW TABLES;
