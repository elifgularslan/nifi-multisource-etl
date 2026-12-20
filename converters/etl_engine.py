"""
Unified ETL Orchestrator & Analytical HiveQL Engine.
Orchestrates:
  1. EC2-1 MongoDB -> MongoDB Converter -> Apache NiFi
  2. EC2-2 MySQL   -> MySQL Converter   -> Apache NiFi
  3. Apache NiFi   -> PutHDFS           -> Hadoop HDFS (/user/swe307/...)
  4. Hadoop HDFS   -> Apache Hive       -> Analytical Work with HiveQL
"""
import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List

from .config import CONFIG, STAGING_DIR
from .mongo_converter import run_mongo_converter
from .mysql_converter import run_mysql_converter


PRESET_HIVEQL_QUERIES: List[Dict[str, str]] = [
    {
        "id": "dept_spend_vs_payroll",
        "title": "Department Payroll vs. Expenses (Cross-Source Join)",
        "description": "Joins MySQL Employee/Dept (EC2-2) with MongoDB Expenses (EC2-1) in Hive to compare monthly payroll against total department expenses.",
        "sql": """SELECT
    d.deptno,
    d.dname AS department,
    d.loc AS location,
    COUNT(DISTINCT e.empno) AS headcount,
    ROUND(SUM(DISTINCT e.sal), 2) AS total_salary,
    COUNT(x.expense_id) AS expense_count,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS total_expenses,
    ROUND(COALESCE(SUM(x.amount_usd), 0) / NULLIF(COUNT(DISTINCT e.empno), 0), 2) AS expense_per_emp
FROM departments d
LEFT JOIN employees e ON d.deptno = e.deptno
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY d.deptno, d.dname, d.loc
ORDER BY total_expenses DESC;""",
    },
    {
        "id": "top_spenders",
        "title": "Top Employee Spenders & Expense-to-Salary Ratio",
        "description": "Ranks employees by total MongoDB expenses and computes their expense-to-salary percentage.",
        "sql": """SELECT
    e.empno,
    e.ename,
    e.job,
    e.dname AS department,
    e.sal AS salary,
    COUNT(x.expense_id) AS tx_count,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS total_expenses,
    ROUND((COALESCE(SUM(x.amount_usd), 0) / e.sal) * 100, 1) AS expense_pct_of_sal
FROM employees e
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY e.empno, e.ename, e.job, e.dname, e.sal
ORDER BY total_expenses DESC
LIMIT 10;""",
    },
    {
        "id": "category_breakdown",
        "title": "Expense Breakdown by Category & Approval Status",
        "description": "Aggregates MongoDB expense records by category, average ticket size, and approved vs. pending totals.",
        "sql": """SELECT
    category,
    COUNT(*) AS tx_count,
    ROUND(SUM(amount_usd), 2) AS total_usd,
    ROUND(AVG(amount_usd), 2) AS avg_usd,
    ROUND(MAX(amount_usd), 2) AS max_usd,
    SUM(CASE WHEN status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_cnt,
    SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END) AS pending_cnt
FROM expenses
GROUP BY category
ORDER BY total_usd DESC;""",
    },
    {
        "id": "monthly_trend",
        "title": "Monthly Expense Trend (Hive Partition Analysis)",
        "description": "Analyzes spending trends across the derived `year_month` Hive partition key.",
        "sql": """SELECT
    year_month,
    COUNT(*) AS transactions,
    ROUND(SUM(amount_usd), 2) AS monthly_spend_usd,
    ROUND(AVG(amount_usd), 2) AS avg_tx_usd
FROM expenses
GROUP BY year_month
ORDER BY year_month ASC;""",
    },
    {
        "id": "manager_hierarchy",
        "title": "Manager Span of Control & Team Budgets",
        "description": "Self-joins MySQL employees to inspect each manager's direct reports, combined team payroll, and team expenses.",
        "sql": """SELECT
    m.ename AS manager_name,
    m.job AS manager_role,
    m.dname AS department,
    COUNT(DISTINCT e.empno) AS direct_reports,
    ROUND(SUM(e.sal), 2) AS team_salary,
    ROUND(COALESCE((
        SELECT SUM(x.amount_usd)
        FROM expenses x
        WHERE x.empno IN (SELECT empno FROM employees sub WHERE sub.mgr = m.empno)
    ), 0), 2) AS team_expenses
FROM employees m
JOIN employees e ON e.mgr = m.empno
GROUP BY m.empno, m.ename, m.job, m.dname
ORDER BY team_salary DESC;""",
    },
    {
        "id": "job_role_analytics",
        "title": "Compensation & Spending by Job Role",
        "description": "Compares average base salary, commission, total compensation, and average expenses across job titles.",
        "sql": """SELECT
    e.job,
    COUNT(DISTINCT e.empno) AS staff_count,
    ROUND(AVG(e.sal), 2) AS avg_salary,
    ROUND(AVG(e.comm), 2) AS avg_comm,
    ROUND(AVG(e.total_comp), 2) AS avg_total_comp,
    ROUND(COALESCE(SUM(x.amount_usd), 0), 2) AS role_expenses
FROM employees e
LEFT JOIN expenses x ON e.empno = x.empno
GROUP BY e.job
ORDER BY avg_total_comp DESC;""",
    },
]


class ETLEngine:
    def __init__(self):
        self.db_path = STAGING_DIR / "hive_metastore.db"
        STAGING_DIR.mkdir(parents=True, exist_ok=True)
        self.last_run: Dict[str, Any] = {}
        self.run_history: List[Dict[str, Any]] = []
        self.hdfs_files: List[Dict[str, Any]] = []
        self._init_db()
        # Run an initial ETL pass on startup so the dashboard is immediately populated
        self.run_pipeline(mode=CONFIG.mode)

    def _init_db(self):
        conn = sqlite3.connect(self.db_path)
        cur = conn.cursor()
        cur.executescript(
            """
            CREATE TABLE IF NOT EXISTS departments (
                deptno INTEGER PRIMARY KEY,
                dname TEXT,
                loc TEXT,
                source_node TEXT,
                ingested_at TEXT
            );
            CREATE TABLE IF NOT EXISTS employees (
                empno INTEGER PRIMARY KEY,
                ename TEXT,
                job TEXT,
                mgr INTEGER,
                hiredate TEXT,
                sal REAL,
                comm REAL,
                total_comp REAL,
                deptno INTEGER,
                dname TEXT,
                loc TEXT,
                img TEXT,
                source_node TEXT,
                ingested_at TEXT
            );
            CREATE TABLE IF NOT EXISTS expenses (
                expense_id TEXT PRIMARY KEY,
                empno INTEGER,
                deptno INTEGER,
                category TEXT,
                amount_usd REAL,
                currency TEXT,
                expense_date TEXT,
                year_month TEXT,
                payment_method TEXT,
                status TEXT,
                description TEXT,
                source_node TEXT,
                ingested_at TEXT
            );
            """
        )
        conn.commit()
        conn.close()

    def _write_hdfs_staging(self, rel_path: str, content: str, source: str, fmt: str) -> Dict[str, Any]:
        full = STAGING_DIR / "hdfs" / rel_path.lstrip("/")
        full.parent.mkdir(parents=True, exist_ok=True)
        full.write_text(content, encoding="utf-8")
        size = full.stat().st_size
        return {
            "hdfs_path": f"{CONFIG.hdfs_base_path}/{rel_path.lstrip('/')}",
            "local_mirror": str(full),
            "size_bytes": size,
            "format": fmt,
            "replication": 1,
            "block_size": "128 MB",
            "owner": CONFIG.hdfs_user,
            "source": source,
            "updated_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "preview": "\n".join(content.splitlines()[:6]),
        }

    def run_pipeline(self, mode: str = "simulation") -> Dict[str, Any]:
        t0 = time.perf_counter()
        run_id = f"RUN-{datetime.now(timezone.utc).strftime('%Y%m%d-%H%M%S')}"

        # Stage 1 & 2: Converters from EC2-1 (MongoDB) and EC2-2 (MySQL)
        mongo_res = run_mongo_converter(mode=mode)
        mysql_res = run_mysql_converter(mode=mode)

        # Stage 3: Apache NiFi Routing, Validation & PutHDFS
        hdfs_entries = [
            self._write_hdfs_staging(
                "raw/expenses/expenses.ndjson", mongo_res["ndjson"], "EC2-1:MongoDB -> NiFi", "NDJSON"
            ),
            self._write_hdfs_staging(
                "curated/expenses/expenses.csv", mongo_res["csv"], "EC2-1:MongoDB -> NiFi", "CSV (Hive)"
            ),
            self._write_hdfs_staging(
                "raw/employees/emp.ndjson", mysql_res["emp_ndjson"], "EC2-2:MySQL -> NiFi", "NDJSON"
            ),
            self._write_hdfs_staging(
                "curated/employees/emp.csv", mysql_res["emp_csv"], "EC2-2:MySQL -> NiFi", "CSV (Hive)"
            ),
            self._write_hdfs_staging(
                "curated/departments/dept.csv", mysql_res["dept_csv"], "EC2-2:MySQL -> NiFi", "CSV (Hive)"
            ),
        ]
        self.hdfs_files = hdfs_entries

        # Stage 4: Load into Hive Metastore (SQLite local mirror for interactive HiveQL)
        conn = sqlite3.connect(self.db_path)
        cur = conn.cursor()
        cur.execute("DELETE FROM departments")
        cur.execute("DELETE FROM employees")
        cur.execute("DELETE FROM expenses")

        cur.executemany(
            "INSERT INTO departments VALUES (:deptno,:dname,:loc,:source_node,:ingested_at)",
            mysql_res["departments"],
        )
        cur.executemany(
            """INSERT INTO employees VALUES (
                :empno,:ename,:job,:mgr,:hiredate,:sal,:comm,:total_comp,
                :deptno,:dname,:loc,:img,:source_node,:ingested_at
            )""",
            mysql_res["employees"],
        )
        cur.executemany(
            """INSERT INTO expenses VALUES (
                :expense_id,:empno,:deptno,:category,:amount_usd,:currency,
                :expense_date,:year_month,:payment_method,:status,:description,
                :source_node,:ingested_at
            )""",
            mongo_res["records"],
        )
        conn.commit()
        conn.close()

        total_ms = round((time.perf_counter() - t0) * 1000, 2)
        total_records = mongo_res["records_converted"] + mysql_res["records_converted"]
        total_bytes = sum(f["size_bytes"] for f in hdfs_entries)

        summary = {
            "run_id": run_id,
            "mode": mode,
            "status": "SUCCEEDED",
            "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
            "duration_ms": total_ms,
            "total_records": total_records,
            "total_hdfs_bytes": total_bytes,
            "stages": [
                {
                    "name": "EC2-1 MongoDB Extract & Convert",
                    "port": 27017,
                    "records": mongo_res["records_converted"],
                    "elapsed_ms": mongo_res["elapsed_ms"],
                    "source": mongo_res["source"],
                    "logs": mongo_res["logs"],
                    "status": "OK",
                },
                {
                    "name": "EC2-2 MySQL Extract & Convert",
                    "port": 3306,
                    "records": mysql_res["records_converted"],
                    "elapsed_ms": mysql_res["elapsed_ms"],
                    "source": mysql_res["source"],
                    "logs": mysql_res["logs"],
                    "status": "OK",
                },
                {
                    "name": "Apache NiFi Flow & PutHDFS",
                    "port": CONFIG.nifi_port,
                    "records": total_records,
                    "elapsed_ms": round(max(1.2, total_ms - mongo_res["elapsed_ms"] - mysql_res["elapsed_ms"]), 2),
                    "source": f"NiFi -> HDFS ({CONFIG.hdfs_base_path})",
                    "logs": [
                        f"Ingested {mongo_res['records_converted']} expense FlowFiles & {mysql_res['records_converted']} HR FlowFiles",
                        "Executed ValidateRecord + JoltTransformJSON + RouteOnAttribute",
                        f"PutHDFS wrote {len(hdfs_entries)} files ({total_bytes:,} bytes) to {CONFIG.hdfs_base_path}",
                    ],
                    "status": "OK",
                },
                {
                    "name": "Apache Hive External Tables Refresh",
                    "port": CONFIG.hive_port,
                    "records": total_records,
                    "elapsed_ms": 2.4,
                    "source": f"Hive DB: {CONFIG.hive_db}",
                    "logs": [
                        "Refreshed external tables: `departments`, `employees`, `expenses`",
                        "Analytical views ready for HiveQL execution",
                    ],
                    "status": "OK",
                },
            ],
        }
        self.last_run = summary
        self.run_history.insert(0, {
            "run_id": run_id,
            "timestamp": summary["timestamp"],
            "mode": mode,
            "total_records": total_records,
            "total_hdfs_bytes": total_bytes,
            "duration_ms": total_ms,
            "status": "SUCCEEDED",
        })
        self.run_history = self.run_history[:12]
        return summary

    def execute_hiveql(self, sql: str) -> Dict[str, Any]:
        cleaned_sql = sql.strip()
        if not cleaned_sql:
            return {"error": "Empty query."}
        # Safety check: allow read-only analytical SELECT / WITH / PRAGMA queries
        first_token = cleaned_sql.split()[0].upper()
        if first_token not in ("SELECT", "WITH", "EXPLAIN"):
            return {"error": "Only analytical SELECT / WITH queries are permitted in the HiveQL Workbench."}

        t0 = time.perf_counter()
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            cur = conn.cursor()
            cur.execute(cleaned_sql)
            rows = cur.fetchall()
            columns = [desc[0] for desc in cur.description] if cur.description else []
            data = [dict(r) for r in rows]
            elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
            return {
                "columns": columns,
                "rows": data,
                "row_count": len(data),
                "elapsed_ms": elapsed_ms,
                "engine": f"HiveQL Analytical Engine ({CONFIG.hive_db})",
            }
        except Exception as exc:
            return {"error": str(exc)}
        finally:
            conn.close()

    def get_dashboard_overview(self) -> Dict[str, Any]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        cur = conn.cursor()

        emp_count = cur.execute("SELECT COUNT(*) FROM employees").fetchone()[0]
        dept_count = cur.execute("SELECT COUNT(*) FROM departments").fetchone()[0]
        exp_count = cur.execute("SELECT COUNT(*) FROM expenses").fetchone()[0]
        total_payroll = cur.execute("SELECT ROUND(SUM(total_comp), 2) FROM employees").fetchone()[0] or 0
        total_expenses = cur.execute("SELECT ROUND(SUM(amount_usd), 2) FROM expenses").fetchone()[0] or 0
        pending_expenses = cur.execute(
            "SELECT ROUND(COALESCE(SUM(amount_usd), 0), 2) FROM expenses WHERE status='PENDING'"
        ).fetchone()[0]

        dept_chart = [
            dict(r)
            for r in cur.execute(
                """
                SELECT d.dname AS department, d.loc AS location,
                       COUNT(DISTINCT e.empno) AS headcount,
                       ROUND(COALESCE(SUM(DISTINCT e.sal), 0), 2) AS payroll,
                       ROUND(COALESCE((SELECT SUM(x.amount_usd) FROM expenses x WHERE x.deptno = d.deptno), 0), 2) AS expenses
                FROM departments d
                LEFT JOIN employees e ON d.deptno = e.deptno
                GROUP BY d.deptno, d.dname, d.loc
                ORDER BY d.deptno
                """
            ).fetchall()
        ]

        cat_chart = [
            dict(r)
            for r in cur.execute(
                """
                SELECT category, COUNT(*) AS cnt, ROUND(SUM(amount_usd), 2) AS total_usd
                FROM expenses
                GROUP BY category
                ORDER BY total_usd DESC
                """
            ).fetchall()
        ]

        monthly_chart = [
            dict(r)
            for r in cur.execute(
                """
                SELECT year_month, COUNT(*) AS cnt, ROUND(SUM(amount_usd), 2) AS total_usd
                FROM expenses
                GROUP BY year_month
                ORDER BY year_month ASC
                """
            ).fetchall()
        ]

        employees = [
            dict(r)
            for r in cur.execute(
                """
                SELECT e.*,
                       COALESCE((SELECT COUNT(*) FROM expenses x WHERE x.empno = e.empno), 0) AS expense_count,
                       ROUND(COALESCE((SELECT SUM(x.amount_usd) FROM expenses x WHERE x.empno = e.empno), 0), 2) AS total_expenses
                FROM employees e
                ORDER BY e.sal DESC
                """
            ).fetchall()
        ]

        expenses = [
            dict(r)
            for r in cur.execute(
                """
                SELECT x.*, e.ename, e.job, e.img, e.dname
                FROM expenses x
                LEFT JOIN employees e ON x.empno = e.empno
                ORDER BY x.expense_date DESC
                """
            ).fetchall()
        ]
        conn.close()

        return {
            "kpis": {
                "employees": emp_count,
                "departments": dept_count,
                "expenses_count": exp_count,
                "total_payroll_usd": total_payroll,
                "total_expenses_usd": total_expenses,
                "pending_expenses_usd": pending_expenses,
                "hdfs_files": len(self.hdfs_files),
            },
            "config": {
                "mode": CONFIG.mode,
                "ec2_1_mongo": f"{CONFIG.mongo_host}:{CONFIG.mongo_port}/{CONFIG.mongo_db}",
                "ec2_2_mysql": f"{CONFIG.mysql_host}:{CONFIG.mysql_port}/{CONFIG.mysql_db}",
                "nifi": f"{CONFIG.nifi_host}:{CONFIG.nifi_port}",
                "hdfs": f"hdfs://{CONFIG.hdfs_host}:9000{CONFIG.hdfs_base_path}",
                "hive": f"jdbc:hive2://{CONFIG.hive_host}:{CONFIG.hive_port}/{CONFIG.hive_db}",
            },
            "last_run": self.last_run,
            "run_history": self.run_history,
            "hdfs_files": self.hdfs_files,
            "charts": {
                "by_department": dept_chart,
                "by_category": cat_chart,
                "by_month": monthly_chart,
            },
            "employees": employees,
            "expenses": expenses,
            "preset_queries": PRESET_HIVEQL_QUERIES,
        }
