# SWE 307 Big Data Project 5 — Multi-Source ETL with Apache NiFi, Hadoop HDFS & HiveQL

<p align="center">
  <a href="README.md"><strong>🇬🇧 English</strong></a> ·
  <a href="README.tr.md"><strong>🇹🇷 Türkçe</strong></a>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Apache%20NiFi-ETL%20Orchestration-f59e0b?style=for-the-badge" alt="Apache NiFi" />
  <img src="https://img.shields.io/badge/MongoDB%20%2B%20MySQL-Multi--Source-06b6d4?style=for-the-badge" alt="Multi-Source" />
  <img src="https://img.shields.io/badge/Hadoop%20HDFS%20%2B%20HiveQL-Analytics-8b5cf6?style=for-the-badge" alt="Hadoop & HiveQL" />
  <img src="https://img.shields.io/badge/Python-3.9%2B-10b981?style=for-the-badge" alt="Python 3.9+" />
</p>

An end-to-end Extract-Transform-Load (ETL) and Big Data Analytics platform built for **SWE 307 Big Data Project 5**. It extracts heterogeneous datasets from two separate cloud database servers (**EC2-1 MongoDB** on port `27017` and **EC2-2 MySQL** on port `3306`), normalizes them through dedicated **Converters**, ingests and routes them via **Apache NiFi** into **Hadoop HDFS**, and runs cross-source **Analytical Work with HiveQL** — all controllable from a modern web dashboard.

> For step-by-step live demo & verification instructions (covering every node in Figure 1 via both terminal and UI), see **[TEST_AND_DEMO_GUIDE.md](TEST_AND_DEMO_GUIDE.md)**.

---

## Architecture (Figure 1)

```mermaid
flowchart LR
    subgraph EC2_1["EC2-1 · Port 27017"]
        MONGO[("MongoDB\nDB: Expenses\n(BSON / JSON)")]
    end

    subgraph EC2_2["EC2-2 · Port 3306"]
        MYSQL[("MySQL\nDB: Employee\n(emp, dept)")]
    end

    CONV1["Converter 1\nMongoDB → NDJSON/CSV"]
    CONV2["Converter 2\nMySQL → NDJSON/CSV"]

    subgraph HADOOP_NODE["Main Big Data Node (Linux VM)"]
        NIFI(("Apache NiFi\nJolt · Validate · PutHDFS"))
        subgraph HADOOP["Hadoop Ecosystem"]
            HDFS[("HDFS\n/user/swe307/")]
            HIVE(("Apache Hive\nswe307_analytics"))
            HIVE --> HDFS
        end
        NIFI --> HDFS
    end

    ANALYZE["Analytical Work\nwith HiveQL"]

    MONGO -->|27017| CONV1 --> NIFI
    MYSQL -->|3306| CONV2 --> NIFI
    HIVE --> ANALYZE
```

---

## Dashboard Screenshots

### 1. Architecture Topology & Real-Time Telemetry
Live Figure 1 architecture visualizer, KPI telemetry cards, cross-source Department Payroll vs. Expenses chart, and Monthly Expense Trend chart.
![Overview & Architecture](docs/screenshots/01_overview_topology.png)

### 2. ETL Converters & Apache NiFi Flow
Side-by-side transformation logs for both Converters, Apache NiFi Flow processor definitions (`GetMongo`, `ExecuteSQL`, `ConvertAvroToJSON`, `JoltTransformJSON`, `ConvertRecord`, `PutHDFS`), and pipeline execution history.
![Converters & NiFi Flow](docs/screenshots/02_etl_converters_nifi.png)

### 3. Hadoop HDFS Explorer
Interactive namespace explorer for `/user/swe307/raw/*` and `/user/swe307/curated/*` with replication metadata and live NDJSON/CSV block preview.
![Hadoop HDFS Explorer](docs/screenshots/03_hdfs_explorer.png)

### 4. Analytical Work with HiveQL Workbench
Interactive HiveQL query workbench with 6 one-click cross-source analytical presets joining MySQL Employees/Departments with MongoDB Expenses.
![HiveQL Analytics Workbench](docs/screenshots/04_hiveql_analytics.png)

### 5. Source Data Explorer (Employees + Avatars & Expenses)
Cleaned employee directory from `emp.csv` + `dept.csv` (with generated portraits `smith.jpg`–`miller.jpg`) and the normalized MongoDB Expenses ledger.
![Employees & Expenses Explorer](docs/screenshots/05_employees_expenses.png)

---

## Key Features & Data Transformations

- **Direct OS Deployment**: Every component—MongoDB, MySQL, Hadoop HDFS, Apache Hive, Apache NiFi, Python Converters, and the Web Dashboard—is configured for direct installation on Ubuntu / AWS EC2 / Azure VMs or local machines.
- **Dual Execution Modes**:
  - `simulation` (default): Runs out-of-the-box on any Windows/macOS/Linux machine with **zero external web framework dependencies** (Python standard library + local HDFS mirror + SQLite-backed HiveQL engine).
  - `live`: Connects directly to real AWS EC2 / Azure VM instances (`EC2-1:27017`, `EC2-2:3306`, NiFi `ListenHTTP`, WebHDFS, HiveServer2).
- **Converter 1 (`converters/mongo_converter.py`)**:
  - Extracts BSON/JSON documents from `Expenses.expenses` on EC2-1 (`:27017`).
  - Strips MongoDB `_id`, standardizes currency/status fields, sanitizes embedded commas for Hive CSV SerDe, and derives the `year_month` (`YYYY-MM`) partition column.
- **Converter 2 (`converters/mysql_converter.py`)**:
  - Extracts `emp` and `dept` tables from `Employee` DB on EC2-2 (`:3306`).
  - Fixes legacy anomalies in `emp.csv`: converts `KING`'s `\000` manager sentinel to `NULL`, normalizes empty `comm` fields to `0.00`, parses `DD-MON-YYYY` dates (e.g. `17-DEC-1980`) to ISO-8601 (`1980-12-17`), computes `total_comp = sal + comm`, and enriches with department metadata.

---

## Project Structure

```text
swe307-nifi-etl/
├── README.md                          # English documentation
├── README.tr.md                       # Turkish documentation
├── .env.example                       # Native EC2 / NiFi / HDFS / Hive configuration
├── requirements.txt                   # Optional DB drivers (pymongo, mysql-connector-python)
├── data/
│   ├── emp.csv                        # Exact employee dataset from SWE 307 Project 5 PDF
│   ├── dept.csv                       # Exact department dataset from SWE 307 Project 5 PDF
│   ├── expenses.csv                   # Expenses dataset (28 records linked to empno/deptno)
│   ├── expenses.json                  # JSON array for mongoimport on EC2-1
│   └── images/                        # Employee portrait JPGs (smith.jpg .. miller.jpg)
├── converters/
│   ├── config.py                      # Environment & endpoint configuration
│   ├── mongo_converter.py             # Converter 1: EC2-1 MongoDB -> NDJSON/CSV -> NiFi
│   ├── mysql_converter.py             # Converter 2: EC2-2 MySQL -> NDJSON/CSV -> NiFi
│   └── etl_engine.py                  # Unified ETL orchestrator & HiveQL engine
├── nifi/
│   ├── swe307_etl_flow.json           # Importable Apache NiFi Process Group flow definition
│   └── jolt_specs/
│       ├── expenses_jolt.json         # JoltTransformJSON spec for MongoDB Expenses
│       └── employee_jolt.json         # JoltTransformJSON spec for MySQL Employees
├── hive/
│   ├── 01_create_tables.hql           # Hive External Tables & Cross-Source View DDL
│   ├── 02_analytical_queries.hql      # 5+ Analytical HiveQL Queries
│   └── run_hive_analytics.sh          # Native Hive CLI runner
├── scripts/                           # Ubuntu / AWS EC2 / Azure setup scripts
│   ├── setup_ec2_1_mongodb.sh         # MongoDB 7.0 install & seed on EC2-1 (:27017)
│   ├── setup_ec2_2_mysql.sh           # MySQL 8.0 install & seed on EC2-2 (:3306)
│   ├── setup_hadoop_hive_nifi.sh      # OpenJDK 11, Hadoop, Hive & NiFi installer
│   ├── seed_databases.py              # Python seeder for MongoDB & MySQL
│   ├── generate_avatars.py            # Generates employee avatar JPGs & expenses.json
│   └── capture_screenshots.py         # Captures UI screenshots automatically
├── web/
│   ├── app.py                         # Zero-dependency Python native HTTP & REST API server
│   └── static/                        # Modern dark glassmorphic dashboard (HTML/CSS/JS)
└── docs/screenshots/                  # Captured dashboard screenshots
```

---

## Quick Start (Local Run)

No external web framework packages required — runs directly on **Python 3.9+**:

```bash
# 1. Clone or enter the project folder
cd swe307-nifi-etl

# 2. Launch the native ETL Control Center & Dashboard
python web/app.py
```

Open your browser at **[http://127.0.0.1:8050](http://127.0.0.1:8050)**.

You can also run the individual converters directly from the CLI:

```bash
python -m converters.mongo_converter
python -m converters.mysql_converter
```

---

## Cloud Deployment on AWS EC2 / Azure VMs

### Step 1 — Provision EC2-1 (MongoDB, Port `27017`)
Open TCP `27017` in your AWS Security Group / Azure NSG, copy the repo to EC2-1, and run:
```bash
chmod +x scripts/setup_ec2_1_mongodb.sh
./scripts/setup_ec2_1_mongodb.sh
```

### Step 2 — Provision EC2-2 (MySQL, Port `3306`)
Open TCP `3306` in your AWS Security Group / Azure NSG, copy the repo to EC2-2, and run:
```bash
pip3 install mysql-connector-python
chmod +x scripts/setup_ec2_2_mysql.sh
./scripts/setup_ec2_2_mysql.sh
```

### Step 3 — Provision Main Node (Hadoop HDFS + Apache Hive + Apache NiFi)
On your main Linux VM (Ubuntu 22.04/24.04, 8 GB+ RAM):
```bash
chmod +x scripts/setup_hadoop_hive_nifi.sh
./scripts/setup_hadoop_hive_nifi.sh
source ~/.bashrc
```
Start Apache NiFi and import `nifi/swe307_etl_flow.json`:
```bash
$NIFI_HOME/bin/nifi.sh start
```

### Step 4 — Configure Live Endpoints & Run HiveQL Analytics
```bash
cp .env.example .env
# Edit .env: set ETL_MODE=live, MONGO_HOST=<EC2-1-IP>, MYSQL_HOST=<EC2-2-IP>

pip3 install -r requirements.txt
./hive/run_hive_analytics.sh
python3 web/app.py
```

---

## Sample Analytical HiveQL Queries

The project includes ready-to-run analytical queries in [`hive/02_analytical_queries.hql`](hive/02_analytical_queries.hql) and in the interactive HiveQL Workbench:
1. **Department Payroll vs. Expenses (Cross-Source Join)** — joins EC2-2 MySQL `departments` & `employees` with EC2-1 MongoDB `expenses`.
2. **Top Employee Spenders & Expense-to-Salary Ratio** — identifies highest spenders as a percentage of salary.
3. **Expense Breakdown by Category & Approval Status** — aggregates approved vs. pending transactions per category.
4. **Monthly Expense Trend (`year_month` Partition)** — tracks monthly spend velocity across 2026.
5. **Manager Span of Control & Team Budgets** — self-joins employee hierarchy to compute team payroll & expenses.
6. **Compensation & Spending by Job Role** — compares base salary, commission, and expenses across roles.
