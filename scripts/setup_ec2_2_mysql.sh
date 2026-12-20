#!/usr/bin/env bash
# ==============================================================================
# SWE 307 Big Data Project 5 - EC2-2 MySQL Setup
# Target OS: Ubuntu 22.04 / 24.04 LTS on AWS EC2 or Azure VM
# Port: 3306 | Database: Employee | Tables: dept, emp
# ==============================================================================
set -euo pipefail

MYSQL_USER="${MYSQL_USER:-swe307_user}"
MYSQL_PASS="${MYSQL_PASS:-swe307_password}"

echo "[1/5] Installing MySQL Server natively..."
sudo apt-get update -y
sudo DEBIAN_FRONTEND=noninteractive apt-get install -y mysql-server

echo "[2/5] Configuring MySQL to listen on port 3306 for VPC / NiFi access..."
sudo sed -i 's/^bind-address.*/bind-address = 0.0.0.0/' /etc/mysql/mysql.conf.d/mysqld.cnf
sudo systemctl enable mysql
sudo systemctl restart mysql

echo "[3/5] Creating Employee database, user, and schema..."
sudo mysql <<EOF
CREATE DATABASE IF NOT EXISTS Employee;
CREATE USER IF NOT EXISTS '${MYSQL_USER}'@'%' IDENTIFIED BY '${MYSQL_PASS}';
GRANT ALL PRIVILEGES ON Employee.* TO '${MYSQL_USER}'@'%';
FLUSH PRIVILEGES;

USE Employee;

DROP TABLE IF EXISTS emp;
DROP TABLE IF EXISTS dept;

CREATE TABLE dept (
  deptno INT PRIMARY KEY,
  dname  VARCHAR(50) NOT NULL,
  loc    VARCHAR(50) NOT NULL
);

CREATE TABLE emp (
  empno    INT PRIMARY KEY,
  ename    VARCHAR(50) NOT NULL,
  job      VARCHAR(50) NOT NULL,
  mgr      VARCHAR(20) NULL,
  hiredate VARCHAR(30) NOT NULL,
  sal      DECIMAL(10, 2) NOT NULL,
  comm     DECIMAL(10, 2) NULL,
  deptno   INT NOT NULL,
  img      VARCHAR(100) NULL,
  CONSTRAINT fk_emp_dept FOREIGN KEY (deptno) REFERENCES dept(deptno)
);
EOF

echo "[4/5] Seeding Employee tables from data/dept.csv and data/emp.csv..."
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [[ -f "${PROJECT_ROOT}/scripts/seed_databases.py" ]]; then
  python3 "${PROJECT_ROOT}/scripts/seed_databases.py" --mysql-only
fi

echo "[5/5] Verifying row counts..."
sudo mysql -e "USE Employee; SELECT COUNT(*) AS dept_count FROM dept; SELECT COUNT(*) AS emp_count FROM emp;"

echo "=============================================================================="
echo "EC2-2 MySQL is running natively on port 3306."
echo "Remember to open TCP port 3306 in your AWS Security Group / Azure NSG"
echo "for the NiFi/Converter instance IP."
echo "=============================================================================="
