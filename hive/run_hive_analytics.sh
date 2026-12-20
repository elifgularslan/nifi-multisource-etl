#!/usr/bin/env bash
# Apache HiveQL Analytics Runner
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
echo "[1/2] Creating Hive External Tables over HDFS (/user/swe307/curated/*)..."
hive -f "${SCRIPT_DIR}/01_create_tables.hql"

echo "[2/2] Running Analytical HiveQL Queries..."
hive -f "${SCRIPT_DIR}/02_analytical_queries.hql"
