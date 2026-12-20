#!/usr/bin/env bash
# ==============================================================================
# SWE 307 Big Data Project 5 - EC2-1 MongoDB Setup
# Target OS: Ubuntu 22.04 / 24.04 LTS on AWS EC2 or Azure VM
# Port: 27017 | Database: Expenses | Collection: expenses
# ==============================================================================
set -euo pipefail

echo "[1/5] Installing prerequisites..."
sudo apt-get update -y
sudo apt-get install -y gnupg curl

echo "[2/5] Adding official MongoDB 7.0 APT repository..."
curl -fsSL https://www.mongodb.org/static/pgp/server-7.0.asc | \
  sudo gpg -o /usr/share/keyrings/mongodb-server-7.0.gpg --dearmor

CODENAME=$(lsb_release -cs)
if [[ "$CODENAME" != "jammy" && "$CODENAME" != "focal" ]]; then
  CODENAME="jammy"
fi

echo "deb [ arch=amd64,arm64 signed-by=/usr/share/keyrings/mongodb-server-7.0.gpg ] https://repo.mongodb.org/apt/ubuntu ${CODENAME}/mongodb-org/7.0 multiverse" | \
  sudo tee /etc/apt/sources.list.d/mongodb-org-7.0.list

echo "[3/5] Installing MongoDB Community Server natively..."
sudo apt-get update -y
sudo apt-get install -y mongodb-org

echo "[4/5] Configuring MongoDB to listen on port 27017 for VPC / NiFi access..."
sudo sed -i 's/bindIp: 127.0.0.1/bindIp: 0.0.0.0/' /etc/mongod.conf
sudo systemctl enable mongod
sudo systemctl restart mongod

echo "[5/5] Importing Expenses dataset into MongoDB (db: Expenses, collection: expenses)..."
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

if [[ -f "${PROJECT_ROOT}/data/expenses.json" ]]; then
  mongoimport --db Expenses --collection expenses --drop --jsonArray --file "${PROJECT_ROOT}/data/expenses.json"
  echo "Successfully imported Expenses dataset!"
else
  echo "WARNING: ${PROJECT_ROOT}/data/expenses.json not found. Run scripts/seed_databases.py after copying data."
fi

echo "=============================================================================="
echo "EC2-1 MongoDB is running natively on port 27017."
echo "Remember to open TCP port 27017 in your AWS Security Group / Azure NSG"
echo "for the NiFi/Converter instance IP."
echo "=============================================================================="
