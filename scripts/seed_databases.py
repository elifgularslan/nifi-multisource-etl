#!/usr/bin/env python3
"""
Seed EC2-1 (MongoDB:27017 -> Expenses) and EC2-2 (MySQL:3306 -> Employee)
directly from the project CSV/JSON files.
"""
import argparse
import csv
import json
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"


def seed_mongodb():
    try:
        from pymongo import MongoClient
    except ImportError:
        print("[ERROR] pymongo is not installed. Run: pip install pymongo")
        return

    host = os.getenv("MONGO_HOST", "127.0.0.1")
    port = int(os.getenv("MONGO_PORT", "27017"))
    db_name = os.getenv("MONGO_DB", "Expenses")
    coll_name = os.getenv("MONGO_COLLECTION", "expenses")

    with open(DATA_DIR / "expenses.json", encoding="utf-8") as f:
        docs = json.load(f)

    client = MongoClient(host, port, serverSelectionTimeoutMS=5000)
    db = client[db_name]
    coll = db[coll_name]
    coll.delete_many({})
    coll.insert_many(docs)
    print(f"[MongoDB] Inserted {len(docs)} documents into {host}:{port}/{db_name}.{coll_name}")


def seed_mysql():
    try:
        import mysql.connector
    except ImportError:
        print("[ERROR] mysql-connector-python is not installed. Run: pip install mysql-connector-python")
        return

    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "127.0.0.1"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.getenv("MYSQL_USER", "swe307_user"),
        password=os.getenv("MYSQL_PASSWORD", "swe307_password"),
        database=os.getenv("MYSQL_DB", "Employee"),
    )
    cur = conn.cursor()
    cur.execute("DELETE FROM emp")
    cur.execute("DELETE FROM dept")

    with open(DATA_DIR / "dept.csv", newline="", encoding="utf-8") as f:
        depts = list(csv.DictReader(f))
        for d in depts:
            cur.execute(
                "INSERT INTO dept (deptno, dname, loc) VALUES (%s, %s, %s)",
                (int(d["deptno"]), d["dname"].strip(), d["loc"].strip()),
            )

    with open(DATA_DIR / "emp.csv", newline="", encoding="utf-8") as f:
        emps = list(csv.DictReader(f))
        for e in emps:
            mgr = e["mgr"].strip() if e["mgr"].strip() not in ("", "\\000") else None
            comm = float(e["comm"]) if e["comm"].strip() != "" else None
            cur.execute(
                """
                INSERT INTO emp (empno, ename, job, mgr, hiredate, sal, comm, deptno, img)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    int(e["empno"]),
                    e["ename"].strip(),
                    e["job"].strip(),
                    mgr,
                    e["hiredate"].strip(),
                    float(e["sal"]),
                    comm,
                    int(e["deptno"]),
                    e["img"].strip(),
                ),
            )

    conn.commit()
    cur.close()
    conn.close()
    print(f"[MySQL] Inserted {len(depts)} departments and {len(emps)} employees into Employee DB")


def main():
    parser = argparse.ArgumentParser(description="Seed EC2-1 MongoDB and EC2-2 MySQL")
    parser.add_argument("--mongo-only", action="store_true")
    parser.add_argument("--mysql-only", action="store_true")
    args = parser.parse_args()

    if args.mongo_only:
        seed_mongodb()
    elif args.mysql_only:
        seed_mysql()
    else:
        seed_mongodb()
        seed_mysql()


if __name__ == "__main__":
    main()
