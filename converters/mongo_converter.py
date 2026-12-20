"""
Converter 1: EC2-1 MongoDB (Port 27017, DB: Expenses) -> Standardized JSON/CSV -> Apache NiFi
Extracts BSON/JSON documents from MongoDB, strips internal _id fields, normalizes currencies,
dates, and categories, and emits clean NDJSON + CSV payloads ready for NiFi ingestion.
"""
import csv
import io
import json
import time
import urllib.request
from datetime import datetime, timezone
from typing import Any, Dict, List, Tuple

from .config import CONFIG, DATA_DIR


def extract_from_mongodb(mode: str = "simulation") -> Tuple[List[Dict[str, Any]], str]:
    """Extract raw expense documents from live EC2-1 MongoDB or local dataset fallback."""
    if mode == "live":
        try:
            from pymongo import MongoClient

            client = MongoClient(
                CONFIG.mongo_host, CONFIG.mongo_port, serverSelectionTimeoutMS=3000
            )
            coll = client[CONFIG.mongo_db][CONFIG.mongo_collection]
            docs = list(coll.find({}))
            return docs, f"live:mongodb://{CONFIG.mongo_host}:{CONFIG.mongo_port}/{CONFIG.mongo_db}"
        except Exception as exc:
            # Graceful fallback if EC2-1 is offline
            docs = json.loads((DATA_DIR / "expenses.json").read_text(encoding="utf-8"))
            return docs, f"fallback:local_json (EC2-1 unreachable: {exc})"

    docs = json.loads((DATA_DIR / "expenses.json").read_text(encoding="utf-8"))
    return docs, f"simulated:mongodb://{CONFIG.mongo_host}:{CONFIG.mongo_port}/{CONFIG.mongo_db}"


def transform_expenses(raw_docs: List[Dict[str, Any]]) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Normalize heterogeneous MongoDB expense documents into a strict Hive-ready schema."""
    cleaned: List[Dict[str, Any]] = []
    transform_log: List[str] = []
    ingested_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    for doc in raw_docs:
        exp_id = str(doc.get("expense_id", "")).strip().upper()
        empno = int(doc.get("empno", 0))
        deptno = int(doc.get("deptno", 0))
        amount = round(float(doc.get("amount", 0.0)), 2)
        currency = str(doc.get("currency", "USD")).strip().upper()
        exp_date = str(doc.get("expense_date", "")).strip()
        category = str(doc.get("category", "Uncategorized")).strip()
        status = str(doc.get("status", "PENDING")).strip().upper()
        payment_method = str(doc.get("payment_method", "Unknown")).strip()
        description = str(doc.get("description", "")).strip().replace(",", ";")

        # Extract year-month partition key for Hive partitioning
        ym = exp_date[:7] if len(exp_date) >= 7 else "2026-01"

        cleaned.append({
            "expense_id": exp_id,
            "empno": empno,
            "deptno": deptno,
            "category": category,
            "amount_usd": amount,
            "currency": currency,
            "expense_date": exp_date,
            "year_month": ym,
            "payment_method": payment_method,
            "status": status,
            "description": description,
            "source_node": "EC2-1:MongoDB:27017",
            "ingested_at": ingested_at,
        })

    transform_log.append(f"Stripped MongoDB BSON _id & normalized {len(cleaned)} expense documents")
    transform_log.append("Derived Hive partition column `year_month` (YYYY-MM) from `expense_date`")
    transform_log.append("Sanitized embedded commas in `description` for CSV/Hive SerDe compatibility")
    return cleaned, transform_log


def to_ndjson(records: List[Dict[str, Any]]) -> str:
    return "\n".join(json.dumps(r) for r in records) + "\n"


def to_csv(records: List[Dict[str, Any]]) -> str:
    if not records:
        return ""
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=list(records[0].keys()))
    writer.writeheader()
    writer.writerows(records)
    return buf.getvalue()


def push_to_nifi(payload: str, endpoint: str) -> Dict[str, Any]:
    """Optional push to a live Apache NiFi ListenHTTP processor."""
    req = urllib.request.Request(
        endpoint,
        data=payload.encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=3) as resp:
            return {"pushed": True, "status_code": resp.status, "endpoint": endpoint}
    except Exception as exc:
        return {"pushed": False, "reason": str(exc), "endpoint": endpoint}


def run_mongo_converter(mode: str = "simulation") -> Dict[str, Any]:
    t0 = time.perf_counter()
    raw_docs, source_info = extract_from_mongodb(mode)
    cleaned, logs = transform_expenses(raw_docs)
    ndjson_payload = to_ndjson(cleaned)
    csv_payload = to_csv(cleaned)
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)

    nifi_push = None
    if mode == "live":
        nifi_push = push_to_nifi(ndjson_payload, CONFIG.nifi_expenses_endpoint)

    return {
        "converter": "MongoDB-to-NiFi Converter",
        "source": source_info,
        "input_format": "BSON / JSON",
        "output_format": "NDJSON + Hive-Ready CSV",
        "records_extracted": len(raw_docs),
        "records_converted": len(cleaned),
        "bytes_generated": len(ndjson_payload.encode("utf-8")),
        "elapsed_ms": elapsed_ms,
        "logs": logs,
        "nifi_push": nifi_push,
        "records": cleaned,
        "ndjson": ndjson_payload,
        "csv": csv_payload,
    }


if __name__ == "__main__":
    res = run_mongo_converter(CONFIG.mode)
    print(f"[MongoConverter] {res['records_converted']} docs converted in {res['elapsed_ms']}ms ({res['source']})")
