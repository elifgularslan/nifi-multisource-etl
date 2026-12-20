"""Configuration loader for native EC2-1 (MongoDB), EC2-2 (MySQL), NiFi, HDFS, and Hive."""
import os
from dataclasses import dataclass
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
STAGING_DIR = ROOT_DIR / "staging_hdfs"


def _load_dotenv():
    env_file = ROOT_DIR / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


_load_dotenv()


@dataclass
class ETLConfig:
    mode: str = os.getenv("ETL_MODE", "simulation")  # "simulation" | "live"

    # EC2-1: MongoDB (Expenses)
    mongo_host: str = os.getenv("MONGO_HOST", "127.0.0.1")
    mongo_port: int = int(os.getenv("MONGO_PORT", "27017"))
    mongo_db: str = os.getenv("MONGO_DB", "Expenses")
    mongo_collection: str = os.getenv("MONGO_COLLECTION", "expenses")

    # EC2-2: MySQL (Employee)
    mysql_host: str = os.getenv("MYSQL_HOST", "127.0.0.1")
    mysql_port: int = int(os.getenv("MYSQL_PORT", "3306"))
    mysql_db: str = os.getenv("MYSQL_DB", "Employee")
    mysql_user: str = os.getenv("MYSQL_USER", "swe307_user")
    mysql_password: str = os.getenv("MYSQL_PASSWORD", "swe307_password")

    # Apache NiFi
    nifi_host: str = os.getenv("NIFI_HOST", "127.0.0.1")
    nifi_port: int = int(os.getenv("NIFI_PORT", "8080"))
    nifi_expenses_endpoint: str = os.getenv(
        "NIFI_LISTEN_HTTP_EXPENSES", "http://127.0.0.1:8091/ingest/expenses"
    )
    nifi_employees_endpoint: str = os.getenv(
        "NIFI_LISTEN_HTTP_EMPLOYEES", "http://127.0.0.1:8092/ingest/employees"
    )

    # Hadoop HDFS
    hdfs_host: str = os.getenv("HDFS_NAMENODE_HOST", "127.0.0.1")
    hdfs_webhdfs_port: int = int(os.getenv("HDFS_WEBHDFS_PORT", "9870"))
    hdfs_user: str = os.getenv("HDFS_USER", "hadoop")
    hdfs_base_path: str = os.getenv("HDFS_BASE_PATH", "/user/swe307")

    # Apache Hive
    hive_host: str = os.getenv("HIVE_HOST", "127.0.0.1")
    hive_port: int = int(os.getenv("HIVE_PORT", "10000"))
    hive_db: str = os.getenv("HIVE_DB", "swe307_analytics")


CONFIG = ETLConfig()
