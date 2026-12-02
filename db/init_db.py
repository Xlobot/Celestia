"""
Idempotent database schema initializer for Pipeline RCA.
Applies db/schema.sql safely without dropping existing data.
"""

from pathlib import Path
import sys

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from db.connection import connection_ctx

SCHEMA_PATH = Path(__file__).resolve().parent / "schema.sql"


def apply_schema(schema_path: Path = SCHEMA_PATH) -> None:
    """Execute the idempotent SQL DDL script against PostgreSQL."""
    sql = schema_path.read_text(encoding="utf-8")
    with connection_ctx(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)


if __name__ == "__main__":
    apply_schema()
    print("Applied schema.sql successfully.")
