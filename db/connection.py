"""
Database connection manager for the Pipeline RCA system.
Provides thread-safe PostgreSQL connection pooling, safe SQLAlchemy URL construction,
SSL/statement-timeout hardening, and environment validation.
"""

from contextlib import contextmanager
import logging
import os
from pathlib import Path
import threading
from typing import Any, Iterator, Optional

import psycopg2
import psycopg2.extras
import psycopg2.pool
from sqlalchemy import create_engine
from sqlalchemy.engine import Engine, URL

logger = logging.getLogger(__name__)

# Load .env file manually if present (avoids strict dependency on python-dotenv)
_env_file = Path(__file__).resolve().parent.parent / ".env"
if _env_file.exists():
    with open(_env_file, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())

# ─────────────────────────────────────────────
# DYNAMIC CONFIG & RUNTIME SECURITY POLICY
# ─────────────────────────────────────────────
ENVIRONMENT = os.environ.get("ENVIRONMENT", "development").strip().lower() or "development"
_DEV_DEFAULT_PASSWORD = "123"


def _resolve_db_password(strict: bool = False) -> str:
    env_pw = os.environ.get("DB_PASSWORD")
    if strict and ENVIRONMENT in ("production", "staging"):
        if not env_pw or env_pw == _DEV_DEFAULT_PASSWORD:
            raise RuntimeError(
                f"Unsafe DB_PASSWORD configuration for ENVIRONMENT={ENVIRONMENT}. "
                "Set a strong DB_PASSWORD in the environment or secret manager."
            )
    if not env_pw:
        return _DEV_DEFAULT_PASSWORD
    return env_pw


DB_CONFIG: dict[str, Any] = {
    "host":     os.environ.get("DB_HOST", "localhost"),
    "port":     int(os.environ.get("DB_PORT", 5432)),
    "dbname":   os.environ.get("DB_NAME", "pipeline_rca"),
    "user":     os.environ.get("DB_USER", "postgres"),
    "password": _resolve_db_password(strict=False),
}

DB_SSLMODE = os.environ.get(
    "DB_SSLMODE",
    "require" if ENVIRONMENT in ("production", "staging") else "prefer",
)
DB_POOL_MIN = max(1, int(os.environ.get("DB_POOL_MIN", 1)))
DB_POOL_MAX = max(DB_POOL_MIN, int(os.environ.get("DB_POOL_MAX", 10)))
DB_CONNECT_TIMEOUT = max(1, int(os.environ.get("DB_CONNECT_TIMEOUT", 5)))
DB_STATEMENT_TIMEOUT_MS = max(1000, int(os.environ.get("DB_STATEMENT_TIMEOUT_MS", 30000)))

_POOL_LOCK = threading.RLock()
_PG_POOL: Optional[psycopg2.pool.ThreadedConnectionPool] = None
_SA_ENGINE: Optional[Engine] = None


def _build_sqlalchemy_url() -> URL:
    """Construct SQLAlchemy URL safely without raw password string interpolation."""
    return URL.create(
        drivername="postgresql+psycopg2",
        username=DB_CONFIG["user"],
        password=DB_CONFIG["password"],
        host=DB_CONFIG["host"],
        port=int(DB_CONFIG["port"]),
        database=DB_CONFIG["dbname"],
        query={"sslmode": DB_SSLMODE},
    )


def _connect_kwargs() -> dict[str, Any]:
    return {
        "host": DB_CONFIG["host"],
        "port": DB_CONFIG["port"],
        "dbname": DB_CONFIG["dbname"],
        "user": DB_CONFIG["user"],
        "password": DB_CONFIG["password"],
        "sslmode": DB_SSLMODE,
        "connect_timeout": DB_CONNECT_TIMEOUT,
        "options": f"-c statement_timeout={DB_STATEMENT_TIMEOUT_MS}",
    }


def _get_pool() -> psycopg2.pool.ThreadedConnectionPool:
    """Lazily initialize and return the thread-safe psycopg2 connection pool."""
    global _PG_POOL
    with _POOL_LOCK:
        if _PG_POOL is None or getattr(_PG_POOL, "closed", False):
            _resolve_db_password(strict=True)
            if ENVIRONMENT == "development" and DB_CONFIG["password"] == _DEV_DEFAULT_PASSWORD:
                logger.warning("Using development fallback DB password; configure .env for production.")
            _PG_POOL = psycopg2.pool.ThreadedConnectionPool(
                minconn=DB_POOL_MIN,
                maxconn=DB_POOL_MAX,
                **_connect_kwargs(),
            )
        return _PG_POOL


def close_pool() -> None:
    """Cleanly dispose all pooled PostgreSQL connections and the SQLAlchemy engine."""
    global _PG_POOL, _SA_ENGINE
    with _POOL_LOCK:
        if _PG_POOL is not None and not getattr(_PG_POOL, "closed", False):
            _PG_POOL.closeall()
        _PG_POOL = None
        if _SA_ENGINE is not None:
            _SA_ENGINE.dispose()
        _SA_ENGINE = None


def validate_runtime_config() -> dict[str, Any]:
    """Validate security-critical database and token settings for the active runtime environment."""
    issues = []
    if ENVIRONMENT in ("production", "staging"):
        if DB_CONFIG["password"] == _DEV_DEFAULT_PASSWORD:
            issues.append("Default dev DB password cannot be used in production/staging.")
        if DB_SSLMODE not in ("require", "verify-ca", "verify-full"):
            issues.append(f"DB_SSLMODE='{DB_SSLMODE}' must enforce TLS (require/verify-ca/verify-full).")
        token_secret = os.environ.get("AUTH_TOKEN_SECRET", "")
        if len(token_secret) < 32:
            issues.append("AUTH_TOKEN_SECRET must be at least 32 characters in production/staging.")
    return {
        "environment": ENVIRONMENT,
        "sslmode": DB_SSLMODE,
        "pool_min": DB_POOL_MIN,
        "pool_max": DB_POOL_MAX,
        "statement_timeout_ms": DB_STATEMENT_TIMEOUT_MS,
        "is_valid": len(issues) == 0,
        "issues": issues,
    }


@contextmanager
def connection_ctx(commit: bool = False) -> Iterator[psycopg2.extensions.connection]:
    """Borrow a pooled psycopg2 connection, handle transactions safely, and return it."""
    pool = _get_pool()
    conn = pool.getconn()
    try:
        # Recover cleanly if the server dropped an idle socket
        if conn.closed:
            pool.putconn(conn, close=True)
            conn = pool.getconn()
        yield conn
        if commit:
            conn.commit()
    except Exception:
        try:
            if not conn.closed:
                conn.rollback()
        except Exception:
            pass
        raise
    finally:
        try:
            if not conn.closed and not commit:
                conn.rollback()
        except Exception:
            pass
        pool.putconn(conn, close=bool(conn.closed))


def get_connection() -> psycopg2.extensions.connection:
    """Return a standalone hardened psycopg2 connection (prefer connection_ctx() for pooling)."""
    return psycopg2.connect(**_connect_kwargs())


def get_engine() -> Engine:
    """Return the singleton SQLAlchemy engine configured with QueuePool and pre-ping."""
    global _SA_ENGINE
    with _POOL_LOCK:
        if _SA_ENGINE is None:
            _SA_ENGINE = create_engine(
                _build_sqlalchemy_url(),
                pool_size=DB_POOL_MIN,
                max_overflow=max(DB_POOL_MAX - DB_POOL_MIN, 1),
                pool_pre_ping=True,
                pool_recycle=1800,
                connect_args={
                    "connect_timeout": DB_CONNECT_TIMEOUT,
                    "options": f"-c statement_timeout={DB_STATEMENT_TIMEOUT_MS}",
                },
            )
        return _SA_ENGINE


def test_connection() -> bool:
    """Quick sanity check - returns True if pooled Postgres connection is reachable."""
    try:
        with connection_ctx(commit=False) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                result = cur.fetchone()
                return bool(result and result[0] == 1)
    except Exception as e:
        print(f"Connection failed: {type(e).__name__}")
        return False


def pool_health() -> dict[str, Any]:
    """Return non-sensitive connection pool telemetry for operations diagnostics."""
    cfg = validate_runtime_config()
    reachable = test_connection()
    with _POOL_LOCK:
        in_use = len(getattr(_PG_POOL, "_used", {})) if _PG_POOL else 0
        idle = len(getattr(_PG_POOL, "_pool", [])) if _PG_POOL else 0
    return {
        **cfg,
        "reachable": reachable,
        "host": DB_CONFIG["host"],
        "port": DB_CONFIG["port"],
        "dbname": DB_CONFIG["dbname"],
        "connections_in_use": in_use,
        "connections_idle": idle,
    }


def fetch_all(query: str, params: tuple | None = None) -> list[dict]:
    """Run a parameterized SELECT using the pool and return rows as dicts."""
    with connection_ctx(commit=False) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(query, params)
            return [dict(row) for row in cur.fetchall()]


def execute(query: str, params: tuple | None = None) -> None:
    """Run a parameterized INSERT / UPDATE / DELETE statement using the pool."""
    with connection_ctx(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)


def execute_returning(query: str, params: tuple | None = None):
    """Run a parameterized INSERT/UPDATE ... RETURNING and return the first column."""
    with connection_ctx(commit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(query, params)
            result = cur.fetchone()
    return result[0] if result else None


def fetch_one_returning(query: str, params: tuple | None = None) -> Optional[dict[str, Any]]:
    """Run a parameterized INSERT/UPDATE ... RETURNING inside a committed transaction and return a dict."""
    with connection_ctx(commit=True) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(query, params)
            row = cur.fetchone()
            return dict(row) if row else None
