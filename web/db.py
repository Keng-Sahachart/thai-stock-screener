"""PostgreSQL connection pool and JSON-safe serialization helpers for the web dashboard."""

from contextlib import contextmanager
from datetime import date, datetime
from decimal import Decimal
import math
import os
from typing import Any, Dict, Iterable, List, Optional

from dotenv import load_dotenv
from psycopg2.extras import RealDictCursor
from psycopg2.pool import ThreadedConnectionPool

load_dotenv()

_pool: Optional[ThreadedConnectionPool] = None


def init_pool() -> ThreadedConnectionPool:
    """Initialize the global PostgreSQL ThreadedConnectionPool."""
    global _pool
    if _pool is None:
        _pool = ThreadedConnectionPool(
            minconn=1,
            maxconn=10,
            host=os.getenv("posql_host", "localhost"),
            port=os.getenv("posql_port", "5432"),
            dbname=os.getenv("posql_db", "stocks"),
            user=os.getenv("posql_user", "postgres"),
            password=os.getenv("posql_password", "postgres"),
            connect_timeout=10,
        )
    return _pool


def close_pool() -> None:
    """Close all connections in the pool."""
    global _pool
    if _pool is not None:
        _pool.closeall()
        _pool = None


@contextmanager
def get_cursor():
    """Yield a RealDictCursor from the connection pool, rolling back on error."""
    pool = init_pool()
    conn = pool.getconn()
    try:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            yield cur
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        pool.putconn(conn)


def sanitize_value(val: Any) -> Any:
    """Convert DB values (Decimal, date, datetime, NaN/Inf) into JSON-safe primitives."""
    if val is None:
        return None
    if isinstance(val, Decimal):
        f = float(val)
        return f if math.isfinite(f) else None
    if isinstance(val, float):
        return val if math.isfinite(val) else None
    if isinstance(val, datetime):
        return val.isoformat()
    if isinstance(val, date):
        return val.isoformat()
    if isinstance(val, dict):
        return {k: sanitize_value(v) for k, v in val.items()}
    if isinstance(val, list):
        return [sanitize_value(v) for v in val]
    return val


def serialize_row(row: Optional[Dict[str, Any]]) -> Optional[Dict[str, Any]]:
    """Serialize a single RealDictRow into a JSON-safe dict."""
    if row is None:
        return None
    return {k: sanitize_value(v) for k, v in row.items()}


def serialize_rows(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Serialize an iterable of RealDictRows into a list of JSON-safe dicts."""
    return [serialize_row(r) for r in rows]
