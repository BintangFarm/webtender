"""Database manager supporting PostgreSQL in production and SQLite for local development."""

from __future__ import annotations

import re
import sqlite3
import threading
import time
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlsplit
from typing import Any, Dict, Iterator, List, Optional, Sequence, Tuple

from app.core.config import settings

SQLITE_SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS procurement_categories (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    code TEXT NOT NULL UNIQUE,
    label TEXT NOT NULL,
    description TEXT
);

CREATE TABLE IF NOT EXISTS buyers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    buyer_key TEXT NOT NULL UNIQUE,
    external_id TEXT,
    name TEXT NOT NULL,
    normalized_name TEXT NOT NULL,
    level TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS suppliers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    supplier_key TEXT NOT NULL UNIQUE,
    external_id TEXT,
    name TEXT NOT NULL,
    normalized_name TEXT NOT NULL,
    legal_form TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS import_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    job_uuid TEXT NOT NULL UNIQUE,
    filename TEXT NOT NULL,
    file_format TEXT NOT NULL,
    file_size_bytes INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'queued',
    progress_pct INTEGER NOT NULL DEFAULT 0,
    stage TEXT NOT NULL DEFAULT 'queued',
    detected_columns TEXT,
    column_mapping TEXT,
    total_rows INTEGER NOT NULL DEFAULT 0,
    valid_rows INTEGER NOT NULL DEFAULT 0,
    invalid_rows INTEGER NOT NULL DEFAULT 0,
    duplicate_rows INTEGER NOT NULL DEFAULT 0,
    inserted_tenders INTEGER NOT NULL DEFAULT 0,
    inserted_awards INTEGER NOT NULL DEFAULT 0,
    parquet_path TEXT,
    error_log TEXT,
    started_at TEXT,
    completed_at TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS tenders (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ocid TEXT NOT NULL UNIQUE,
    tender_id TEXT,
    title TEXT NOT NULL,
    buyer_id INTEGER REFERENCES buyers(id),
    category_id INTEGER REFERENCES procurement_categories(id),
    status TEXT NOT NULL DEFAULT 'unknown',
    procurement_method TEXT,
    publication_date TEXT,
    fiscal_year INTEGER,
    estimated_value NUMERIC,
    budget_amount NUMERIC,
    currency TEXT NOT NULL DEFAULT 'IDR',
    source_import_id INTEGER REFERENCES import_jobs(id),
    is_valid INTEGER NOT NULL DEFAULT 1,
    quality_flags TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS awards (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    award_uid TEXT NOT NULL UNIQUE,
    award_id TEXT,
    tender_pk INTEGER NOT NULL REFERENCES tenders(id) ON DELETE CASCADE,
    title TEXT,
    status TEXT,
    award_date TEXT,
    fiscal_year INTEGER,
    award_value NUMERIC,
    currency TEXT NOT NULL DEFAULT 'IDR',
    supplier_count INTEGER NOT NULL DEFAULT 0,
    source_import_id INTEGER REFERENCES import_jobs(id),
    is_valid INTEGER NOT NULL DEFAULT 1,
    quality_flags TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS award_suppliers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    award_pk INTEGER NOT NULL REFERENCES awards(id) ON DELETE CASCADE,
    supplier_id INTEGER NOT NULL REFERENCES suppliers(id) ON DELETE CASCADE,
    allocated_share NUMERIC,
    UNIQUE (award_pk, supplier_id)
);

CREATE TABLE IF NOT EXISTS data_quality_reports (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    import_job_id INTEGER REFERENCES import_jobs(id),
    total_records INTEGER NOT NULL DEFAULT 0,
    valid_records INTEGER NOT NULL DEFAULT 0,
    invalid_records INTEGER NOT NULL DEFAULT 0,
    missing_values_count INTEGER NOT NULL DEFAULT 0,
    missing_values_pct NUMERIC NOT NULL DEFAULT 0,
    duplicate_records_count INTEGER NOT NULL DEFAULT 0,
    duplicate_pct NUMERIC NOT NULL DEFAULT 0,
    invalid_dates_count INTEGER NOT NULL DEFAULT 0,
    invalid_numeric_count INTEGER NOT NULL DEFAULT 0,
    inconsistent_categories_count INTEGER NOT NULL DEFAULT 0,
    empty_buyer_count INTEGER NOT NULL DEFAULT 0,
    empty_supplier_count INTEGER NOT NULL DEFAULT 0,
    invalid_currency_count INTEGER NOT NULL DEFAULT 0,
    duplicate_identifier_count INTEGER NOT NULL DEFAULT 0,
    broken_relationship_count INTEGER NOT NULL DEFAULT 0,
    quality_score NUMERIC NOT NULL DEFAULT 0,
    formula_explanation TEXT NOT NULL,
    issue_breakdown TEXT,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS anomaly_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    record_id TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    anomaly_type TEXT NOT NULL,
    observed_value TEXT NOT NULL,
    numeric_value NUMERIC,
    detection_method TEXT NOT NULL,
    threshold TEXT NOT NULL,
    severity TEXT NOT NULL,
    review_status TEXT NOT NULL DEFAULT 'Pending Review',
    explanation TEXT NOT NULL,
    import_job_id INTEGER REFERENCES import_jobs(id),
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_tenders_buyer_id ON tenders(buyer_id);
CREATE INDEX IF NOT EXISTS idx_tenders_category_id ON tenders(category_id);
CREATE INDEX IF NOT EXISTS idx_tenders_status ON tenders(status);
CREATE INDEX IF NOT EXISTS idx_tenders_fiscal_year ON tenders(fiscal_year);
CREATE INDEX IF NOT EXISTS idx_tenders_pub_date ON tenders(publication_date);
CREATE INDEX IF NOT EXISTS idx_tenders_tender_id ON tenders(tender_id);
CREATE INDEX IF NOT EXISTS idx_tenders_est_val ON tenders(estimated_value);
CREATE INDEX IF NOT EXISTS idx_tenders_filter_combo ON tenders(fiscal_year, category_id, status, buyer_id);

CREATE INDEX IF NOT EXISTS idx_awards_tender_pk ON awards(tender_pk);
CREATE INDEX IF NOT EXISTS idx_awards_fiscal_year ON awards(fiscal_year);
CREATE INDEX IF NOT EXISTS idx_awards_award_date ON awards(award_date);
CREATE INDEX IF NOT EXISTS idx_awards_value ON awards(award_value);
CREATE INDEX IF NOT EXISTS idx_awards_currency ON awards(currency);

CREATE INDEX IF NOT EXISTS idx_award_suppliers_award_pk ON award_suppliers(award_pk);
CREATE INDEX IF NOT EXISTS idx_award_suppliers_supplier_id ON award_suppliers(supplier_id);

CREATE INDEX IF NOT EXISTS idx_buyers_norm_name ON buyers(normalized_name);
CREATE INDEX IF NOT EXISTS idx_suppliers_norm_name ON suppliers(normalized_name);
CREATE INDEX IF NOT EXISTS idx_anomalies_severity ON anomaly_records(severity, anomaly_type);
CREATE INDEX IF NOT EXISTS idx_anomalies_record_id ON anomaly_records(record_id);
"""

DEFAULT_CATEGORIES = [
    ("works", "Works", "Construction, infrastructure, and civil engineering works"),
    ("goods", "Goods", "Equipment, supplies, hardware, and physical goods"),
    ("services", "Services", "General non-consulting and operational services"),
    ("consultingServices", "Consulting Services", "Advisory, design, and supervision services"),
    ("unspecified", "Unspecified", "Records missing or unrecognized procurement category"),
]


def _normalize_value(value: Any) -> Any:
    if isinstance(value, Decimal):
        return float(value)
    return value


class DBConnectionWrapper:
    """Thin uniform wrapper around sqlite3 or psycopg connection."""

    def __init__(self, raw_conn: Any, engine: str) -> None:
        self.raw_conn = raw_conn
        self.engine = engine

    def _adapt_sql(self, sql: str) -> str:
        if self.engine == "postgresql":
            return re.sub(r"\?", "%s", sql)
        return sql

    def fetchall(self, sql: str, params: Sequence[Any] = ()) -> List[Dict[str, Any]]:
        adapted = self._adapt_sql(sql)
        if self.engine == "postgresql":
            with self.raw_conn.cursor() as cur:
                cur.execute(adapted, tuple(params))
                if cur.description is None:
                    return []
                cols = [d.name for d in cur.description]
                return [dict(zip(cols, row)) for row in cur.fetchall()]
        cur = self.raw_conn.execute(adapted, tuple(params))
        rows = cur.fetchall()
        cols = [d[0] for d in cur.description] if cur.description else []
        return [dict(zip(cols, row)) for row in rows]

    def fetchone(self, sql: str, params: Sequence[Any] = ()) -> Optional[Dict[str, Any]]:
        rows = self.fetchall(sql, params)
        return rows[0] if rows else None

    def execute(self, sql: str, params: Sequence[Any] = ()) -> Any:
        adapted = self._adapt_sql(sql)
        if self.engine == "postgresql":
            with self.raw_conn.cursor() as cur:
                cur.execute(adapted, tuple(params))
                return cur
        return self.raw_conn.execute(adapted, tuple(params))

    def executemany(self, sql: str, seq_of_params: Sequence[Sequence[Any]]) -> None:
        adapted = self._adapt_sql(sql)
        if self.engine == "postgresql":
            with self.raw_conn.cursor() as cur:
                cur.executemany(adapted, seq_of_params)
            return
        self.raw_conn.executemany(adapted, seq_of_params)


class DatabaseManager:
    """Manages PostgreSQL or SQLite connections, initialization, and EXPLAIN profiling."""

    def __init__(self, database_url: Optional[str] = None) -> None:
        self.database_url = database_url or settings.database_url
        self._lock = threading.RLock()
        self._local = threading.local()
        self.engine = "sqlite"
        self.fallback_reason: Optional[str] = None
        self._sqlite_path: Optional[Path] = None
        self._pg_dsn: Optional[str] = None
        self._configure_engine()

    def _configure_engine(self) -> None:
        url = self.database_url.strip()
        if url.startswith("postgresql"):
            pg_dsn = url.replace("postgresql+psycopg://", "postgresql://", 1)
            try:
                import psycopg  # type: ignore

                with psycopg.connect(pg_dsn, connect_timeout=3) as test_conn:
                    with test_conn.cursor() as cur:
                        cur.execute("SELECT 1")
                self.engine = "postgresql"
                self._pg_dsn = pg_dsn
                self.fallback_reason = None
                return
            except Exception as exc:
                # A configured PostgreSQL URL is intentional. Silently falling back to
                # SQLite makes production look healthy while showing an empty dataset.
                # Fail fast so the deployment log identifies the real connection issue.
                raise RuntimeError(
                    "Could not connect to the configured PostgreSQL database. Check DATABASE_URL, the Supabase pooler host/port, password, and sslmode=require."
                ) from exc

        elif not url.startswith("sqlite:///"):
            raise ValueError("DATABASE_URL must start with postgresql://, postgresql+psycopg://, or sqlite:///")

        self.engine = "sqlite"
        if url.startswith("sqlite:///"):
            raw_path = url[len("sqlite:///") :]
            p = Path(raw_path)
            if not p.is_absolute():
                p = (settings.data_dir.parent / p).resolve()
            p.parent.mkdir(parents=True, exist_ok=True)
            self._sqlite_path = p
        else:
            p = settings.data_dir / "opentender.db"
            p.parent.mkdir(parents=True, exist_ok=True)
            self._sqlite_path = p

    def _get_sqlite_conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "sqlite_conn", None)
        path_str = str(self._sqlite_path)
        if conn is None or getattr(self._local, "sqlite_path", None) != path_str:
            conn = sqlite3.connect(path_str, check_same_thread=False, timeout=30.0)
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.execute("PRAGMA temp_store=MEMORY;")
            conn.execute("PRAGMA cache_size=-65536;")
            self._local.sqlite_conn = conn
            self._local.sqlite_path = path_str
        return conn

    @contextmanager
    def connection(self) -> Iterator[DBConnectionWrapper]:
        if self.engine == "postgresql" and self._pg_dsn:
            import psycopg  # type: ignore

            with psycopg.connect(self._pg_dsn) as raw:
                yield DBConnectionWrapper(raw, "postgresql")
            return
        raw = self._get_sqlite_conn()
        yield DBConnectionWrapper(raw, "sqlite")

    @contextmanager
    def transaction(self) -> Iterator[DBConnectionWrapper]:
        if self.engine == "postgresql" and self._pg_dsn:
            import psycopg  # type: ignore

            with psycopg.connect(self._pg_dsn) as raw:
                try:
                    yield DBConnectionWrapper(raw, "postgresql")
                    raw.commit()
                except Exception:
                    raw.rollback()
                    raise
            return

        with self._lock:
            raw = self._get_sqlite_conn()
            try:
                raw.execute("BEGIN")
                yield DBConnectionWrapper(raw, "sqlite")
                raw.commit()
            except Exception:
                raw.rollback()
                raise

    def initialize_schema(self) -> None:
        """Create tables, indexes, and default reference categories."""
        if self.engine == "postgresql":
            schema_path = Path(__file__).resolve().parents[1] / "db" / "postgres_schema.sql"
            sql_text = schema_path.read_text(encoding="utf-8")

            # Remove SQL comments before splitting statements.
            sql_text = re.sub(r"(?m)^\s*--.*$", "", sql_text)

            with self.transaction() as db:
                for stmt in [s.strip() for s in sql_text.split(";") if s.strip()]:
                    db.execute(stmt)
                for code, label, desc in DEFAULT_CATEGORIES:
                    db.execute(
                        """
                        INSERT INTO procurement_categories (code, label, description)
                        VALUES (?, ?, ?)
                        ON CONFLICT (code) DO NOTHING
                        """,
                        (code, label, desc),
                    )
            return

        with self._lock:
            raw = self._get_sqlite_conn()
            raw.executescript(SQLITE_SCHEMA_SQL)
            for code, label, desc in DEFAULT_CATEGORIES:
                raw.execute(
                    """
                    INSERT OR IGNORE INTO procurement_categories (code, label, description)
                    VALUES (?, ?, ?)
                    """,
                    (code, label, desc),
                )
            raw.commit()

    def explain_query(self, sql: str, params: Sequence[Any] = ()) -> Dict[str, Any]:
        """Execute EXPLAIN ANALYZE (PG) or EXPLAIN QUERY PLAN (SQLite) for diagnostics."""
        t0 = time.perf_counter()
        with self.connection() as db:
            if self.engine == "postgresql":
                rows = db.fetchall(f"EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) {sql}", params)
                plan_lines = [next(iter(r.values())) for r in rows]
            else:
                rows = db.fetchall(f"EXPLAIN QUERY PLAN {sql}", params)
                plan_lines = [str(r) for r in rows]
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 3)
        return {
            "engine": self.engine,
            "elapsed_ms": elapsed_ms,
            "plan": plan_lines,
        }

    def engine_info(self) -> Dict[str, Any]:
        """Return safe connection metadata without exposing secrets."""
        version = "unknown"
        with self.connection() as db:
            if self.engine == "postgresql":
                row = db.fetchone("SELECT version() AS v")
                version = str(row["v"]) if row else "postgresql"
            else:
                row = db.fetchone("SELECT sqlite_version() AS v")
                version = f"SQLite {row['v']}" if row else "SQLite"
        return {
            "engine": self.engine,
            "version": version,
            "status": "connected",
            "database_target": (
                (
                    f"{urlsplit(self._pg_dsn).hostname}"
                    f":{urlsplit(self._pg_dsn).port or 5432}"
                    f"/{urlsplit(self._pg_dsn).path.lstrip('/')}"
                )
                if self.engine == "postgresql" and self._pg_dsn
                else str(self._sqlite_path)
            ),
            "fallback_reason": self.fallback_reason,
        }


db_manager = DatabaseManager()
db_manager.initialize_schema()
