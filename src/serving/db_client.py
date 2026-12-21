"""Pure SQLite 3 Serving Layer database client (Python stdlib sqlite3)."""

from __future__ import annotations

import logging
import sqlite3

import pandas as pd

from src.config import BASE_DIR, DB_CONFIG, DatabaseConfig

logger = logging.getLogger(__name__)


class ServingDatabaseClient:
    """SQLite 3 database client for the Lakehouse & Graph Analytics Serving Layer."""

    def __init__(self, config: DatabaseConfig = DB_CONFIG) -> None:
        self.config = config
        self.sqlite_path = config.sqlite_path
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        self.ensure_schema()

    @property
    def backend_name(self) -> str:
        return f"SQLite 3 ({self.sqlite_path.name})"

    def reset_database(self) -> None:
        """Delete existing SQLite database file and recreate clean 14-table schema."""
        if self.sqlite_path.exists():
            self.sqlite_path.unlink()
        self.ensure_schema()

    def ensure_schema(self) -> None:
        """Initialize Serving Layer tables from sql/init.sql if they do not exist."""
        init_sql_path = BASE_DIR / "sql" / "init.sql"
        if not init_sql_path.exists():
            return
        raw_sql = init_sql_path.read_text(encoding="utf-8")
        with sqlite3.connect(self.sqlite_path) as conn:
            conn.executescript(raw_sql)
            conn.commit()

    def write_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        if_exists: str = "replace",
    ) -> None:
        """Write a Pandas DataFrame into the SQLite Serving Layer table."""
        clean_df = df.copy()
        self.ensure_schema()
        with sqlite3.connect(self.sqlite_path) as conn:
            clean_df.to_sql(table_name, conn, if_exists=if_exists, index=False)

    def read_table(self, table_name: str, limit: int | None = None) -> pd.DataFrame:
        """Read a Serving Layer table into a Pandas DataFrame."""
        query = f"SELECT * FROM {table_name}"
        if limit is not None:
            query += f" LIMIT {int(limit)}"
        return self.query_df(query)

    def query_df(self, sql_query: str) -> pd.DataFrame:
        """Execute an arbitrary SQL SELECT query against SQLite."""
        try:
            with sqlite3.connect(self.sqlite_path) as conn:
                return pd.read_sql_query(sql_query, conn)
        except Exception as exc:
            logger.warning("Query failed (%s): %s", sql_query, exc)
            return pd.DataFrame()
