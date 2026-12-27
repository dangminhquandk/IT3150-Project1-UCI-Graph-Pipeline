"""Client SQLite 3 thuần (thư viện chuẩn sqlite3 của Python) cho tầng Serving Layer."""

from __future__ import annotations

import logging
import re
import sqlite3

import pandas as pd

from src.config import BASE_DIR, DB_CONFIG, DatabaseConfig

logger = logging.getLogger(__name__)
_TABLE_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def _validate_table_name(table_name: str) -> str:
    if not _TABLE_NAME_RE.match(table_name):
        raise ValueError(f"Invalid SQLite table name: {table_name!r}")
    return table_name


class ServingDatabaseClient:
    """Quản lý đọc/ghi 14 bảng tổng hợp tại data/serving_layer.db và bảo toàn PRIMARY KEY."""

    def __init__(self, config: DatabaseConfig = DB_CONFIG) -> None:
        self.config = config
        self.sqlite_path = config.sqlite_path
        self.sqlite_path.parent.mkdir(parents=True, exist_ok=True)
        self.ensure_schema()

    @property
    def backend_name(self) -> str:
        return f"SQLite 3 ({self.sqlite_path.name})"

    def reset_database(self) -> None:
        """Xóa tệp SQLite cũ (nếu có) và khởi tạo lại schema sạch 14 bảng từ sql/init.sql."""
        if self.sqlite_path.exists():
            self.sqlite_path.unlink()
        self.ensure_schema()

    def ensure_schema(self) -> None:
        """Khởi tạo các bảng tầng Serving từ sql/init.sql nếu chưa tồn tại."""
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
        """Ghi Pandas DataFrame vào SQLite; khi ghi đè sẽ dùng DELETE+append để giữ nguyên PRIMARY KEY của init.sql."""
        safe_table = _validate_table_name(table_name)
        clean_df = df.copy()
        self.ensure_schema()
        with sqlite3.connect(self.sqlite_path) as conn:
            if if_exists == "replace":
                exists = conn.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                    (safe_table,),
                ).fetchone()
                if exists is not None:
                    existing_cols = [
                        row[1]
                        for row in conn.execute(f'PRAGMA table_info("{safe_table}")').fetchall()
                    ]
                    if set(existing_cols) == set(clean_df.columns):
                        conn.execute(f'DELETE FROM "{safe_table}"')
                        clean_df.to_sql(safe_table, conn, if_exists="append", index=False)
                        conn.commit()
                        return
            clean_df.to_sql(safe_table, conn, if_exists=if_exists, index=False)

    def read_table(self, table_name: str, limit: int | None = None) -> pd.DataFrame:
        """Đọc một bảng tầng Serving (đã kiểm tra hợp lệ tên bảng) trả về Pandas DataFrame."""
        safe_table = _validate_table_name(table_name)
        query = f'SELECT * FROM "{safe_table}"'
        if limit is not None:
            query += f" LIMIT {int(limit)}"
        return self.query_df(query)

    def query_df(self, sql_query: str) -> pd.DataFrame:
        """Thực thi truy vấn SQL SELECT tùy ý trên SQLite và trả về DataFrame."""
        try:
            with sqlite3.connect(self.sqlite_path) as conn:
                return pd.read_sql_query(sql_query, conn)
        except Exception as exc:
            logger.warning("Query failed (%s): %s", sql_query, exc)
            return pd.DataFrame()
