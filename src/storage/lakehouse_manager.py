"""Trình quản lý Lakehouse Parquet 3 tầng (Raw CSV -> Refined Snappy -> Hive Partitioned).

Thực thi quy trình làm sạch Veracity 6 bước trên dữ liệu thực UCI Online Retail II:
1. Gắn nhãn hóa đơn có tiền tố 'C' là Cancelled (phân biệt với Completed) & lọc dòng thiếu khóa/ngày.
2. Loại bỏ mã phí kế toán/bưu phí (POST, D, M, BANK CHARGES, PADS, DOT, CRUK, ADJUST, TEST...).
3. Loại bỏ dòng đơn giá không hợp lệ (Price <= 0 hoặc NaN).
4. Loại bỏ số lượng không hợp lệ (Quantity == 0, hoặc đơn Completed có Quantity <= 0; giữ số âm cho đơn hủy).
5. Chuẩn hóa & điền khuyết tên sản phẩm (Description) dựa trên danh mục chuẩn products_catalog.
6. Gộp các dòng trùng cùng (Invoice, StockCode) trong cùng một hóa đơn bằng SUM(Quantity).
"""

from __future__ import annotations

import shutil
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from src.config import LAKEHOUSE_CONFIG, LakehouseConfig
from src.ingestion.uci_loader import is_non_product_stock_code
from src.utils.logger import get_logger

logger = get_logger("LakehouseManager")

CLEAN_TX_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "Unit_Price",
    "Line_Total",
    "InvoiceDate",
    "Customer_ID",
    "Country",
    "Order_Status",
    "year",
    "month",
]


def _dir_size_and_count(path: Path) -> tuple[float, int]:
    """Tính tổng dung lượng (MB) và số lượng tệp dữ liệu trong một tệp hoặc thư mục (bỏ qua file ẩn)."""
    if not path.exists():
        return 0.0, 0
    if path.is_file():
        return path.stat().st_size / (1024 * 1024), 1
    files = [
        p
        for p in path.rglob("*")
        if p.is_file() and not p.name.startswith(".") and not p.name.startswith("_")
    ]
    total_bytes = sum(p.stat().st_size for p in files)
    return total_bytes / (1024 * 1024), len(files)


def cleanse_uci_transactions(
    raw_tx_df: pd.DataFrame,
    prod_df: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Áp dụng quy trình làm sạch Veracity 6 bước cho UCI Online Retail II và xuất bảng kiểm toán (audit report)."""
    total_raw = int(len(raw_tx_df))
    if total_raw == 0:
        empty_clean = pd.DataFrame(columns=CLEAN_TX_COLUMNS)
        empty_report = pd.DataFrame(
            columns=[
                "step_order",
                "check_name",
                "raw_records_count",
                "affected_records",
                "retained_records",
                "rate_pct",
                "resolution_method",
            ]
        )
        return empty_clean, empty_report

    df = raw_tx_df.copy()
    df["Invoice"] = df["Invoice"].where(df["Invoice"].notna(), "").astype(str).str.strip()
    df["StockCode"] = df["StockCode"].where(df["StockCode"].notna(), "").astype(str).str.strip().str.upper()
    df["Price"] = pd.to_numeric(df["Price"], errors="coerce")
    df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")
    df["_ts"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")

    # Đánh dấu các đơn hủy/trả hàng (mã hóa đơn bắt đầu bằng 'C') trước khi lọc dữ liệu
    is_cancelled = df["Invoice"].str.upper().str.startswith("C")
    df["Order_Status"] = "Completed"
    df.loc[is_cancelled, "Order_Status"] = "Cancelled"
    cancelled_raw_count = int(is_cancelled.sum())

    # Bước 1: Loại bỏ dòng thiếu Invoice/StockCode hoặc InvoiceDate sai định dạng
    missing_mask = (df["Invoice"] == "") | (df["StockCode"] == "") | df["_ts"].isna()
    missing_count = int(missing_mask.sum())
    df = df.loc[~missing_mask].copy()

    # Bước 2: Loại bỏ các mã phí kế toán/vận chuyển không phải hàng hóa thật
    non_prod_mask = df["StockCode"].map(is_non_product_stock_code)
    non_prod_count = int(non_prod_mask.sum())
    df = df.loc[~non_prod_mask].copy()

    # Bước 3: Loại bỏ dòng có đơn giá bất thường (Price <= 0 hoặc NaN)
    invalid_price_mask = df["Price"].isna() | (df["Price"] <= 0.0)
    invalid_price_count = int(invalid_price_mask.sum())
    df = df.loc[~invalid_price_mask].copy()

    # Bước 4: Loại Quantity = 0/NaN hoặc đơn Completed có Quantity <= 0 (giữ số âm cho đơn Cancelled)
    invalid_qty_mask = (
        df["Quantity"].isna()
        | (df["Quantity"] == 0)
        | ((df["Order_Status"] == "Completed") & (df["Quantity"] <= 0))
    )
    invalid_qty_count = int(invalid_qty_mask.sum())
    df = df.loc[~invalid_qty_mask].copy()

    # Bước 5: Điền khuyết & chuẩn hóa tên sản phẩm (Description) theo catalog chuẩn
    cat_map: dict[str, str] = {}
    if not prod_df.empty and "StockCode" in prod_df.columns and "Description" in prod_df.columns:
        cat_map = (
            prod_df.assign(StockCode=prod_df["StockCode"].astype(str).str.strip().str.upper())
            .drop_duplicates(subset=["StockCode"])
            .set_index("StockCode")["Description"]
            .astype(str)
            .to_dict()
        )

    raw_desc = df["Description"].where(df["Description"].notna(), "").astype(str).map(lambda s: " ".join(s.split()))
    mapped_desc = df["StockCode"].map(cat_map)
    standardized_desc = mapped_desc.where(mapped_desc.notna(), raw_desc)
    standardized_desc = standardized_desc.where(standardized_desc.ne(""), "PRODUCT " + df["StockCode"])
    imputed_desc_count = int((raw_desc != standardized_desc).sum())
    df["Description"] = standardized_desc

    df["Customer_ID"] = (
        df["Customer_ID"]
        .where(df["Customer_ID"].notna(), "")
        .astype(str)
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
    )
    df.loc[df["Customer_ID"].str.upper().isin({"NAN", "NONE", "NULL"}), "Customer_ID"] = ""
    df["Country"] = df["Country"].where(df["Country"].notna(), "Unspecified").astype(str).str.strip()
    df.loc[df["Country"] == "", "Country"] = "Unspecified"

    # Bước 6: Gộp các dòng bị tách trùng cùng (Invoice, StockCode) bằng SUM(Quantity) thay vì xóa bỏ dòng sau
    before_merge = len(df)
    df["_line_amount"] = df["Quantity"].astype("float64") * df["Price"].astype("float64")
    df["_ts_str"] = df["_ts"].dt.strftime("%Y-%m-%d %H:%M:%S")

    merged = df.groupby(["Invoice", "StockCode"], as_index=False, sort=False).agg(
        Description=("Description", "first"),
        Quantity=("Quantity", "sum"),
        Unit_Price=("Price", "median"),
        Line_Total=("_line_amount", "sum"),
        InvoiceDate=("_ts_str", "first"),
        Customer_ID=("Customer_ID", "first"),
        Country=("Country", "first"),
        Order_Status=("Order_Status", "first"),
        year=("_ts", lambda s: int(s.iloc[0].year)),
        month=("_ts", lambda s: int(s.iloc[0].month)),
    )

    # Chốt an toàn: loại cặp dòng dương + âm cùng hóa đơn tự triệt tiêu nhau về Quantity = 0
    merged = merged.loc[
        (merged["Quantity"] != 0)
        & ~((merged["Order_Status"] == "Completed") & (merged["Quantity"] <= 0))
    ].copy()
    merged_dup_count = int(before_merge - len(merged))

    merged["Quantity"] = merged["Quantity"].round().astype("int64")
    merged["Unit_Price"] = merged["Unit_Price"].round(2).astype("float64")
    merged["Line_Total"] = merged["Line_Total"].round(2).astype("float64")
    merged["year"] = merged["year"].astype("int32")
    merged["month"] = merged["month"].astype("int32")

    # Sort-on-Write theo (year, month, StockCode, Invoice) để gom giá trị lặp giúp tăng nén từ điển & Snappy
    merged = merged[CLEAN_TX_COLUMNS].sort_values(["year", "month", "StockCode", "Invoice"]).reset_index(
        drop=True
    )
    clean_count = int(len(merged))

    after_step1 = total_raw - missing_count
    after_step2 = after_step1 - non_prod_count
    after_step3 = after_step2 - invalid_price_count
    after_step4 = after_step3 - invalid_qty_count

    report_rows = [
        {
            "step_order": 1,
            "check_name": "Phân loại đơn hủy ('C...') & lọc khuyết khóa/ngày",
            "raw_records_count": total_raw,
            "affected_records": missing_count,
            "retained_records": after_step1,
            "rate_pct": round(missing_count / max(total_raw, 1) * 100.0, 3),
            "resolution_method": f"Gắn nhãn {cancelled_raw_count:,} dòng hủy ('C...'); loại bỏ dòng thiếu Invoice/StockCode/InvoiceDate",
        },
        {
            "step_order": 2,
            "check_name": "Loại mã phí kế toán & bưu phí (POST, D, M, BANK CHARGES...)",
            "raw_records_count": total_raw,
            "affected_records": non_prod_count,
            "retained_records": after_step2,
            "rate_pct": round(non_prod_count / max(total_raw, 1) * 100.0, 3),
            "resolution_method": "Loại mã phi sản phẩm & mã chỉ chứa chữ cái bằng is_non_product_stock_code()",
        },
        {
            "step_order": 3,
            "check_name": "Đơn giá bất thường (Price <= 0 hoặc NULL)",
            "raw_records_count": total_raw,
            "affected_records": invalid_price_count,
            "retained_records": after_step3,
            "rate_pct": round(invalid_price_count / max(total_raw, 1) * 100.0, 3),
            "resolution_method": "Loại bỏ bản ghi ghi nợ/điều chỉnh kho có Price <= 0",
        },
        {
            "step_order": 4,
            "check_name": "Số lượng bất thường (Quantity = 0 hoặc đơn thường <= 0)",
            "raw_records_count": total_raw,
            "affected_records": invalid_qty_count,
            "retained_records": after_step4,
            "rate_pct": round(invalid_qty_count / max(total_raw, 1) * 100.0, 3),
            "resolution_method": "Giữ Quantity < 0 cho đơn Cancelled; loại đơn Completed có Quantity <= 0",
        },
        {
            "step_order": 5,
            "check_name": "Điền khuyết & chuẩn hóa tên sản phẩm (Description)",
            "raw_records_count": total_raw,
            "affected_records": imputed_desc_count,
            "retained_records": after_step4,
            "rate_pct": round(imputed_desc_count / max(total_raw, 1) * 100.0, 3),
            "resolution_method": "Chuẩn hóa & điền khuyết Description theo tên phổ biến nhất từ products_catalog",
        },
        {
            "step_order": 6,
            "check_name": "Gộp khử trùng lặp dòng cùng (Invoice, StockCode)",
            "raw_records_count": total_raw,
            "affected_records": merged_dup_count,
            "retained_records": clean_count,
            "rate_pct": round(merged_dup_count / max(total_raw, 1) * 100.0, 3),
            "resolution_method": "GROUP BY (Invoice, StockCode): SUM(Quantity), ROUND(SUM(Quantity*Price), 2)",
        },
    ]
    return merged, pd.DataFrame(report_rows)


class LakehouseManager:
    """Quản lý chuyển đổi dữ liệu: Raw CSV -> Refined Snappy Parquet -> Hive-Partitioned Parquet."""

    def __init__(self, config: LakehouseConfig = LAKEHOUSE_CONFIG) -> None:
        self.config = config

    def transform_raw_to_refined_and_partitioned(
        self,
        raw_tx_csv_path: Path | None = None,
        raw_prod_csv_path: Path | None = None,
    ) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        """Làm sạch CSV thô và ghi ra 2 tầng Parquet (Refined và phân vùng Hive year=/month=/)."""
        tx_csv = raw_tx_csv_path or self.config.raw_transactions_csv_file
        prod_csv = raw_prod_csv_path or self.config.raw_products_csv_file

        raw_tx_df = pd.read_csv(tx_csv, dtype={"Invoice": str, "StockCode": str, "Customer_ID": str})
        prod_df = pd.read_csv(prod_csv, dtype={"StockCode": str})
        raw_count = int(len(raw_tx_df))

        clean_df, quality_df = cleanse_uci_transactions(raw_tx_df, prod_df)
        clean_count = int(len(clean_df))

        # Ghi bảng danh mục sản phẩm chuẩn ở định dạng Parquet + Snappy
        prod_out_dir = self.config.refined_products_parquet_path
        if prod_out_dir.exists():
            shutil.rmtree(prod_out_dir)
        prod_out_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(
            pa.Table.from_pandas(prod_df, preserve_index=False),
            prod_out_dir / "products.parquet",
            compression=self.config.parquet_compression,
            use_dictionary=self.config.parquet_enable_dictionary,
        )

        # Ghi Tầng 2: Refined Parquet không phân vùng (nén Snappy + đã Sort-on-Write, 1 Row Group)
        refined_dir = self.config.refined_transactions_unpartitioned_path
        if refined_dir.exists():
            shutil.rmtree(refined_dir)
        refined_dir.mkdir(parents=True, exist_ok=True)
        tx_table = pa.Table.from_pandas(clean_df, preserve_index=False)
        rows_per_group = min(max(clean_count, 1), 1_048_576)
        pq.write_table(
            tx_table,
            refined_dir / "transactions.parquet",
            compression=self.config.parquet_compression,
            row_group_size=rows_per_group,
            use_dictionary=self.config.parquet_enable_dictionary,
        )

        # Ghi Tầng 3: Parquet phân vùng Hive theo thư mục year=YYYY/month=MM/ phục vụ Partition Pruning
        part_dir = self.config.partitioned_transactions_path
        if part_dir.exists():
            shutil.rmtree(part_dir)
        part_dir.mkdir(parents=True, exist_ok=True)
        partitioning = ds.partitioning(
            pa.schema([("year", pa.int32()), ("month", pa.int32())]),
            flavor="hive",
        )
        ds.write_dataset(
            tx_table,
            base_dir=str(part_dir),
            format="parquet",
            partitioning=partitioning,
            existing_data_behavior="overwrite_or_ignore",
            file_options=ds.ParquetFileFormat().make_write_options(
                compression=self.config.parquet_compression,
                use_dictionary=self.config.parquet_enable_dictionary,
            ),
        )

        raw_mb, raw_files = _dir_size_and_count(tx_csv)
        ref_mb, ref_files = _dir_size_and_count(refined_dir)
        part_mb, part_files = _dir_size_and_count(part_dir)

        storage_rows = [
            {
                "storage_layer": "1. Raw CSV Layer",
                "format_name": "CSV (UTF-8)",
                "compression_codec": "None",
                "partition_strategy": "Single Flat File",
                "row_count": raw_count,
                "total_size_mb": round(raw_mb, 2),
                "compression_ratio": 1.0,
                "file_count": raw_files,
                "avg_file_size_mb": round(raw_mb / max(raw_files, 1), 2),
                "notes": "Dữ liệu thô UCI Online Retail II (hướng dòng, chưa làm sạch)",
            },
            {
                "storage_layer": "2. Refined Parquet Layer",
                "format_name": "Apache Parquet",
                "compression_codec": "SNAPPY",
                "partition_strategy": "Unpartitioned (Sort-on-Write)",
                "row_count": clean_count,
                "total_size_mb": round(ref_mb, 2),
                "compression_ratio": round(raw_mb / max(ref_mb, 0.01), 2),
                "file_count": ref_files,
                "avg_file_size_mb": round(ref_mb / max(ref_files, 1), 2),
                "notes": "Lưu trữ hướng cột + Dictionary Encoding + Footer Min/Max Statistics",
            },
            {
                "storage_layer": "3. Partitioned Parquet Layer",
                "format_name": "Apache Parquet",
                "compression_codec": "SNAPPY",
                "partition_strategy": "Hive (year=/month=/)",
                "row_count": clean_count,
                "total_size_mb": round(part_mb, 2),
                "compression_ratio": round(raw_mb / max(part_mb, 0.01), 2),
                "file_count": part_files,
                "avg_file_size_mb": round(part_mb / max(part_files, 1), 2),
                "notes": "Phân vùng Hive theo tháng phục vụ Partition Pruning & Column Projection",
            },
        ]
        storage_comp_df = pd.DataFrame(storage_rows)
        logger.info(
            "Lakehouse ETL complete: %d raw -> %d clean rows | Raw=%.2f MB -> Refined=%.2f MB (%.2fx) -> Partitioned=%.2f MB",
            raw_count,
            clean_count,
            raw_mb,
            ref_mb,
            raw_mb / max(ref_mb, 0.01),
            part_mb,
        )
        return clean_df, quality_df, storage_comp_df
