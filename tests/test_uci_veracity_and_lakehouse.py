"""Kiểm thử đơn vị và tích hợp cho quy trình Veracity 6 bước và Lakehouse Parquet 3 tầng."""

from __future__ import annotations

import pandas as pd

from src.config import LakehouseConfig
from src.ingestion.uci_loader import (
    extract_products_catalog,
    is_non_product_stock_code,
    scale_uci_transactions_for_benchmark,
)
from src.storage.lakehouse_manager import LakehouseManager, cleanse_uci_transactions


def _sample_raw_uci_df() -> pd.DataFrame:
    return pd.DataFrame(
        [
            # Dòng Completed hợp lệ (mã 85123A bị tách làm 2 dòng trùng trong cùng hóa đơn 536365)
            ("536365", "85123A", "WHITE HANGING HEART T-LIGHT HOLDER", 4, "2010-12-01 08:26:00", 2.55, "17850", "United Kingdom"),
            ("536365", "85123A", None, 2, "2010-12-01 08:26:00", 2.55, "17850", "United Kingdom"),
            ("536365", "71053", "WHITE METAL LANTERN", 6, "2010-12-01 08:26:00", 3.39, "17850", "United Kingdom"),
            # Đơn hủy 'C...' có Quantity âm -> PHẢI giữ lại kèm nhãn Cancelled
            ("C536379", "22423", "REGENCY CAKESTAND 3 TIER", -1, "2010-12-01 09:41:00", 12.75, "14527", "United Kingdom"),
            # Mã phí kế toán / bưu phí không phải hàng hóa thật -> PHẢI bị loại
            ("536370", "POST", "POSTAGE", 3, "2010-12-01 08:45:00", 18.00, "12583", "France"),
            ("536370", "BANK CHARGES", "Bank Charges", 1, "2010-12-01 08:45:00", 15.00, "12583", "France"),
            ("536370", "TEST001", "Test item", 1, "2010-12-01 08:45:00", 5.00, "12583", "France"),
            ("536370", "DOT", "DOTCOM POSTAGE", 1, "2010-12-01 08:45:00", 10.00, "12583", "United Kingdom"),
            # Đơn giá <= 0 và đơn thường có Quantity âm -> PHẢI bị loại
            ("536371", "22423", "REGENCY CAKESTAND 3 TIER", 2, "2010-12-01 09:00:00", 0.0, "13748", "United Kingdom"),
            ("536372", "22423", "REGENCY CAKESTAND 3 TIER", -5, "2010-12-01 09:01:00", 12.75, "13748", "United Kingdom"),
            # Thiếu mã hóa đơn Invoice -> PHẢI bị loại
            (None, "22423", "REGENCY CAKESTAND 3 TIER", 1, "2010-12-01 09:02:00", 12.75, "13748", "United Kingdom"),
        ],
        columns=["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer_ID", "Country"],
    )


def test_non_product_stock_code_detection() -> None:
    """Các mã phí kế toán, bưu phí và mã chỉ chứa chữ cái phải được nhận diện chính xác."""
    for bad in ["POST", "D", "M", "BANK CHARGES", "PADS", "DOT", "CRUK", "ADJUST", "TEST001", "B"]:
        assert is_non_product_stock_code(bad)
    for good in ["85123A", "22423", "71053", "47566B"]:
        assert not is_non_product_stock_code(good)


def test_cancelled_orders_and_non_product_filtering() -> None:
    """Hóa đơn hủy 'C...' giữ nguyên Quantity âm; các mã phí và bưu phí bị loại bỏ."""
    raw_df = _sample_raw_uci_df()
    prod_df = extract_products_catalog(raw_df)
    clean_df, report_df = cleanse_uci_transactions(raw_df, prod_df)

    assert "C536379" in set(clean_df["Invoice"])
    canc_row = clean_df[clean_df["Invoice"] == "C536379"].iloc[0]
    assert canc_row["Order_Status"] == "Cancelled"
    assert canc_row["Quantity"] == -1
    assert round(float(canc_row["Line_Total"]), 2) == -12.75

    for bad_code in ("POST", "BANK CHARGES", "TEST001", "DOT"):
        assert bad_code not in set(clean_df["StockCode"])
    assert len(report_df) == 6


def test_invalid_price_and_non_cancelled_negative_qty_filtered() -> None:
    """Dòng có Price <= 0, thiếu Invoice hoặc đơn Completed có Quantity <= 0 phải bị loại."""
    raw_df = _sample_raw_uci_df()
    prod_df = extract_products_catalog(raw_df)
    clean_df, _ = cleanse_uci_transactions(raw_df, prod_df)

    assert "536371" not in set(clean_df["Invoice"])
    assert "536372" not in set(clean_df["Invoice"])
    assert (clean_df["Unit_Price"] > 0).all()
    completed = clean_df[clean_df["Order_Status"] == "Completed"]
    assert (completed["Quantity"] > 0).all()


def test_description_imputation_and_duplicate_line_merge() -> None:
    """Tên sản phẩm bị thiếu được điền từ catalog và dòng trùng (Invoice, StockCode) được gộp tổng."""
    raw_df = _sample_raw_uci_df()
    prod_df = extract_products_catalog(raw_df)
    clean_df, _ = cleanse_uci_transactions(raw_df, prod_df)

    merged_row = clean_df[
        (clean_df["Invoice"] == "536365") & (clean_df["StockCode"] == "85123A")
    ]
    assert len(merged_row) == 1
    assert int(merged_row.iloc[0]["Quantity"]) == 6
    assert round(float(merged_row.iloc[0]["Line_Total"]), 2) == 15.30
    assert merged_row.iloc[0]["Description"] == "WHITE HANGING HEART T-LIGHT HOLDER"


def test_three_tier_lakehouse_and_benchmark_scaling(temp_lakehouse: LakehouseConfig) -> None:
    """Kiểm tra luồng Raw CSV -> Refined Parquet -> Hive Partitioned Parquet và hàm nhân bản benchmark."""
    raw_df = _sample_raw_uci_df()
    prod_df = extract_products_catalog(raw_df)

    tx_csv = temp_lakehouse.raw_transactions_csv_file
    prod_csv = temp_lakehouse.raw_products_csv_file
    tx_csv.parent.mkdir(parents=True, exist_ok=True)
    prod_csv.parent.mkdir(parents=True, exist_ok=True)
    raw_df.to_csv(tx_csv, index=False)
    prod_df.to_csv(prod_csv, index=False)

    mgr = LakehouseManager(temp_lakehouse)
    clean_df, quality_df, storage_df = mgr.transform_raw_to_refined_and_partitioned(tx_csv, prod_csv)

    assert len(clean_df) == 3
    assert len(quality_df) == 6
    assert len(storage_df) == 3
    assert (temp_lakehouse.refined_transactions_unpartitioned_path / "transactions.parquet").exists()
    assert (temp_lakehouse.partitioned_transactions_path / "year=2010" / "month=12").exists()

    down_scaled = scale_uci_transactions_for_benchmark(raw_df, target_rows=5, seed=42)
    up_scaled = scale_uci_transactions_for_benchmark(raw_df, target_rows=25, seed=42)
    assert len(down_scaled) == 5
    assert len(up_scaled) == 25
    assert up_scaled["Invoice"].dropna().str.contains("_S1").any()
