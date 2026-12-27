"""Kiểm thử tích hợp cho tầng phân tích lô thuần Spark SQL và phân khúc RFM NTILE(4)."""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

from src.batch.batch_processor import BatchProcessor
from src.config import LakehouseConfig
from src.ingestion.uci_loader import extract_products_catalog
from src.serving.db_client import ServingDatabaseClient
from src.storage.lakehouse_manager import LakehouseManager


def _prepare_batch_lakehouse(temp_lakehouse: LakehouseConfig) -> None:
    rows = [
        # 8 khách hàng định danh trải trên 2 tháng và 2 quốc gia
        ("500001", "85123A", "HEART HOLDER", 4, "2011-11-01 10:00:00", 10.0, "C1", "United Kingdom"),
        ("500002", "85123A", "HEART HOLDER", 5, "2011-11-15 10:00:00", 10.0, "C1", "United Kingdom"),
        ("500003", "22423", "CAKESTAND", 10, "2011-12-01 10:00:00", 15.0, "C1", "United Kingdom"),
        ("500004", "22423", "CAKESTAND", 4, "2011-11-20 10:00:00", 15.0, "C2", "France"),
        ("500005", "85099B", "JUMBO BAG", 6, "2011-12-02 10:00:00", 5.0, "C2", "France"),
        ("500006", "85099B", "JUMBO BAG", 2, "2011-11-05 10:00:00", 5.0, "C3", "Germany"),
        ("500007", "47566", "BUNTING", 3, "2011-12-04 10:00:00", 4.0, "C4", "United Kingdom"),
        ("500008", "47566", "BUNTING", 1, "2011-11-01 10:00:00", 4.0, "C5", "United Kingdom"),
        ("500009", "22423", "CAKESTAND", 1, "2011-11-02 10:00:00", 15.0, "C6", "EIRE"),
        ("500010", "85123A", "HEART HOLDER", 2, "2011-12-05 10:00:00", 10.0, "C7", "United Kingdom"),
        ("500011", "47566", "BUNTING", 1, "2011-11-03 10:00:00", 4.0, "C8", "United Kingdom"),
        # 1 đơn khách vãng lai (không có Customer_ID) + 1 đơn hủy 'C...'
        ("500012", "85123A", "HEART HOLDER", 2, "2011-12-06 10:00:00", 10.0, "", "United Kingdom"),
        ("C500013", "22423", "CAKESTAND", -1, "2011-12-06 11:00:00", 15.0, "C1", "United Kingdom"),
    ]
    raw_df = pd.DataFrame(
        rows,
        columns=["Invoice", "StockCode", "Description", "Quantity", "InvoiceDate", "Price", "Customer_ID", "Country"],
    )
    prod_df = extract_products_catalog(raw_df)
    tx_csv = temp_lakehouse.raw_transactions_csv_file
    prod_csv = temp_lakehouse.raw_products_csv_file
    tx_csv.parent.mkdir(parents=True, exist_ok=True)
    prod_csv.parent.mkdir(parents=True, exist_ok=True)
    raw_df.to_csv(tx_csv, index=False)
    prod_df.to_csv(prod_csv, index=False)
    LakehouseManager(temp_lakehouse).transform_raw_to_refined_and_partitioned(tx_csv, prod_csv)


def test_batch_monthly_revenue_and_aov(
    spark_session: SparkSession,
    temp_lakehouse: LakehouseConfig,
    temp_db_client: ServingDatabaseClient,
) -> None:
    """Doanh thu tháng phải tách đúng đơn Completed với Cancelled và tính chính xác AOV theo giỏ."""
    _prepare_batch_lakehouse(temp_lakehouse)
    res = BatchProcessor(temp_lakehouse, temp_db_client).run_spark_batch_analytics(
        spark=spark_session, persist_to_db=True
    )
    monthly = res["batch_monthly_revenue"]
    assert list(monthly["year_month"]) == ["2011-11", "2011-12"]
    dec = monthly[monthly["year_month"] == "2011-12"].iloc[0]
    assert int(dec["completed_invoices"]) == 5
    assert int(dec["cancelled_invoices"]) == 1
    assert round(float(dec["cancelled_value"]), 2) == 15.0
    assert round(float(dec["avg_order_value"]), 2) == round(float(dec["gross_revenue"]) / 5.0, 2)


def test_batch_top_products_and_country_summary(
    spark_session: SparkSession,
    temp_lakehouse: LakehouseConfig,
    temp_db_client: ServingDatabaseClient,
) -> None:
    """Top sản phẩm và tỷ trọng doanh thu theo quốc gia phải cộng đúng bằng 100%."""
    _prepare_batch_lakehouse(temp_lakehouse)
    res = BatchProcessor(temp_lakehouse, temp_db_client).run_spark_batch_analytics(
        spark=spark_session, persist_to_db=True
    )
    top_prod = res["batch_top_products"]
    country = res["batch_country_summary"]
    assert top_prod.iloc[0]["stock_code"] == "22423"
    assert abs(float(country["revenue_share_pct"].sum()) - 100.0) < 0.1
    assert "United Kingdom" in set(country["country"])


def test_batch_sql_ntile4_rfm_segments(
    spark_session: SparkSession,
    temp_lakehouse: LakehouseConfig,
    temp_db_client: ServingDatabaseClient,
) -> None:
    """Thuần Spark SQL NTILE(4) phải chia đều và tất định cả 8 khách hàng định danh."""
    _prepare_batch_lakehouse(temp_lakehouse)
    res = BatchProcessor(temp_lakehouse, temp_db_client).run_spark_batch_analytics(
        spark=spark_session, persist_to_db=True
    )
    rfm = res["batch_rfm_segments"]
    assert int(rfm["customer_count"].sum()) == 8
    assert abs(float(rfm["share_of_revenue_pct"].sum()) - 100.0) < 0.1
    assert "Champions" in set(rfm["segment_name"])
    assert len(temp_db_client.read_table("batch_rfm_segments")) == len(rfm)
