"""Tầng phân tích lô thuần Spark SQL đọc trực tiếp từ Lakehouse Parquet phân vùng Hive.

Thực thi 4 truy vấn tổng hợp (không dùng thư viện MLlib/K-Means):
1. batch_monthly_revenue: Doanh thu gộp, số đơn hoàn tất/hủy, giá trị trung bình giỏ (AOV) theo tháng.
2. batch_top_products: Top 20 sản phẩm thật có doanh thu cao nhất.
3. batch_country_summary: Phân bố doanh thu, đơn hàng và tỷ trọng theo quốc gia.
4. batch_rfm_segments: Phân khúc khách hàng RFM minh bạch bằng 3 hàm cửa sổ SQL NTILE(4).
"""

from __future__ import annotations

import pandas as pd
from pyspark.sql import SparkSession

from src.config import LAKEHOUSE_CONFIG, LakehouseConfig
from src.serving.db_client import ServingDatabaseClient
from src.utils.logger import get_logger
from src.utils.spark_session import get_spark_session

logger = get_logger("BatchProcessor")


class BatchProcessor:
    """Thực thi các truy vấn tổng hợp lô thuần Spark SQL trên tầng Partitioned Parquet."""

    def __init__(
        self,
        config: LakehouseConfig = LAKEHOUSE_CONFIG,
        db_client: ServingDatabaseClient | None = None,
    ) -> None:
        self.config = config
        self.db_client = db_client or ServingDatabaseClient()

    def run_spark_batch_analytics(
        self,
        spark: SparkSession | None = None,
        persist_to_db: bool = True,
    ) -> dict[str, pd.DataFrame]:
        """Chạy đủ 4 truy vấn tổng hợp Spark SQL trên tầng Parquet phân vùng theo tháng."""
        own_spark = False
        if spark is None:
            spark = get_spark_session(app_name="UCIRetailBatchSQL", env="local")
            own_spark = True

        try:
            tx_df = spark.read.parquet(str(self.config.partitioned_transactions_path))
            tx_df.createOrReplaceTempView("transactions")

            # 1. Tổng hợp doanh thu theo tháng (từ 2009-12 đến 2011-12, tổng 25 tháng)
            monthly_sql = """
                SELECT
                    CAST(year AS INT) AS year,
                    CAST(month AS INT) AS month,
                    CONCAT(CAST(year AS STRING), '-', LPAD(CAST(month AS STRING), 2, '0')) AS year_month,
                    COUNT(DISTINCT CASE WHEN Order_Status = 'Completed' THEN Invoice END) AS completed_invoices,
                    COUNT(DISTINCT CASE WHEN Order_Status = 'Cancelled' THEN Invoice END) AS cancelled_invoices,
                    COALESCE(CAST(SUM(CASE WHEN Order_Status = 'Completed' THEN Quantity ELSE 0 END) AS BIGINT), 0) AS total_units_sold,
                    ROUND(COALESCE(SUM(CASE WHEN Order_Status = 'Completed' THEN Line_Total ELSE 0.0 END), 0.0), 2) AS gross_revenue,
                    ROUND(COALESCE(SUM(CASE WHEN Order_Status = 'Cancelled' THEN ABS(Line_Total) ELSE 0.0 END), 0.0), 2) AS cancelled_value,
                    ROUND(
                        COALESCE(SUM(CASE WHEN Order_Status = 'Completed' THEN Line_Total ELSE 0.0 END), 0.0)
                        / NULLIF(COUNT(DISTINCT CASE WHEN Order_Status = 'Completed' THEN Invoice END), 0),
                        2
                    ) AS avg_order_value,
                    COUNT(
                        DISTINCT CASE
                            WHEN Order_Status = 'Completed'
                             AND Customer_ID IS NOT NULL
                             AND TRIM(Customer_ID) != ''
                            THEN Customer_ID
                        END
                    ) AS unique_customers
                FROM transactions
                GROUP BY year, month
                ORDER BY year ASC, month ASC
            """
            monthly_pdf = spark.sql(monthly_sql).toPandas()
            if not monthly_pdf.empty:
                monthly_pdf["avg_order_value"] = monthly_pdf["avg_order_value"].fillna(0.0)

            # 2. Top 20 sản phẩm có doanh thu hoàn tất cao nhất
            top_products_sql = """
                SELECT
                    StockCode AS stock_code,
                    FIRST(Description) AS description,
                    ROUND(AVG(Unit_Price), 2) AS unit_price,
                    COUNT(DISTINCT Invoice) AS invoice_count,
                    CAST(SUM(Quantity) AS BIGINT) AS total_quantity,
                    ROUND(SUM(Line_Total), 2) AS total_revenue
                FROM transactions
                WHERE Order_Status = 'Completed'
                GROUP BY StockCode
                ORDER BY total_revenue DESC, invoice_count DESC
                LIMIT 20
            """
            top_products_pdf = spark.sql(top_products_sql).toPandas()

            # 3. Tổng hợp doanh thu và tỷ trọng thị trường theo quốc gia (dùng window SUM OVER ())
            country_sql = """
                WITH country_agg AS (
                    SELECT
                        Country AS country,
                        COUNT(DISTINCT CASE WHEN Order_Status = 'Completed' THEN Invoice END) AS completed_invoices,
                        COUNT(DISTINCT CASE WHEN Order_Status = 'Cancelled' THEN Invoice END) AS cancelled_invoices,
                        COUNT(
                            DISTINCT CASE
                                WHEN Order_Status = 'Completed'
                                 AND Customer_ID IS NOT NULL
                                 AND TRIM(Customer_ID) != ''
                                THEN Customer_ID
                            END
                        ) AS unique_customers,
                        COALESCE(CAST(SUM(CASE WHEN Order_Status = 'Completed' THEN Quantity ELSE 0 END) AS BIGINT), 0) AS total_quantity,
                        ROUND(COALESCE(SUM(CASE WHEN Order_Status = 'Completed' THEN Line_Total ELSE 0.0 END), 0.0), 2) AS total_revenue
                    FROM transactions
                    GROUP BY Country
                )
                SELECT
                    country,
                    completed_invoices,
                    cancelled_invoices,
                    unique_customers,
                    total_quantity,
                    total_revenue,
                    ROUND(
                        total_revenue * 100.0 / GREATEST(SUM(total_revenue) OVER (), 0.01),
                        2
                    ) AS revenue_share_pct
                FROM country_agg
                ORDER BY total_revenue DESC, completed_invoices DESC
            """
            country_pdf = spark.sql(country_sql).toPandas()

            # 4. Phân khúc khách hàng RFM bằng thuần Spark SQL NTILE(4) trên 4 bước CTE:
            #    - max_ref: lấy ngày giao dịch mới nhất làm mốc tính Recency
            #    - customer_rfm: chỉ giữ khách có Customer_ID khác rỗng và tổng chi > 0
            #    - rfm_quartiles: recency DESC (mua gần nhất điểm 4); freq/monetary ASC (cao nhất điểm 4);
            #                     thêm customer_id ASC ở cuối để chia nhóm tất định khi bằng điểm
            #    - rfm_labeled: cộng R+F+M (3..12) gán vào 4 phân khúc kinh doanh rõ ràng
            rfm_sql = """
                WITH max_ref AS (
                    SELECT MAX(TO_TIMESTAMP(InvoiceDate)) AS max_ts
                    FROM transactions
                    WHERE Order_Status = 'Completed'
                ),
                customer_rfm AS (
                    SELECT
                        t.Customer_ID AS customer_id,
                        CAST(DATEDIFF(m.max_ts, MAX(TO_TIMESTAMP(t.InvoiceDate))) AS DOUBLE) AS recency_days,
                        CAST(COUNT(DISTINCT t.Invoice) AS DOUBLE) AS frequency_orders,
                        ROUND(SUM(t.Line_Total), 2) AS monetary_spend
                    FROM transactions t
                    CROSS JOIN max_ref m
                    WHERE t.Order_Status = 'Completed'
                      AND t.Customer_ID IS NOT NULL
                      AND TRIM(t.Customer_ID) != ''
                      AND m.max_ts IS NOT NULL
                    GROUP BY t.Customer_ID, m.max_ts
                    HAVING SUM(t.Line_Total) > 0
                ),
                rfm_quartiles AS (
                    SELECT
                        customer_id,
                        recency_days,
                        frequency_orders,
                        monetary_spend,
                        NTILE(4) OVER (ORDER BY recency_days DESC, frequency_orders ASC, customer_id ASC) AS r_score,
                        NTILE(4) OVER (ORDER BY frequency_orders ASC, monetary_spend ASC, customer_id ASC) AS f_score,
                        NTILE(4) OVER (ORDER BY monetary_spend ASC, frequency_orders ASC, customer_id ASC) AS m_score
                    FROM customer_rfm
                ),
                rfm_labeled AS (
                    SELECT
                        customer_id,
                        recency_days,
                        frequency_orders,
                        monetary_spend,
                        CASE
                            WHEN (r_score + f_score + m_score) >= 10 THEN 1
                            WHEN (r_score + f_score + m_score) >= 8 THEN 2
                            WHEN (r_score + f_score + m_score) >= 6 THEN 3
                            ELSE 4
                        END AS segment_id,
                        CASE
                            WHEN (r_score + f_score + m_score) >= 10 THEN 'Champions'
                            WHEN (r_score + f_score + m_score) >= 8 THEN 'Loyal Customers'
                            WHEN (r_score + f_score + m_score) >= 6 THEN 'Potential / Recent'
                            ELSE 'At-Risk / Hibernating'
                        END AS segment_name
                    FROM rfm_quartiles
                )
                SELECT
                    segment_id,
                    segment_name,
                    COUNT(*) AS customer_count,
                    ROUND(AVG(recency_days), 2) AS avg_recency_days,
                    ROUND(AVG(frequency_orders), 2) AS avg_frequency_orders,
                    ROUND(AVG(monetary_spend), 2) AS avg_monetary_spend,
                    ROUND(SUM(monetary_spend), 2) AS total_revenue,
                    ROUND(
                        SUM(monetary_spend) * 100.0 / GREATEST(SUM(SUM(monetary_spend)) OVER (), 0.01),
                        2
                    ) AS share_of_revenue_pct
                FROM rfm_labeled
                GROUP BY segment_id, segment_name
                ORDER BY segment_id ASC
            """
            rfm_pdf = spark.sql(rfm_sql).toPandas()

            results = {
                "batch_monthly_revenue": monthly_pdf,
                "batch_top_products": top_products_pdf,
                "batch_country_summary": country_pdf,
                "batch_rfm_segments": rfm_pdf,
            }

            if persist_to_db:
                for table_name, pdf in results.items():
                    self.db_client.write_dataframe(pdf, table_name, if_exists="replace")

            logger.info(
                "Spark SQL Batch complete: %d months, %d top products, %d countries, %d RFM segments",
                len(monthly_pdf),
                len(top_products_pdf),
                len(country_pdf),
                len(rfm_pdf),
            )
            return results
        finally:
            if own_spark:
                spark.stop()
