"""UCI Online Retail II ingestion and benchmark scaling package."""

from src.ingestion.uci_loader import (
    NON_PRODUCT_CODES,
    download_uci_online_retail_ii,
    extract_products_catalog,
    is_non_product_stock_code,
    parse_uci_excel_to_dataframe,
    prepare_uci_raw_datasets,
    scale_uci_transactions_for_benchmark,
)

__all__ = [
    "NON_PRODUCT_CODES",
    "download_uci_online_retail_ii",
    "extract_products_catalog",
    "is_non_product_stock_code",
    "parse_uci_excel_to_dataframe",
    "prepare_uci_raw_datasets",
    "scale_uci_transactions_for_benchmark",
]
