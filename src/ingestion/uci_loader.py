"""Bộ nạp dữ liệu UCI Online Retail II, trích danh mục SKU và nhân bản cho benchmark."""

from __future__ import annotations

import zipfile
from datetime import datetime
from pathlib import Path

import numpy as np
import openpyxl
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import LAKEHOUSE_CONFIG, LakehouseConfig
from src.utils.logger import get_logger

logger = get_logger("UCILoader")

NON_PRODUCT_CODES = frozenset(
    {
        "POST",
        "D",
        "M",
        "BANK CHARGES",
        "PADS",
        "DOT",
        "CRUK",
        "ADJUST",
        "ADJUST2",
        "TEST",
        "C2",
        "AMAZONFEE",
        "SAMPLES",
    }
)

WAREHOUSE_NOTE_TOKENS = (
    "damaged",
    "check",
    "found",
    "missing",
    "adjustment",
    "wet",
    "smashed",
    "lost",
    "broken",
    "thrown away",
    "wrong",
)

UCI_RAW_COLUMNS = [
    "Invoice",
    "StockCode",
    "Description",
    "Quantity",
    "InvoiceDate",
    "Price",
    "Customer_ID",
    "Country",
]


def is_non_product_stock_code(code: object) -> bool:
    """Trả về True nếu mã là phí kế toán, bưu phí, mã test hoặc không chứa chữ số (không phải SKU bán lẻ thật)."""
    if code is None or (isinstance(code, float) and np.isnan(code)):
        return True
    cleaned = str(code).strip().upper()
    if not cleaned or cleaned in {"NAN", "NONE", "NULL"}:
        return True
    if cleaned in NON_PRODUCT_CODES:
        return True
    if cleaned.startswith("TEST") or cleaned.startswith("ADJUST"):
        return True
    # Mọi mã sản phẩm bán lẻ thật trong UCI Online Retail II đều có ít nhất 1 chữ số ASCII (vd: 22423, 85123A)
    return not any(ch.isdigit() for ch in cleaned)


def _format_id_cell(val: object) -> str | None:
    """Chuẩn hóa ô ID đọc từ Excel (số thực hoặc chuỗi), ví dụ 489434.0 -> '489434'."""
    if val is None:
        return None
    if isinstance(val, bool):
        return str(val)
    if isinstance(val, int):
        return str(val)
    if isinstance(val, float):
        if np.isnan(val):
            return None
        if val.is_integer():
            return str(int(val))
        return str(val).strip()
    text = str(val).strip()
    if not text or text.upper() in {"NAN", "NONE", "NULL"}:
        return None
    if text.endswith(".0") and text[:-2].isdigit():
        return text[:-2]
    return text


def _format_date_cell(val: object) -> str | None:
    """Định dạng thời gian hóa đơn thống nhất thành chuỗi 'YYYY-MM-DD HH:MM:SS'."""
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.strftime("%Y-%m-%d %H:%M:%S")
    text = str(val).strip()
    return text if text else None


def download_uci_online_retail_ii(
    config: LakehouseConfig = LAKEHOUSE_CONFIG,
    force_download: bool = False,
) -> Path:
    """Tải và giải nén file Excel UCI Online Retail II (có dùng cache cục bộ và tự thử lại 3 lần)."""
    config.raw_dir.mkdir(parents=True, exist_ok=True)
    xlsx_path = config.uci_xlsx_path
    zip_path = config.uci_zip_path

    if xlsx_path.exists() and xlsx_path.stat().st_size > 1_000_000 and not force_download:
        logger.info("Using cached UCI Excel workbook: %s", xlsx_path)
        return xlsx_path

    if not zip_path.exists() or not zipfile.is_zipfile(zip_path) or force_download:
        logger.info("Downloading UCI Online Retail II from %s ...", config.uci_dataset_url)
        session = requests.Session()
        retry = Retry(
            total=3,
            backoff_factor=1.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
        )
        session.mount("https://", HTTPAdapter(max_retries=retry))
        session.mount("http://", HTTPAdapter(max_retries=retry))

        tmp_zip = zip_path.with_suffix(".zip.part")
        try:
            with session.get(config.uci_dataset_url, stream=True, timeout=(15, 180)) as resp:
                resp.raise_for_status()
                with open(tmp_zip, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
            tmp_zip.replace(zip_path)
            logger.info("Downloaded UCI zip archive (%.2f MB)", zip_path.stat().st_size / (1024 * 1024))
        finally:
            if tmp_zip.exists():
                tmp_zip.unlink(missing_ok=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        xlsx_entries = [name for name in zf.namelist() if name.lower().endswith(".xlsx")]
        if not xlsx_entries:
            raise ValueError(f"No .xlsx workbook found inside {zip_path}")
        target_member = xlsx_entries[0]
        tmp_xlsx = xlsx_path.with_suffix(".xlsx.part")
        with zf.open(target_member) as src, open(tmp_xlsx, "wb") as dst:
            while True:
                buf = src.read(1024 * 1024)
                if not buf:
                    break
                dst.write(buf)
        tmp_xlsx.replace(xlsx_path)

    logger.info("Extracted UCI Excel workbook to %s", xlsx_path)
    return xlsx_path


def parse_uci_excel_to_dataframe(xlsx_path: Path) -> pd.DataFrame:
    """Đọc cả 2 sheet ('Year 2009-2010' và 'Year 2010-2011') từ file Excel UCI theo chế độ read_only để tiết kiệm RAM."""
    wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
    records: list[tuple[object, ...]] = []
    try:
        target_sheets = [s for s in ("Year 2009-2010", "Year 2010-2011") if s in wb.sheetnames]
        if not target_sheets:
            target_sheets = list(wb.sheetnames)

        for sheet_name in target_sheets:
            ws = wb[sheet_name]
            rows_iter = ws.iter_rows(values_only=True)
            header_raw = next(rows_iter, None)
            if header_raw is None:
                continue
            headers = [str(h).strip() if h is not None else "" for h in header_raw]
            col_idx = {h: idx for idx, h in enumerate(headers)}

            inv_i = col_idx.get("Invoice", 0)
            stk_i = col_idx.get("StockCode", 1)
            desc_i = col_idx.get("Description", 2)
            qty_i = col_idx.get("Quantity", 3)
            dt_i = col_idx.get("InvoiceDate", 4)
            price_i = col_idx.get("Price", col_idx.get("UnitPrice", 5))
            cust_i = col_idx.get("Customer ID", col_idx.get("CustomerID", 6))
            ctry_i = col_idx.get("Country", 7)

            sheet_count = 0
            for row in rows_iter:
                if row is None or all(cell is None for cell in row):
                    continue
                inv_val = _format_id_cell(row[inv_i])
                stk_val = _format_id_cell(row[stk_i])
                desc_raw = row[desc_i]
                desc_val = " ".join(str(desc_raw).split()) if desc_raw is not None else None
                qty_raw = row[qty_i]
                try:
                    qty_val = int(qty_raw) if isinstance(qty_raw, (int, float)) and float(qty_raw).is_integer() else float(qty_raw)
                except (TypeError, ValueError):
                    qty_val = None
                dt_val = _format_date_cell(row[dt_i])
                price_raw = row[price_i]
                try:
                    price_val = float(price_raw) if price_raw is not None else np.nan
                except (TypeError, ValueError):
                    price_val = np.nan
                cust_val = _format_id_cell(row[cust_i]) or ""
                ctry_raw = row[ctry_i]
                ctry_val = str(ctry_raw).strip() if ctry_raw is not None and str(ctry_raw).strip() else "Unspecified"

                records.append(
                    (inv_val, stk_val, desc_val, qty_val, dt_val, price_val, cust_val, ctry_val)
                )
                sheet_count += 1
            logger.info("Parsed sheet '%s': %d rows", sheet_name, sheet_count)
    finally:
        wb.close()

    return pd.DataFrame(records, columns=UCI_RAW_COLUMNS)


def _is_clean_catalog_description(desc: object) -> bool:
    if desc is None or (isinstance(desc, float) and np.isnan(desc)):
        return False
    text = " ".join(str(desc).split())
    if len(text) < 3 or set(text) == {"?"}:
        return False
    lower = text.lower()
    if text == lower and any(tok in lower for tok in WAREHOUSE_NOTE_TOKENS):
        return False
    return True


def extract_products_catalog(raw_df: pd.DataFrame) -> pd.DataFrame:
    """Xây dựng danh mục sản phẩm chuẩn (SKU, tên phổ biến sạch nhất, giá trung vị) từ dữ liệu thô."""
    if raw_df.empty:
        return pd.DataFrame(columns=["StockCode", "Description", "Unit_Price", "Total_Invoices"])

    df = raw_df.copy()
    df["StockCode"] = df["StockCode"].astype(str).str.strip().str.upper()
    df["Price"] = pd.to_numeric(df["Price"], errors="coerce")
    df["Quantity"] = pd.to_numeric(df["Quantity"], errors="coerce")
    df["Invoice"] = df["Invoice"].fillna("").astype(str).str.strip()

    valid_mask = (
        df["StockCode"].ne("")
        & ~df["StockCode"].map(is_non_product_stock_code)
        & df["Price"].notna()
        & (df["Price"] > 0)
    )
    valid = df.loc[valid_mask].copy()
    if valid.empty:
        return pd.DataFrame(columns=["StockCode", "Description", "Unit_Price", "Total_Invoices"])

    valid["Clean_Desc"] = valid["Description"].where(valid["Description"].notna(), "")
    valid["Clean_Desc"] = valid["Clean_Desc"].astype(str).map(lambda s: " ".join(s.split()))
    valid["Is_Clean_Desc"] = valid["Clean_Desc"].map(_is_clean_catalog_description)

    # Chọn tên mô tả sạch xuất hiện nhiều nhất cho từng StockCode (ưu tiên không phải ghi chú kho hàng)
    clean_descs = valid.loc[valid["Is_Clean_Desc"], ["StockCode", "Clean_Desc"]]
    if not clean_descs.empty:
        desc_counts = (
            clean_descs.groupby(["StockCode", "Clean_Desc"], as_index=False)
            .size()
            .sort_values(["StockCode", "size", "Clean_Desc"], ascending=[True, False, True])
            .drop_duplicates(subset=["StockCode"], keep="first")
            .set_index("StockCode")["Clean_Desc"]
            .to_dict()
        )
    else:
        desc_counts = {}

    # Lấy đơn giá trung vị (> 0) của từng mã sản phẩm để tránh nhiễu giá ngoại lai
    price_map = valid.groupby("StockCode")["Price"].median().round(2).to_dict()

    # Đếm số hóa đơn Completed hợp lệ có chứa từng mã sản phẩm
    completed_valid = valid.loc[
        (~valid["Invoice"].str.upper().str.startswith("C"))
        & valid["Invoice"].ne("")
        & valid["Quantity"].notna()
        & (valid["Quantity"] > 0)
    ]
    inv_counts = completed_valid.groupby("StockCode")["Invoice"].nunique().to_dict()

    rows = []
    for code in sorted(valid["StockCode"].unique()):
        desc = desc_counts.get(code)
        if not desc:
            fallback_series = valid.loc[
                (valid["StockCode"] == code) & (valid["Clean_Desc"] != ""), "Clean_Desc"
            ]
            desc = str(fallback_series.iloc[0]) if not fallback_series.empty else f"PRODUCT {code}"
        rows.append(
            {
                "StockCode": code,
                "Description": desc,
                "Unit_Price": float(price_map.get(code, 0.0)),
                "Total_Invoices": int(inv_counts.get(code, 0)),
            }
        )

    catalog_df = (
        pd.DataFrame(rows)
        .sort_values(["Total_Invoices", "StockCode"], ascending=[False, True])
        .reset_index(drop=True)
    )
    return catalog_df


def prepare_uci_raw_datasets(
    config: LakehouseConfig = LAKEHOUSE_CONFIG,
    force_regenerate: bool = False,
) -> tuple[Path, Path, dict[str, int]]:
    """Điều phối tải/đọc UCI Online Retail II và xuất 2 file CSV thô (giao dịch + danh mục sản phẩm)."""
    tx_csv = config.raw_transactions_csv_file
    prod_csv = config.raw_products_csv_file
    tx_csv.parent.mkdir(parents=True, exist_ok=True)
    prod_csv.parent.mkdir(parents=True, exist_ok=True)

    if (
        not force_regenerate
        and tx_csv.exists()
        and prod_csv.exists()
        and tx_csv.stat().st_size > 10_000_000
    ):
        logger.info("Using cached raw UCI CSV: %s", tx_csv)
        raw_df = pd.read_csv(tx_csv, dtype={"Invoice": str, "StockCode": str, "Customer_ID": str})
        prod_df = pd.read_csv(prod_csv, dtype={"StockCode": str})
        return tx_csv, prod_csv, {
            "raw_rows": int(len(raw_df)),
            "catalog_products": int(len(prod_df)),
            "unique_raw_invoices": int(raw_df["Invoice"].nunique(dropna=True)),
        }

    xlsx_path = download_uci_online_retail_ii(config=config, force_download=force_regenerate)
    raw_df = parse_uci_excel_to_dataframe(xlsx_path)
    prod_df = extract_products_catalog(raw_df)

    raw_df.to_csv(tx_csv, index=False)
    prod_df.to_csv(prod_csv, index=False)

    stats = {
        "raw_rows": int(len(raw_df)),
        "catalog_products": int(len(prod_df)),
        "unique_raw_invoices": int(raw_df["Invoice"].nunique(dropna=True)),
    }
    logger.info(
        "Exported UCI raw CSV (%d rows, %d invoices) and catalog (%d SKUs)",
        stats["raw_rows"],
        stats["unique_raw_invoices"],
        stats["catalog_products"],
    )
    return tx_csv, prod_csv, stats


def scale_uci_transactions_for_benchmark(
    base_df: pd.DataFrame,
    target_rows: int,
    seed: int = 42,
) -> pd.DataFrame:
    """Nhân bản hoặc lấy mẫu dữ liệu UCI theo từng hóa đơn nguyên vẹn để đạt đúng target_rows.

    Chỉ dùng trong bài benchmark Scaling (250K -> 1.07M -> 3.0M) nhằm giữ nguyên phân phối
    kích thước giỏ hàng và tỷ lệ đơn hủy 'C...' giống hệt tập gốc UCI.
    """
    if target_rows <= 0 or base_df.empty:
        return pd.DataFrame(columns=base_df.columns)

    n_base = len(base_df)
    if target_rows == n_base:
        return base_df.copy()

    rng = np.random.default_rng(seed)

    def _sample_subset_by_invoice(df: pd.DataFrame, k_rows: int) -> pd.DataFrame:
        inv_col = df["Invoice"].fillna("MISSING").astype(str)
        unique_invs = inv_col.unique()
        perm_invs = rng.permutation(unique_invs)
        inv_counts = inv_col.value_counts().to_dict()

        selected: list[str] = []
        acc = 0
        for inv in perm_invs:
            selected.append(inv)
            acc += int(inv_counts[inv])
            if acc >= k_rows:
                break
        sub = df[inv_col.isin(set(selected))].copy()
        if len(sub) > k_rows:
            sub = sub.iloc[:k_rows].copy()
        return sub.reset_index(drop=True)

    if target_rows < n_base:
        return _sample_subset_by_invoice(base_df, target_rows)

    chunks: list[pd.DataFrame] = [base_df.copy()]
    remaining = target_rows - n_base
    copy_idx = 1
    while remaining > 0:
        if remaining >= n_base:
            chunk = base_df.copy()
            remaining -= n_base
        else:
            chunk = _sample_subset_by_invoice(base_df, remaining)
            remaining = 0

        # Gắn hậu tố vào mã hóa đơn nhân bản để tạo các giỏ hàng tách biệt khi dựng đồ thị đồng mua
        inv_series = chunk["Invoice"].fillna("MISSING").astype(str)
        chunk["Invoice"] = inv_series + f"_S{copy_idx}"
        chunks.append(chunk)
        copy_idx += 1

    return pd.concat(chunks, ignore_index=True)
