#!/usr/bin/env python3
"""
Messy Data Aggregator — Clean & Merge Pipeline
================================================
Reads 3 retail sales datasets (CSV, JSON, Excel) with intentional quality issues,
normalises every column, logs every dropped/modified row, and produces a single
clean Parquet + CSV output using Polars (no Pandas for the merge).

Usage:
    python clean_and_merge.py
"""

import json
import logging
import os
import re
import sys
from datetime import datetime
from pathlib import Path

import polars as pl

# ──────────────────────────────────────────────
# Logging setup
# ──────────────────────────────────────────────
LOG_DIR = Path("/home/z/my-project/download/messy_data")
LOG_DIR.mkdir(parents=True, exist_ok=True)

log_file = LOG_DIR / "cleaning.log"

logger = logging.getLogger("data_cleaner")
logger.setLevel(logging.DEBUG)

# File handler — captures everything
fh = logging.FileHandler(log_file, mode="w", encoding="utf-8")
fh.setLevel(logging.DEBUG)
fh.setFormatter(logging.Formatter(
    "%(asctime)s | %(levelname)-8s | %(message)s", datefmt="%Y-%m-%d %H:%M:%S"
))

# Console handler — INFO and above
ch = logging.StreamHandler(sys.stdout)
ch.setLevel(logging.INFO)
ch.setFormatter(logging.Formatter("%(levelname)-8s | %(message)s"))

logger.addHandler(fh)
logger.addHandler(ch)

DATA_DIR = LOG_DIR  # same folder for now
OUTPUT_DIR = LOG_DIR

# Canonical column names for the merged schema
CANONICAL_COLS = [
    "source", "order_id", "date", "customer_name", "email",
    "product", "category", "price", "quantity", "location",
]

CATEGORY_MAP = {
    "electronics": "Electronics",
    "ELECTRONICS": "Electronics",
    "home & kitchen": "Home & Kitchen",
    "HOME & KITCHEN": "Home & Kitchen",
    "sports": "Sports",
    "SPORTS": "Sports",
    "stationery": "Stationery",
    "STATIONERY": "Stationery",
}

# Date format patterns we support
DATE_FORMATS = [
    "%Y-%m-%dT%H:%M:%S%z",   # ISO with tz
    "%Y-%m-%dT%H:%M:%S",     # ISO without tz
    "%Y-%m-%d",               # ISO date
    "%m/%d/%Y",               # US
    "%d-%m-%Y",               # EU
    "%b %d, %Y",              # Long (Jan 15, 2024)
]


def strip_currency(val: str) -> str:
    """Remove currency symbols and whitespace from a price string."""
    if not isinstance(val, str):
        return str(val)
    return re.sub(r"[\$\u20ac\u20b9\s]", "", val)


def try_parse_date(raw: str) -> str | None:
    """Try multiple date formats; return ISO date string or None."""
    if not raw or not isinstance(raw, str):
        return None
    raw = raw.strip()
    # Handle trailing timezone like 'Z' or '+05:30' that strptime %z may miss
    for fmt in DATE_FORMATS:
        try:
            dt = datetime.strptime(raw, fmt)
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue
    # Fallback: try dateutil-style flexible parse manually for 'Z' suffix
    cleaned = raw.replace("Z", "+00:00")
    for fmt in DATE_FORMATS:
        try:
            dt = datetime.strptime(cleaned, fmt)
            return dt.strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def normalise_category(val: str) -> str | None:
    """Map category variants to canonical title-case form."""
    if not val or not isinstance(val, str):
        return None
    val = val.strip()
    return CATEGORY_MAP.get(val, val.title())


# ──────────────────────────────────────────────
# Source 1: CSV
# ──────────────────────────────────────────────
def load_csv(path: str) -> pl.DataFrame:
    """Load CSV, rename columns, and return a Polars DataFrame."""
    logger.info("Loading CSV: %s", path)
    # Read all columns as Utf8 to preserve mixed date formats / currency symbols
    sample_cols = pl.read_csv(path, n_rows=1).columns
    df = pl.read_csv(path, ignore_errors=True, schema_overrides={col: pl.Utf8 for col in sample_cols})
    logger.info("CSV raw rows: %d, columns: %s", len(df), df.columns)

    # Rename to canonical (strip whitespace from column names)
    rename_map = {
        "Order ID": "order_id",
        " Date ": "date",
        "Customer Name": "customer_name",
        "Email": "email",
        "Product": "product",
        "Category": "category",
        "Price": "price",
        "Quantity": "quantity",
        "Store Location": "location",
    }
    df = df.rename({k: v for k, v in rename_map.items() if k in df.columns})
    df = df.with_columns(pl.lit("csv").alias("source"))
    return df


def clean_csv(df: pl.DataFrame) -> pl.DataFrame:
    """Row-by-row cleaning of the CSV source with full logging."""
    logger.info("--- Cleaning CSV rows ---")
    keep_indices = []

    for idx, row in enumerate(df.iter_rows(named=True)):
        issues = []
        order_id = row.get("order_id", "")

        # --- Price ---
        price_raw = row.get("price", None)
        if price_raw is None or (isinstance(price_raw, str) and price_raw.strip() == ""):
            issues.append("Missing critical field 'price'")
            logger.warning("Dropped row %d (%s): Missing critical field 'price'", idx, order_id)
            continue
        try:
            price_clean = float(strip_currency(str(price_raw)))
        except ValueError:
            issues.append(f"Unparseable price: '{price_raw}'")
            logger.warning("Dropped row %d (%s): Unparseable price '%s'", idx, order_id, price_raw)
            continue
        if price_clean <= 0:
            issues.append(f"Non-positive price: {price_clean}")
            logger.warning("Dropped row %d (%s): Non-positive price %s", idx, order_id, price_clean)
            continue

        # --- Quantity ---
        qty_raw = row.get("quantity", None)
        if qty_raw is None or (isinstance(qty_raw, str) and qty_raw.strip() == ""):
            issues.append("Missing critical field 'quantity'")
            logger.warning("Dropped row %d (%s): Missing critical field 'quantity'", idx, order_id)
            continue
        try:
            qty_clean = int(float(str(qty_raw)))
        except ValueError:
            issues.append(f"Unparseable quantity: '{qty_raw}'")
            logger.warning("Dropped row %d (%s): Unparseable quantity '%s'", idx, order_id, qty_raw)
            continue
        if qty_clean <= 0:
            logger.info("Row %d (%s): Modified — Non-positive quantity %s -> set to 1", idx, order_id, qty_clean)
            qty_clean = 1

        # --- Date ---
        date_raw = row.get("date", None)
        date_clean = try_parse_date(str(date_raw) if date_raw else "")
        if date_clean is None:
            logger.warning("Dropped row %d (%s): Unparseable date '%s'", idx, order_id, date_raw)
            continue

        # --- Category ---
        cat_raw = row.get("category", None)
        cat_clean = normalise_category(cat_raw)
        if cat_clean is None:
            logger.info("Row %d (%s): Missing category — will be filled as 'Unknown'", idx, order_id)
            cat_clean = "Unknown"

        # --- String fields: strip whitespace ---
        customer = str(row.get("customer_name", "")).strip() or None
        email = str(row.get("email", "")).strip() or None
        product = str(row.get("product", "")).strip() or None
        location = str(row.get("location", "")).strip() or None

        if not product:
            logger.warning("Dropped row %d (%s): Missing critical field 'product'", idx, order_id)
            continue

        if issues:
            logger.info("Row %d (%s): Modified — %s", idx, order_id, "; ".join(issues))

        keep_indices.append({
            "source": "csv",
            "order_id": str(order_id),
            "date": date_clean,
            "customer_name": customer,
            "email": email,
            "product": product,
            "category": cat_clean,
            "price": price_clean,
            "quantity": qty_clean,
            "location": location,
        })

    logger.info("CSV: kept %d / %d rows", len(keep_indices), len(df))
    return pl.DataFrame(keep_indices, schema=CANONICAL_COLS)


# ──────────────────────────────────────────────
# Source 2: JSON
# ──────────────────────────────────────────────
def load_json(path: str) -> pl.DataFrame:
    """Load nested JSON and flatten into a Polars DataFrame."""
    logger.info("Loading JSON: %s", path)
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    records = data.get("sales", [])
    logger.info("JSON raw records: %d", len(records))

    rows = []
    for rec in records:
        cust = rec.get("customer") or {}
        rows.append({
            "order_id": rec.get("transaction_id"),
            "date": rec.get("timestamp"),
            "customer_name": cust.get("name"),
            "email": cust.get("email"),
            "product": rec.get("product"),
            "category": rec.get("category"),
            "price": rec.get("price"),
            "quantity": rec.get("quantity"),
            "location": rec.get("channel"),
        })

    df = pl.DataFrame(rows)
    df = df.with_columns(pl.lit("json_api").alias("source"))
    return df


def clean_json(df: pl.DataFrame) -> pl.DataFrame:
    """Row-by-row cleaning of the JSON source with full logging."""
    logger.info("--- Cleaning JSON rows ---")
    keep_indices = []

    for idx, row in enumerate(df.iter_rows(named=True)):
        order_id = row.get("order_id", "")

        # --- Price (may be float or string) ---
        price_raw = row.get("price", None)
        if price_raw is None:
            logger.warning("Dropped row %d (%s): Missing critical field 'price'", idx, order_id)
            continue
        try:
            price_clean = float(strip_currency(str(price_raw)))
        except (ValueError, TypeError):
            logger.warning("Dropped row %d (%s): Unparseable price '%s'", idx, order_id, price_raw)
            continue
        if price_clean <= 0:
            logger.warning("Dropped row %d (%s): Non-positive price %s", idx, order_id, price_clean)
            continue

        # --- Quantity ---
        qty_raw = row.get("quantity", None)
        if qty_raw is None:
            logger.warning("Dropped row %d (%s): Missing critical field 'quantity'", idx, order_id)
            continue
        try:
            qty_clean = int(float(str(qty_raw)))
        except (ValueError, TypeError):
            logger.warning("Dropped row %d (%s): Unparseable quantity '%s'", idx, order_id, qty_raw)
            continue
        if qty_clean <= 0:
            logger.info("Row %d (%s): Modified — Non-positive quantity %s -> set to 1", idx, order_id, qty_clean)
            qty_clean = 1

        # --- Date ---
        date_raw = row.get("date", None)
        date_clean = try_parse_date(str(date_raw) if date_raw else "")
        if date_clean is None:
            logger.warning("Dropped row %d (%s): Unparseable date '%s'", idx, order_id, date_raw)
            continue

        # --- Category ---
        cat_clean = normalise_category(row.get("category"))
        if cat_clean is None:
            logger.info("Row %d (%s): Missing category -> 'Unknown'", idx, order_id)
            cat_clean = "Unknown"

        # --- String fields ---
        customer = str(row.get("customer_name") or "").strip() or None
        email = str(row.get("email") or "").strip() or None
        product = str(row.get("product") or "").strip() or None
        location = str(row.get("location") or "").strip() or None

        if not product:
            logger.warning("Dropped row %d (%s): Missing critical field 'product'", idx, order_id)
            continue

        keep_indices.append({
            "source": "json_api",
            "order_id": str(order_id),
            "date": date_clean,
            "customer_name": customer,
            "email": email,
            "product": product,
            "category": cat_clean,
            "price": price_clean,
            "quantity": qty_clean,
            "location": location,
        })

    logger.info("JSON: kept %d / %d rows", len(keep_indices), len(df))
    return pl.DataFrame(keep_indices, schema=CANONICAL_COLS)


# ──────────────────────────────────────────────
# Source 3: Excel
# ──────────────────────────────────────────────
def load_excel(path: str) -> pl.DataFrame:
    """Load Excel, drop fully-empty rows, rename columns."""
    logger.info("Loading Excel: %s", path)
    df = pl.read_excel(path)
    # Cast all columns to Utf8 to preserve raw values (dates, prices as text)
    df = df.select(pl.all().cast(pl.Utf8))
    logger.info("Excel raw rows: %d, columns: %s", len(df), df.columns)

    # Drop rows where ALL columns are null
    before = len(df)
    df = df.filter(pl.all_horizontal(pl.col(c).is_not_null() for c in df.columns))
    dropped_empty = before - len(df)
    if dropped_empty:
        logger.info("Excel: dropped %d fully-empty rows", dropped_empty)

    rename_map = {
        "order_id": "order_id",
        "date": "date",
        "customer_name": "customer_name",
        "email": "email",
        "product": "product",
        "category": "category",
        "unit_price": "price",
        "qty": "quantity",
        "region": "location",
    }
    df = df.rename({k: v for k, v in rename_map.items() if k in df.columns})
    df = df.with_columns(pl.lit("excel").alias("source"))
    return df


def clean_excel(df: pl.DataFrame) -> pl.DataFrame:
    """Row-by-row cleaning of the Excel source with full logging."""
    logger.info("--- Cleaning Excel rows ---")
    keep_indices = []

    for idx, row in enumerate(df.iter_rows(named=True)):
        order_id = row.get("order_id", "")

        # --- Price ---
        price_raw = row.get("price", None)
        if price_raw is None:
            logger.warning("Dropped row %d (%s): Missing critical field 'price'", idx, order_id)
            continue
        try:
            price_clean = float(strip_currency(str(price_raw)))
        except (ValueError, TypeError):
            logger.warning("Dropped row %d (%s): Unparseable price '%s'", idx, order_id, price_raw)
            continue
        if price_clean <= 0:
            logger.warning("Dropped row %d (%s): Non-positive price %s", idx, order_id, price_clean)
            continue

        # --- Quantity ---
        qty_raw = row.get("quantity", None)
        if qty_raw is None:
            logger.warning("Dropped row %d (%s): Missing critical field 'quantity'", idx, order_id)
            continue
        try:
            qty_clean = int(float(str(qty_raw)))
        except (ValueError, TypeError):
            logger.warning("Dropped row %d (%s): Unparseable quantity '%s'", idx, order_id, qty_raw)
            continue
        if qty_clean <= 0:
            logger.info("Row %d (%s): Modified — Non-positive quantity %s -> set to 1", idx, order_id, qty_clean)
            qty_clean = 1

        # --- Date ---
        date_raw = row.get("date", None)
        # Excel dates may come as datetime objects — handle both
        if isinstance(date_raw, datetime):
            date_clean = date_raw.strftime("%Y-%m-%d")
        else:
            date_clean = try_parse_date(str(date_raw) if date_raw else "")
        if date_clean is None:
            logger.warning("Dropped row %d (%s): Unparseable date '%s'", idx, order_id, date_raw)
            continue

        # --- Category (case normalise) ---
        cat_clean = normalise_category(row.get("category"))
        if cat_clean is None:
            logger.info("Row %d (%s): Missing category -> 'Unknown'", idx, order_id)
            cat_clean = "Unknown"

        # --- String fields: strip whitespace ---
        customer = str(row.get("customer_name") or "").strip() or None
        email = str(row.get("email") or "").strip() or None
        product = str(row.get("product") or "").strip() or None
        location = str(row.get("location") or "").strip() or None

        if not product:
            logger.warning("Dropped row %d (%s): Missing critical field 'product'", idx, order_id)
            continue

        keep_indices.append({
            "source": "excel",
            "order_id": str(order_id),
            "date": date_clean,
            "customer_name": customer,
            "email": email,
            "product": product,
            "category": cat_clean,
            "price": price_clean,
            "quantity": qty_clean,
            "location": location,
        })

    logger.info("Excel: kept %d / %d rows", len(keep_indices), len(df))
    return pl.DataFrame(keep_indices, schema=CANONICAL_COLS)


# ──────────────────────────────────────────────
# Merge & Output
# ──────────────────────────────────────────────
def merge_and_save(dfs: list[pl.DataFrame], out_dir: str):
    """Concatenate cleaned DataFrames using Polars and save."""
    logger.info("=== MERGING %d DataFrames with Polars concat ===", len(dfs))
    merged = pl.concat(dfs, how="diagonal_relaxed")
    logger.info("Merged shape: %d rows x %d columns", merged.height, merged.width)

    # Final dedup by order_id (keep first occurrence)
    before_dedup = merged.height
    merged = merged.unique(subset=["order_id"], maintain_order=True)
    dedup_count = before_dedup - merged.height
    if dedup_count:
        logger.info("Dedup: removed %d duplicate order_ids", dedup_count)

    # Sort by date then source
    merged = merged.sort(["date", "source"])

    # Add a derived column: total = price * quantity
    merged = merged.with_columns(
        (pl.col("price") * pl.col("quantity")).alias("total").round(2)
    )

    # Save outputs
    csv_path = os.path.join(out_dir, "merged_clean_sales.csv")
    parquet_path = os.path.join(out_dir, "merged_clean_sales.parquet")

    merged.write_csv(csv_path)
    logger.info("Saved CSV: %s (%d rows)", csv_path, merged.height)

    merged.write_parquet(parquet_path)
    logger.info("Saved Parquet: %s (%d rows)", parquet_path, merged.height)

    return merged


def print_summary(df: pl.DataFrame):
    """Print a quick summary of the final dataset."""
    logger.info("\n========== FINAL SUMMARY ==========")
    logger.info("Total rows: %d", df.height)
    logger.info("Columns: %s", df.columns)
    logger.info("Schema:\n%s", df.schema)
    logger.info("\nRows by source:")
    source_counts = df.group_by("source").len().sort("source")
    for row in source_counts.iter_rows(named=True):
        logger.info("  %s: %d", row["source"], row["len"])
    logger.info("\nRows by category:")
    cat_counts = df.group_by("category").len().sort("len", descending=True)
    for row in cat_counts.iter_rows(named=True):
        logger.info("  %s: %d", row["category"], row["len"])
    logger.info("\nPrice stats:")
    logger.info("  Min:  %.2f", df["price"].min())
    logger.info("  Max:  %.2f", df["price"].max())
    logger.info("  Mean: %.2f", df["price"].mean())
    logger.info("  Median: %.2f", df["price"].median())
    logger.info("\nDate range: %s to %s", df["date"].min(), df["date"].max())
    logger.info("Null counts per column:")
    for col in df.columns:
        nulls = df[col].null_count()
        if nulls > 0:
            logger.info("  %s: %d nulls", col, nulls)
    logger.info("==================================\n")


# ──────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────
def main():
    logger.info("Messy Data Aggregator started at %s", datetime.now().isoformat())
    logger.info("Working directory: %s", DATA_DIR)

    csv_path = os.path.join(DATA_DIR, "store_sales.csv")
    json_path = os.path.join(DATA_DIR, "api_sales.json")
    excel_path = os.path.join(DATA_DIR, "online_sales.xlsx")

    # Load all sources
    df_csv_raw = load_csv(csv_path)
    df_json_raw = load_json(json_path)
    df_excel_raw = load_excel(excel_path)

    # Clean each source
    df_csv_clean = clean_csv(df_csv_raw)
    df_json_clean = clean_json(df_json_raw)
    df_excel_clean = clean_excel(df_excel_raw)

    # Merge with Polars
    merged = merge_and_save([df_csv_clean, df_json_clean, df_excel_clean], OUTPUT_DIR)

    # Summary
    print_summary(merged)

    # Preview first 10 rows
    logger.info("Preview (first 10 rows):")
    logger.info("\n%s", merged.head(10))

    logger.info("DONE. Log file: %s", log_file)


if __name__ == "__main__":
    main()
