#!/usr/bin/env python3
"""
Generate 3 intentionally messy retail sales datasets:
  1. CSV  - mixed date formats, currency symbols, missing values, encoding landmines
  2. JSON - nested structure, nulls, inconsistent types
  3. Excel - whitespace, zero/negative prices, empty rows, case inconsistencies
"""

import csv
import json
import random
import os
from datetime import datetime, timedelta
from faker import Faker
from openpyxl import Workbook

fake = Faker()
Faker.seed(42)
random.seed(42)

PRODUCTS = [
    ("Wireless Mouse", "Electronics"), ("USB-C Hub", "Electronics"),
    ("Mechanical Keyboard", "Electronics"), ("Monitor Stand", "Electronics"),
    ("Coffee Mug", "Home & Kitchen"), ("Throw Pillow", "Home & Kitchen"),
    ("Cutting Board", "Home & Kitchen"), ("Lamp", "Home & Kitchen"),
    ("Running Shoes", "Sports"), ("Yoga Mat", "Sports"),
    ("Water Bottle", "Sports"), ("Backpack", "Sports"),
    ("Notebook", "Stationery"), ("Pen Set", "Stationery"),
    ("Desk Organizer", "Stationery"), ("Sticky Notes", "Stationery"),
]

CATEGORIES_ALT = {
    "Electronics": ["electronics", "ELECTRONICS", "Electronics"],
    "Home & Kitchen": ["Home & Kitchen", "home & kitchen", "HOME & KITCHEN"],
    "Sports": ["Sports", "sports", "SPORTS"],
    "Stationery": ["Stationery", "stationery", "STATIONERY"],
}

CURRENCIES = ["$", "\u20ac", "\u20b9", ""]  # $, euro, rupee

BASE_DATE = datetime(2024, 1, 1)


def rand_date(fmt="mixed"):
    d = BASE_DATE + timedelta(days=random.randint(0, 364))
    if fmt == "iso":
        return d.strftime("%Y-%m-%dT%H:%M:%S") + random.choice(["+05:30", "+00:00", "Z", ""])
    if fmt == "us":
        return d.strftime("%m/%d/%Y")
    if fmt == "eu":
        return d.strftime("%d-%m-%Y")
    if fmt == "long":
        return d.strftime("%b %d, %Y")
    # mixed
    return random.choice([
        d.strftime("%m/%d/%Y"),
        d.strftime("%d-%m-%Y"),
        d.strftime("%Y-%m-%d"),
        d.strftime("%b %d, %Y"),
    ])


def rand_price(include_currency=True, messy=False):
    price = round(random.uniform(2.0, 499.99), 2)
    if messy and random.random() < 0.08:
        price = round(random.uniform(-50, 0), 2)
    if messy and random.random() < 0.05:
        price = 0.0
    if include_currency and random.random() < 0.7:
        cur = random.choice(CURRENCIES)
        return f"{cur}{price:.2f}"
    return f"{price:.2f}"


def make_csv(path, n=200):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["Order ID", " Date ", "Customer Name", "Email", "Product", "Category",
                      "Price", "Quantity", "Store Location"])
        for i in range(1, n + 1):
            prod, cat = random.choice(PRODUCTS)
            row = [
                f"ORD-{i:04d}",
                rand_date("mixed"),
                fake.name() if random.random() > 0.07 else "",
                fake.email() if random.random() > 0.05 else "",
                prod,
                cat if random.random() > 0.06 else "",
                rand_price(include_currency=True) if random.random() > 0.08 else "",
                random.randint(1, 20) if random.random() > 0.06 else "",
                fake.city() if random.random() > 0.04 else "",
            ]
            if random.random() < 0.05:
                row[7] = str(-random.randint(1, 10))
            if i in (23, 87):
                row[2] = "Jos\u00e9 Garc\u00eda"
                row[4] = "R\u00e9sum\u00e9 Pad"
            w.writerow(row)
    print(f"[generate] CSV  -> {path}  ({n} rows)")


def make_json(path, n=180):
    records = []
    for i in range(1, n + 1):
        prod, cat = random.choice(PRODUCTS)
        price_val = round(random.uniform(2.0, 499.99), 2)
        price = price_val if random.random() > 0.15 else f"{price_val:.2f}"
        record = {
            "transaction_id": f"TXN-{i:05d}",
            "timestamp": rand_date("iso"),
            "customer": {
                "name": fake.name() if random.random() > 0.06 else None,
                "email": fake.email() if random.random() > 0.04 else None,
            },
            "product": prod,
            "category": cat if random.random() > 0.10 else None,
            "price": price if random.random() > 0.05 else None,
            "quantity": random.randint(1, 15) if random.random() > 0.05 else None,
            "channel": random.choice(["web", "mobile", "in-store"]),
        }
        if random.random() < 0.08:
            record["discount_code"] = "SAVE" + str(random.randint(10, 50))
        if random.random() < 0.05:
            record["notes"] = fake.sentence()
        records.append(record)
    with open(path, "w", encoding="utf-8") as f:
        json.dump({"sales": records, "meta": {"source": "api", "version": "2.1"}}, f, indent=2, ensure_ascii=False)
    print(f"[generate] JSON -> {path}  ({n} records)")


def make_excel(path, n=220):
    wb = Workbook()
    ws = wb.active
    ws.title = "Sales Data"
    headers = ["order_id", "date", "customer_name", "email", "product", "category",
               "unit_price", "qty", "region"]
    ws.append(headers)
    for i in range(1, n + 1):
        prod, cat = random.choice(PRODUCTS)
        cat_variant = random.choice(CATEGORIES_ALT[cat])
        price = round(random.uniform(2.0, 499.99), 2)
        if random.random() < 0.06:
            price = 0.0
        if random.random() < 0.04:
            price = round(random.uniform(-30, -1), 2)
        row = [
            f"EORD-{i:04d}",
            rand_date("us"),
            f"  {fake.name()}  " if random.random() > 0.05 else "",
            fake.email() if random.random() > 0.04 else "",
            f" {prod} " if random.random() > 0.03 else "",
            cat_variant,
            price if random.random() > 0.07 else "",
            random.randint(1, 25) if random.random() > 0.05 else "",
            fake.country() if random.random() > 0.04 else "",
        ]
        ws.append(row)
        if i in (45, 112, 178):
            ws.append([])
    wb.save(path)
    print(f"[generate] XLSX -> {path}  ({n} rows + 3 empty)")


if __name__ == "__main__":
    out = "/home/z/my-project/download/messy_data"
    os.makedirs(out, exist_ok=True)
    make_csv(os.path.join(out, "store_sales.csv"))
    make_json(os.path.join(out, "api_sales.json"))
    make_excel(os.path.join(out, "online_sales.xlsx"))
    print("\n[generate] All 3 messy datasets created.")