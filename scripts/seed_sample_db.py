"""Populate the local demonstration database with deterministic 2026 sales."""

import argparse
import random
import sqlite3
from contextlib import closing
from datetime import date, timedelta
from pathlib import Path

DEFAULT_DB = Path(__file__).resolve().parents[1] / "data" / "sample_ecommerce.db"
PRODUCTS = [
    ("降噪耳机", "数码", 649), ("便携键盘", "数码", 269), ("手冲咖啡壶", "家居", 159),
    ("羊毛披肩", "服饰", 329), ("瑜伽垫", "运动", 129), ("旅行背包", "户外", 299),
    ("橄榄油", "食品", 89), ("桌面阅读灯", "家居", 199), ("速干短袖", "运动", 149),
    ("野营水壶", "户外", 109), ("亚麻衬衫", "服饰", 269), ("挂耳咖啡", "食品", 59),
]


def seed(path: Path | str = DEFAULT_DB) -> Path:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(202609)
    with closing(sqlite3.connect(path)) as conn, conn:
        conn.execute("PRAGMA foreign_keys=ON")
        conn.executescript("""
            BEGIN;
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY, name TEXT, city TEXT, segment TEXT, created_at TEXT);
            CREATE TABLE IF NOT EXISTS products (
                id INTEGER PRIMARY KEY, name TEXT, category TEXT, unit_price REAL);
            CREATE TABLE IF NOT EXISTS orders (
                id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id),
                product_id INTEGER REFERENCES products(id), quantity INTEGER, total_amount REAL,
                status TEXT, order_date TEXT);
        """)
        cities = ("上海", "杭州", "深圳", "成都", "武汉")
        users = [
            (i, "客户%03d" % i, cities[i % len(cities)], "企业" if i % 4 == 0 else "个人",
             (date(2025, 11, 1) + timedelta(days=i * 2)).isoformat())
            for i in range(1, 31)
        ]
        conn.executemany("INSERT OR IGNORE INTO users VALUES (?, ?, ?, ?, ?)", users)
        conn.executemany("INSERT OR IGNORE INTO products VALUES (?, ?, ?, ?)",
                         [(i, *p) for i, p in enumerate(PRODUCTS, 1)])
        orders = []
        for i in range(1, 241):
            product = rng.randint(1, len(PRODUCTS))
            quantity = rng.randint(1, 6)
            purchased = date(2026, 1, 1) + timedelta(days=rng.randrange(334))
            orders.append((i, rng.randint(1, 30), product, quantity,
                           PRODUCTS[product - 1][2] * quantity,
                           "refunded" if i % 13 == 0 else "paid", purchased.isoformat()))
        conn.executemany("INSERT OR IGNORE INTO orders VALUES (?, ?, ?, ?, ?, ?, ?)", orders)
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--path", type=Path, default=DEFAULT_DB)
    print(seed(parser.parse_args().path))
