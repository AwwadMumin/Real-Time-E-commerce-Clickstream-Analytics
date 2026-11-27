"""Generate data/sample/events_sample.csv: SYNTHETIC rows in the Kaggle file's format.

Only for development and tests before the real dataset is downloaded. Results in the report
must come from the real data, never from this file.

    python scripts/generate_synthetic_sample.py --rows 20000
"""
import argparse
import csv
import random
import uuid
from datetime import datetime, timedelta

CATEGORIES = [
    ("electronics.smartphone", ["samsung", "apple", "xiaomi", "huawei"], (120, 1200)),
    ("computers.notebook", ["lenovo", "asus", "hp", "acer"], (300, 2000)),
    ("electronics.audio.headphone", ["sony", "jbl", "apple", "samsung"], (15, 350)),
    ("appliances.kitchen.refrigerators", ["lg", "samsung", "bosch"], (250, 1500)),
    ("electronics.video.tv", ["samsung", "lg", "sony"], (200, 2500)),
    ("", [""], (5, 80)),  # missing category, like the real data
]

p = argparse.ArgumentParser()
p.add_argument("--rows", type=int, default=20_000)
p.add_argument("--out", default="data/sample/events_sample.csv")
args = p.parse_args()

rng = random.Random(7)
products = []
for ci, (code, brands, (lo, hi)) in enumerate(CATEGORIES):
    for _ in range(60):
        products.append((rng.randint(1_000_000, 9_999_999), 2053013555631882000 + ci, code,
                         rng.choice(brands), round(rng.uniform(lo, hi), 2)))
weights = [1 / (i + 1) ** 0.9 for i in range(len(products))]  # skewed popularity -> heavy hitters
users = [rng.randint(500_000_000, 600_000_000) for _ in range(3000)]

t = datetime(2019, 10, 1, 0, 0, 0)
with open(args.out, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["event_time", "event_type", "product_id", "category_id", "category_code",
                "brand", "price", "user_id", "user_session"])
    for _ in range(args.rows):
        t += timedelta(seconds=rng.expovariate(1 / 0.6))
        pid, cid, code, brand, price = rng.choices(products, weights)[0]
        etype = rng.choices(["view", "cart", "purchase"], [0.90, 0.07, 0.03])[0]
        w.writerow([t.strftime("%Y-%m-%d %H:%M:%S UTC"), etype, pid, cid, code, brand, price,
                    rng.choice(users), str(uuid.UUID(int=rng.getrandbits(128)))])
print("wrote", args.out)
