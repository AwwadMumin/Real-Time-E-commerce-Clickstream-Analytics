"""Take the first N rows (already in time order) of the real dataset.

    python scripts/make_sample.py --rows 5000000
"""
import argparse
from itertools import islice

p = argparse.ArgumentParser()
p.add_argument("--src", default="data/raw/2019-Oct.csv")
p.add_argument("--rows", type=int, default=5_000_000)
args = p.parse_args()

dst = f"data/raw/sample_{args.rows // 1_000_000}M.csv" if args.rows >= 1_000_000 else f"data/raw/sample_{args.rows}.csv"
with open(args.src, encoding="utf-8") as fin, open(dst, "w", encoding="utf-8") as fout:
    for line in islice(fin, args.rows + 1):  # +1 for header
        fout.write(line)
print("wrote", dst)
