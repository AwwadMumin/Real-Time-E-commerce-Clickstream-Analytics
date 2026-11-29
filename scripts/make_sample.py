"""Take the first N rows (already in time order) of the real dataset.

    python scripts/make_sample.py --rows 5000000

The source can be the plain CSV or the .csv.gz file; the latter is read without unpacking it to disk.
"""
import argparse
import gzip
import os
from itertools import islice

DEFAULT_SRC = "data/raw/2019-Oct.csv"

p = argparse.ArgumentParser()
p.add_argument("--src", default=None, help=f"default: {DEFAULT_SRC}, or {DEFAULT_SRC}.gz")
p.add_argument("--rows", type=int, default=5_000_000)
args = p.parse_args()

src = args.src or (DEFAULT_SRC if os.path.exists(DEFAULT_SRC) else DEFAULT_SRC + ".gz")
opener = gzip.open if src.endswith(".gz") else open

dst = f"data/raw/sample_{args.rows // 1_000_000}M.csv" if args.rows >= 1_000_000 else f"data/raw/sample_{args.rows}.csv"
with opener(src, "rt", encoding="utf-8") as fin, open(dst, "w", encoding="utf-8") as fout:
    for line in islice(fin, args.rows + 1):  # +1 for header
        fout.write(line)
print("wrote", dst)
