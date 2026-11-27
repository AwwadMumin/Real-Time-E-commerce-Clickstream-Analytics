#!/usr/bin/env bash
# Downloads the REES46 e-commerce dataset (October 2019 file) into data/raw/.
# Needs a Kaggle API token: https://www.kaggle.com/settings -> "Create New Token" -> ~/.kaggle/kaggle.json
# Or download manually from:
#   https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store
# and put 2019-Oct.csv in data/raw/.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data/raw
pip install -q kaggle
kaggle datasets download -d mkechinov/ecommerce-behavior-data-from-multi-category-store \
  -f 2019-Oct.csv -p data/raw
cd data/raw && (unzip -o 2019-Oct.csv.zip && rm -f 2019-Oct.csv.zip) || true
ls -lh
