"""T1-T2: find the POS files of a business day and decide whether enough stores have arrived."""
from __future__ import annotations

import csv
import datetime as dt
import re
from pathlib import Path

# <store_id>.csv or <store_id>_v<N>.csv; anything else in the folder is ignored
FILE_NAME = re.compile(r"(?P<store>[a-z]+[0-9]+)(?:_v(?P<version>[0-9]+))?\.csv", re.IGNORECASE)


def list_sales_files(landing_dir, business_date: dt.date) -> dict[str, Path]:
    """T1. {store_id: path} of the files that count for this business day (DATASET.md §2)."""
    folder = Path(landing_dir) / "sales" / business_date.isoformat()
    if not folder.is_dir():
        return {}

    best: dict[str, tuple[int, Path]] = {}
    for path in sorted(folder.iterdir()):
        match = FILE_NAME.fullmatch(path.name)
        # .part files don't match the pattern; an empty file is a failed upload
        if not match or not path.is_file() or path.stat().st_size == 0:
            continue
        store = match["store"].upper()
        version = int(match["version"] or 1)
        if store not in best or version > best[store][0]:
            best[store] = (version, path)
    return {store: path for store, (_, path) in best.items()}


def expected_stores(landing_dir, business_date: dt.date) -> list[str]:
    """T2. Sorted ids of the stores that are open on this business day (landing/stores.csv)."""
    expected = []
    with open(Path(landing_dir) / "stores.csv", newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            opened_on = dt.date.fromisoformat(row["opened_on"].strip())
            closed_text = (row["closed_on"] or "").strip()
            closed_on = dt.date.fromisoformat(closed_text) if closed_text else None
            if opened_on <= business_date and (closed_on is None or business_date < closed_on):
                expected.append(row["store_id"].strip().upper())
    return sorted(expected)


def sales_ready(landing_dir, business_date: dt.date, min_share: float) -> bool:
    """T2. True when files from at least `min_share` of the expected stores have arrived."""
    expected = set(expected_stores(landing_dir, business_date))
    if not expected:
        return True
    arrived = expected & set(list_sales_files(landing_dir, business_date))
    return len(arrived) / len(expected) >= min_share
