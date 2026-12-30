"""Extra tests on small made-up data, so they test the rules and not the visible files."""
import datetime as dt
from decimal import Decimal

import pytest

from urbancart import files, parsing, transform

DAY = dt.date(2026, 12, 5)
HEADER = "receipt_id,line_no,sold_at,sku,qty,unit_price,discount,payment\n"
CATALOG = {"A-1": "pcs", "K-1": "kg"}


def test_highest_version_wins_and_bad_files_are_ignored(tmp_path):
    folder = tmp_path / "sales" / "2026-12-05"
    folder.mkdir(parents=True)
    for name in ["S01.csv", "s01_v10.csv", "S01_v2.csv", "S02.csv.part", "README.txt"]:
        (folder / name).write_text("x")
    (folder / "S03.csv").write_text("")
    found = files.list_sales_files(tmp_path, DAY)
    assert {store: path.name for store, path in found.items()} == {"S01": "s01_v10.csv"}


def test_missing_day_folder(tmp_path):
    assert files.list_sales_files(tmp_path, DAY) == {}


def test_closed_and_new_stores(tmp_path):
    (tmp_path / "stores.csv").write_text(
        "store_id,name,city,opened_on,closed_on\n"
        "S01,a,b,2025-01-01,\n"
        "S02,a,b,2025-01-01,2026-12-05\n"
        "S03,a,b,2026-12-05,\n"
    )
    assert files.expected_stores(tmp_path, DAY) == ["S01", "S03"]


@pytest.mark.parametrize("text", ["", " 1", "1 000", "1,000.5", "-", "abc", "1e3", "NaN", ".5", "5."])
def test_not_a_number(text):
    with pytest.raises(ValueError):
        parsing.parse_decimal(text)


@pytest.mark.parametrize("text", ["1", "100%", "-0.1", "120%", "%"])
def test_bad_discount(text):
    with pytest.raises(ValueError):
        parsing.parse_discount(text)


def test_first_reason_wins_duplicates_and_rounding(tmp_path):
    path = tmp_path / "S01.csv"
    path.write_text(
        HEADER
        + "R1,1,2026-12-05 10:00:00, a-1 ,1,0.05,0.5,cash\n"      # line 2: valid, amount rounds up
        + "R1,1,2026-12-05 10:00:00,A-1,1,0.05,0.5,cash\n"        # line 3: duplicate
        + "R2,1,2026-12-04 10:00:00,ZZZ,0,0,2,cash\n"             # line 4: WRONG_DATE comes first
        + "R3,1,2026-12-06 03:59:59,K-1,-0.5,1000,,cash\n"        # line 5: still 5 December
    )
    batch = transform.read_sales_file(path, DAY, CATALOG)
    assert (batch.rows_read, batch.duplicates) == (4, 1)
    assert batch.rejects == [(4, "WRONG_DATE")]
    assert [row["amount"] for row in batch.rows] == [Decimal("0.03"), Decimal("-500.00")]
    assert batch.rows[0]["payment"] == "CASH"


def test_header_only_file(tmp_path):
    path = tmp_path / "S01.csv"
    path.write_text(HEADER)
    batch = transform.read_sales_file(path, DAY, CATALOG)
    assert (batch.rows_read, batch.rows, batch.rejects) == (0, [], [])
