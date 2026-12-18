"""values.to_type: the one rule for turning a text value into a column's type (silver uses it,
and the drift preview counts with it, so both always agree)."""
from datetime import date

import duckdb
import pytest

from lakehouse.values import to_type


def convert(value, typ):
    return duckdb.execute(f"SELECT {to_type('v', typ)} FROM (SELECT CAST(? AS VARCHAR) AS v)", [value]).fetchone()[0]


@pytest.mark.parametrize("value, typ, expected", [
    ("4,530,829", "BIGINT", 4530829),          # thousands with commas
    ("4 530 829", "BIGINT", 4530829),          # ... with spaces
    ("4\u00a0530\u00a0829", "BIGINT", 4530829),  # ... with no-break spaces (spreadsheets, French locale)
    ("4.530.829", "BIGINT", 4530829),          # ... with dots, two or more groups (European)
    ("-1,234", "BIGINT", -1234),
    ("4,530", "BIGINT", 4530),                 # one group: for an integer it can only be thousands
    (" 12 ", "BIGINT", 12),
    ("12", "INTEGER", 12),
    ("12.0", "BIGINT", 12),                    # an Excel number read as text
    ("1,234.5", "DOUBLE", 1234.5),             # comma thousands + dot decimals
    ("1.234,5", "DOUBLE", 1234.5),             # dot thousands + comma decimals
    ("1 234,5", "DOUBLE", 1234.5),             # space thousands + comma decimals
    ("2.5", "DOUBLE", 2.5),
    ("2026-12-18", "DATE", date(2026, 12, 18)),  # not a number: plain cast
])
def test_converts(value, typ, expected):
    assert convert(value, typ) == expected


@pytest.mark.parametrize("value, typ", [
    ("4,5", "BIGINT"),        # a decimal comma, not thousands: never read as 45
    ("4,5", "DOUBLE"),        # we don't guess the decimal separator of a lone number
    ("4,530", "DOUBLE"),      # 4530 or 4.53? ambiguous for a decimal column: left empty
    ("4.530", "BIGINT"),      # one dot group: 4.53 or 4530? ambiguous
    ("12.5", "BIGINT"),       # not rounded to 13: that would be a wrong number, not a converted one
    ("1,23,456", "BIGINT"),   # not a thousands pattern
    ("N/A", "BIGINT"),
    ("", "BIGINT"),
    ("12abc", "BIGINT"),
])
def test_does_not_guess(value, typ):
    assert convert(value, typ) is None


def test_null_stays_null():
    assert convert(None, "BIGINT") is None


def test_non_text_values_pass_through():
    assert duckdb.execute(f"SELECT {to_type('42', 'BIGINT')}").fetchone()[0] == 42
    assert duckdb.execute(f"SELECT {to_type('2.5', 'DOUBLE')}").fetchone()[0] == 2.5
