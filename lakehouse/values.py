"""One rule for turning a value into a column's type, as SQL.

Bronze is read as it comes (schema-on-read), so a column a file sends as text ("4,530,829") is text
there. Silver has a fixed type per column, and converts with `to_type`; the drift check uses the same
rule to tell, before an admin decides on a file, how many of its values will convert. Keeping it in
one place is what makes that preview true.

Numbers are read tolerantly, but only when the text is unambiguous:
- thousands separated by commas, spaces (also no-break) or, with two or more groups, dots:
  4,530,829 · 4 530 829 · 4.530.829 -> 4530829;
- with decimals after the other separator: 1,234.5 · 1.234,5 · 1 234,5 -> 1234.5;
- a single comma group ("4,530") is thousands for an integer column (4.53 can't be an integer), and
  ambiguous for a decimal one; a lone decimal comma ("4,5") or a single dot group in an integer
  ("4.530") is never guessed, and an integer column doesn't round "12.5". Such values become NULL,
  so they show up as not converted instead of as a wrong number.
Anything else is a plain TRY_CAST.
"""
import re

INTEGERS = {"TINYINT", "SMALLINT", "INTEGER", "INT", "BIGINT", "HUGEINT",
            "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT", "UHUGEINT"}
DECIMALS = {"FLOAT", "REAL", "DOUBLE", "DECIMAL", "NUMERIC"}
SAFE_TYPE = re.compile(r"^[A-Z][A-Z ]*(\(\d+(, ?\d+)?\))?$")


def _base(typ: str) -> str:
    return typ.split("(")[0].strip().upper()


def to_type(expr: str, typ: str) -> str:
    """SQL: the value of `expr` as `typ` (NULL when it doesn't convert). `expr` is any SQL expression;
    `typ` a DuckDB type name such as BIGINT, DOUBLE, DECIMAL(18,2) or DATE."""
    typ = typ.upper()
    if not SAFE_TYPE.match(typ):
        raise ValueError(f"unsupported type {typ!r}")
    base = _base(typ)
    if base not in INTEGERS | DECIMALS:
        return f"TRY_CAST({expr} AS {typ})"
    # text with the no-break spaces of spreadsheets turned into plain ones
    s = f"trim(replace(replace(CAST({expr} AS VARCHAR), chr(160), ' '), chr(8239), ' '))"
    num = lambda text: f"TRY_CAST({text} AS {typ})"
    cases = [
        (r"[+-]?\d{1,3}(,\d{3}){2,}(\.\d+)?|[+-]?\d{1,3},\d{3}\.\d+", num(f"replace({s}, ',', '')")),
        (r"[+-]?\d{1,3}( \d{3})+([.,]\d+)?", num(f"replace(replace({s}, ' ', ''), ',', '.')")),
        (r"[+-]?\d{1,3}(\.\d{3}){2,}(,\d+)?|[+-]?\d{1,3}\.\d{3},\d+", num(f"replace(replace({s}, '.', ''), ',', '.')")),
    ]
    if base in INTEGERS:
        cases.append((r"[+-]?\d{1,3},\d{3}", num(f"replace({s}, ',', '')")))
        cases.append((r"[+-]?\d{1,3}\.\d{3}", "NULL"))      # "4.530": 4.53 or 4530? ambiguous
        cases.append((r"[+-]?\d*\.\d*[1-9]\d*", "NULL"))    # "12.5" in an integer column: not rounded away
    whens = " ".join(f"WHEN regexp_full_match({s}, '{pattern}') THEN {then}" for pattern, then in cases)
    return f"(CASE WHEN {expr} IS NULL THEN NULL {whens} ELSE {num(s)} END)"
