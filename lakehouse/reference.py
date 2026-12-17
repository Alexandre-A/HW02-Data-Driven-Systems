"""Reference data shared by the data generator and silver: the athletes, their aliases and sponsors.

The lists still live in datagen/generate.py (P1). They move here once both agree (CONTRACT.md,
"athlete aliases"); until then this module is the one place the rest of lakehouse/ imports them from.
"""
from datagen.generate import FIGURES, SPONSORS

__all__ = ["FIGURES", "SPONSORS", "alias_rows"]


def alias_rows() -> list[tuple[str, str, str]]:
    """(alias, figure_id, canonical name) for every spelling of every athlete, the name included."""
    return [(alias, f["id"], f["name"]) for f in FIGURES for alias in dict.fromkeys([f["name"], *f["aliases"]])]
