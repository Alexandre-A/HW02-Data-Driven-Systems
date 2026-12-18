"""When to compact. A partition is compacted when all four hold:

  used        its source had at least COMPACT_MIN_QUERIES queries in the last COMPACT_WINDOW_MIN minutes
  slow        those queries' p95 is at least COMPACT_MIN_P95_MS          (the professor: "when queries get slow")
  fragmented  it has at least COMPACT_MIN_FILES raw files averaging under COMPACT_MAX_AVG_KB  (the brief)
  closed      no new raw file for COMPACT_QUIET_MIN minutes, so we don't compact while files still arrive

and none of its raw files changed a column's type (drift.py). Such a file is first 'pending' (not read
at all); once an admin confirms it, it is read again, but a Delta table can't take the new type, so
its partition stays raw (still queryable).

Signals come from ops.query_log (per source) and ops.file_registry (per partition).

Compaction appends to a Delta table, so its partitions fragment too: a Delta partition is optimized
(its files rewritten into one) when it has at least COMPACT_DELTA_MIN_FILES files.
"""
from dataclasses import dataclass
from datetime import date, datetime


@dataclass(frozen=True)
class Decision:
    source: str
    zone: str
    day: date
    compact: bool
    why: str


def decide(partitions: list[tuple], latency: dict[str, tuple], cfg, now: datetime,
           type_drift: set[tuple] = frozenset()) -> list[Decision]:
    """One decision per partition that still has raw files. `type_drift`: the (source, zone, day)
    partitions with a column type change. Pure, so it is easy to test."""
    out = []
    for source, zone, day, files, _total, avg, _compacted, last in partitions:
        if not files:
            continue
        queries, p95 = latency.get(source, (0, None))
        quiet_min = (now - last).total_seconds() / 60
        checks = {
            f"queries {queries}>={cfg.compact_min_queries}": queries >= cfg.compact_min_queries,
            f"p95 {p95 or 0:,.0f}>={cfg.compact_min_p95_ms:,.0f}ms": (p95 or 0) >= cfg.compact_min_p95_ms,
            f"files {files}>={cfg.compact_min_files}": files >= cfg.compact_min_files,
            f"avg {avg / 1024:.1f}<{cfg.compact_max_avg_kb:g}KB": avg / 1024 < cfg.compact_max_avg_kb,
            f"quiet {quiet_min:.0f}>={cfg.compact_quiet_min:g}min": quiet_min >= cfg.compact_quiet_min,
        }
        if (source, zone, day) in type_drift:
            checks["no type drift"] = False
        why = ", ".join(("" if ok else "NOT ") + text for text, ok in checks.items())
        out.append(Decision(source, zone, day, all(checks.values()), why))
    return out


def decide_optimize(delta_partitions: list[tuple], cfg) -> list[Decision]:
    """One decision per Delta partition with more than one file."""
    out = []
    for source, zone, day, files, _total in delta_partitions:
        if files > 1:
            ok = files >= cfg.compact_delta_min_files
            out.append(Decision(source, zone, day, ok,
                                f"{'' if ok else 'NOT '}delta files {files}>={cfg.compact_delta_min_files}"))
    return out
