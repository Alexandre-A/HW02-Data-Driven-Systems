from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from lakehouse.middleware.policy import decide

NOW = datetime(2026, 12, 16, 13, 0, tzinfo=timezone.utc)
DAY = date(2026, 12, 16)


@dataclass
class Cfg:
    compact_min_queries: int = 1
    compact_min_p95_ms: float = 500
    compact_min_files: int = 20
    compact_max_avg_kb: float = 1024
    compact_quiet_min: float = 5


def part(source, files, avg_kb=2, quiet_min=10):
    return (source, "public", DAY, files, files * avg_kb * 1024, avg_kb * 1024, 0, NOW - timedelta(minutes=quiet_min))


def one(p, latency):
    return decide([p], latency, Cfg(), NOW)[0]


def test_compacts_a_slow_used_fragmented_closed_partition():
    assert one(part("news", 500), {"news": (3, 2000)}).compact


def test_each_condition_alone_blocks_compaction():
    assert not one(part("news", 500), {}).compact                              # not used
    assert not one(part("news", 500), {"news": (3, 100)}).compact              # fast enough
    assert not one(part("news", 5), {"news": (3, 2000)}).compact               # few files
    assert not one(part("news", 500, avg_kb=4096), {"news": (3, 2000)}).compact  # files already big
    assert not one(part("news", 500, quiet_min=1), {"news": (3, 2000)}).compact  # still receiving files


def test_fully_compacted_partitions_are_skipped():
    assert decide([part("news", 0)], {"news": (3, 2000)}, Cfg(), NOW) == []


def test_reason_names_what_failed():
    d = one(part("news", 5), {"news": (3, 2000)})
    assert "NOT files 5>=20" in d.why
    assert "NOT queries" not in d.why and "NOT p95" not in d.why


def test_optimizes_a_delta_partition_with_enough_files():
    from lakehouse.middleware.policy import decide_optimize

    cfg = Cfg()
    cfg.compact_delta_min_files = 10
    got = decide_optimize([("news", "public", DAY, 12, 0), ("kpis", "nike", DAY, 3, 0), ("x", "public", DAY, 1, 0)], cfg)
    assert [(d.source, d.compact) for d in got] == [("news", True), ("kpis", False)]   # 1 file: nothing to do


def test_a_partition_with_a_type_change_is_left_raw():
    d = decide([part("news", 500)], {"news": (3, 2000)}, Cfg(), NOW, {("news", "public", DAY)})[0]
    assert not d.compact and "NOT no type drift" in d.why
