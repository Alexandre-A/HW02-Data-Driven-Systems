"""The benchmark report is computed from the CSV alone, so it can be tested without a lake."""
from pathlib import Path

from lakehouse import bench_report as rep


def row(scenario, metric, value, variant="", step="", rep_="", note="", unit="ms"):
    return {"run": "t", "scenario": scenario, "variant": variant, "step": str(step), "rep": str(rep_),
            "metric": metric, "value": str(value), "unit": unit, "note": note}


def sample():
    rows = [row("machine", "cpus", 2, unit=""), row("machine", "ram_mb", 4096, unit="")]
    for n, ms in ((100, 100), (1000, 700), (10000, 9000)):
        for i in range(3):
            rows += [row("small_files", m, ms + i, "raw", n, i) for m in ("count_total_ms", "count_views_ms", "group_by_total_ms")]
        rows += [row("small_files", "view_sql_chars", n * 90, step=n), row("small_files", "upload_files_per_s", 600, step=n)]
    for fmt in ("jsonl", "xlsx"):
        for v, ms in (("s3_range", 3000 if fmt == "xlsx" else 1), ("s3_whole", 4), ("local", 2)):
            rows += [row("formats", "total_ms", ms * 10, f"{fmt}:{v}", 10, i) for i in range(3)]
            rows.append(row("formats", "ms_per_file", ms, f"{fmt}:{v}", 10))
        rows.append(row("formats", "drift_check_ms", 5, fmt, 10))
    for state, ms in (("raw", 2500), ("compacted", 110), ("optimized", 90)):
        rows += [row("raw_vs_delta", f"{q}_total_ms", ms, state, 3000, i) for q in ("count", "group_by") for i in range(3)]
    rows += [row("raw_vs_delta", "delta_files", 6, "compacted", 3000), row("raw_vs_delta", "delta_files", 1, "optimized", 3000),
             row("raw_vs_delta", "break_even_queries", 1.1, "count", 3000)]
    for mode in ("leases", "no_leases"):
        rows += [row("consistency", "query", 20, mode, 1.0 + i, "held_2s", "ok") for i in range(30)]
        rows.append(row("consistency", "final_count_ok", 1, mode))
    rows.append(row("consistency", "query", 20, "no_leases", 2.0, "held_2s", "error[missing]: 404"))
    rows += [row("drift", "decision_ok", 1, "base", 0, note="changes [], registered"),
             row("drift", "bronze_rows_ok", 1, "base", 0), row("drift", "check_ms", 3, "base", 0)]
    return rows


def test_findings_are_computed_from_the_numbers():
    text = "\n".join(rep.findings(sample()))
    assert "89×" in text                       # E1: medians 9001 / 101
    assert "after 1 query." in text            # E3
    assert "750×" in text                      # E2: xlsx range 3000 vs whole 4 ms per file
    assert "0 of 30" in text and "1 of 31" in text   # E4: only the missing-file error counts as bad


def test_markdown_and_charts(tmp_path):
    made = rep.charts(sample(), tmp_path)
    assert {"e1_small_files", "e2_formats", "e3_raw_vs_delta", "e4_consistency"} <= set(made)
    assert all((tmp_path / f"{m}.png").stat().st_size > 1000 for m in made)
    md = rep.markdown(sample(), made, Path("x.csv"))
    assert "## E1" in md and "## E7" in md and "Threats to validity" in md


def test_missing_file_is_told_apart_from_other_errors():
    assert rep.missing_file("error[missing]: HTTP 404")
    assert not rep.missing_file("error[other]: connection reset")
    assert not rep.missing_file("ok")


def test_findings_of_e8_to_e13():
    rows = []
    for v, k in (("raw", 1), ("optimized", 3)):
        for layer, ms_ in (("bronze", 90), ("silver", 180), ("gold", 240)):
            for q in ("count", "group_by"):
                rows += [row("layers", m, ms_ / k, v, f"{layer}:{q}", i) for m in ("total_ms", "views_ms") for i in range(3)]
    rows += [row("layers", "files", 300, unit="files"), row("layers", "rows", 1800, unit="rows")]
    for v, ms_ in (("tenant", 200), ("admin", 300), ("engine", 70)):
        rows += [row("isolation", "connect_ms", ms_, v, "", i) for i in range(3)]
        rows += [row("isolation", "query_ms", 20, v, q, i) for q in ("lake", "federated") for i in range(3)]
    rows += [row("isolation", "probe_held", 1, f"p{i}", note="refused") for i in range(9)]
    rows += [row("isolation", "files", 30, unit="files")]
    for k, v in (("renames", 32), ("right", 23), ("wrong", 2), ("false_alarms", 2), ("negatives", 8)):
        rows.append(row("matching", k, v, "at_threshold"))
    rows += [row("matching", "threshold", 0.5), row("matching", "case", 1, "typo", 0, note="x"),
             row("matching", "precision", 0.9, "sweep", 0.5), row("matching", "recall", 0.7, "sweep", 0.5),
             row("matching", "false_alarms", 2, "sweep", 0.5)]
    for v, base in (("default_threads", 50), ("shared_threads", 50)):
        for n in (1, 4):
            rows += [row("concurrency", "throughput_qps", base * n if v == "shared_threads" else base * n / 2 + 25, v, n),
                     row("concurrency", "errors", 0, v, n), row("concurrency", "query_ms", 20, v, n, 0)]
    rows.append(row("concurrency", "files", 200, unit="files"))
    for n, ms_ in ((30_000, 60), (300_000, 120)):
        for v in ("raw", "optimized"):
            rows += [row("row_scale", m, ms_, v, n, i) for m in ("count_total_ms", "group_by_total_ms") for i in range(3)]
            rows.append(row("row_scale", "count_ms_per_million_rows", ms_ / (n / 1e6), v, n))
    text = "\n".join(rep.findings(rows))
    assert "(+150 ms for silver and gold)" in text and "3.0× faster" in text       # E8: 240 - 90; 240 / 80
    assert "9/9 isolation probes held" in text                                       # E10
    assert "precision 0.92" in text and "recall 0.72" in text                      # E11: 23/25, 23/32
    assert "200 queries/s when the cores are shared out" in text                    # E12
    assert "10× the rows" in text and "2.0× slower" in text                         # E13
    md = rep.markdown(rows, [], Path("x.csv"))
    for section in ("E8 · Layers", "E10 · Isolation", "E11 · Rename matching", "E12 · Concurrent users", "E13 · Row scale"):
        assert section in md
