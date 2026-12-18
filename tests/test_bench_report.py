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
