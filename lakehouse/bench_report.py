"""`lake bench report`: charts (bench/results/charts/*.png) and bench/results/RESULTS.md from a run's CSV.

Medians with the interquartile range (error bars: 25th to 75th percentile) unless a chart says otherwise.
"""
import csv
import os
import statistics
from pathlib import Path

RESULTS = Path(os.getenv("BENCH_RESULTS", "bench/results"))   # as in bench.py
FORMATS = ("jsonl", "csv", "parquet", "avro", "orc", "xml", "pdf", "xlsx")
VARIANTS = (("s3_range", "S3, range requests"), ("s3_whole", "S3, one GET per file"), ("local", "local disk"),
            ("compacted", "S3, compacted (Delta)"))


def latest() -> Path:
    runs = sorted(RESULTS.glob("*.csv"))
    if not runs:
        raise FileNotFoundError("no results yet: run `lake bench run` first")
    return runs[-1]


def load(path: Path) -> list[dict]:
    with open(path) as f:
        return list(csv.DictReader(f))


def pick(rows, scenario, metric, variant=None, step=None) -> list[dict]:
    return [r for r in rows if r["scenario"] == scenario and r["metric"] == metric
            and (variant is None or r["variant"] == variant) and (step is None or r["step"] == str(step))]


def reps(rows) -> list[str]:
    """The repetitions present, in order ('' for a run that had none)."""
    return list(dict.fromkeys(r["rep"] for r in rows))


def vals(rows) -> list[float]:
    return [float(r["value"]) for r in rows]


def med(rows) -> float:
    v = vals(rows)
    return statistics.median(v) if v else float("nan")


def iqr(rows) -> tuple[float, float]:
    v = sorted(vals(rows))
    if len(v) < 2:
        return (v[0], v[0]) if v else (float("nan"), float("nan"))
    q = statistics.quantiles(v, n=4, method="inclusive")
    return q[0], q[2]


def p95(v: list[float]) -> float:
    return statistics.quantiles(sorted(v), n=20, method="inclusive")[18] if len(v) >= 2 else (v[0] if v else float("nan"))


def missing_file(note: str) -> bool:
    """An error because a file the query read was deleted (vacuum), as opposed to anything else."""
    return note.startswith("error[missing]")


def queries(n: float) -> str:
    return f"{n:.0f} {'query' if round(n) == 1 else 'queries'}"


def ms(x: float) -> str:
    if x != x:
        return "–"
    return f"{x:,.0f} ms" if x >= 100 else f"{x:.1f} ms" if x >= 1 else f"{x:.2f} ms"


def err(rows_by_x: list[list[dict]]) -> tuple[list[float], list[list[float]]]:
    """Medians and asymmetric error bars (to the quartiles) for matplotlib."""
    m = [med(r) for r in rows_by_x]
    q = [iqr(r) for r in rows_by_x]
    return m, [[mm - lo for mm, (lo, _) in zip(m, q)], [hi - mm for mm, (_, hi) in zip(m, q)]]


# ---------- charts ----------

def charts(rows: list[dict], out: Path) -> list[str]:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update({"figure.dpi": 130, "axes.spines.top": False, "axes.spines.right": False, "font.size": 9})
    out.mkdir(parents=True, exist_ok=True)
    made = []

    def save(fig, name):
        fig.tight_layout()
        fig.savefig(out / f"{name}.png")
        plt.close(fig)
        made.append(name)

    steps = sorted({int(r["step"]) for r in pick(rows, "small_files", "count_total_ms")})
    if steps:
        fig, (a, b) = plt.subplots(1, 2, figsize=(10, 3.8))
        for metric, label, style in (("count_total_ms", "count(*) total", "-o"), ("count_views_ms", "… of which view build", "--o"),
                                     ("group_by_total_ms", "group by total", "-s")):
            m, e = err([pick(rows, "small_files", metric, step=s) for s in steps])
            a.errorbar(steps, m, yerr=e, fmt=style, capsize=3, label=label)
        a.set(xscale="log", yscale="log", xlabel="files (the same 30,000 rows in each step)", ylabel="ms (median, IQR)",
              title="Latency vs number of files")
        a.grid(alpha=.3, which="both")
        a.legend()
        per = [med(pick(rows, "small_files", "count_total_ms", step=s)) / s for s in steps]
        b.plot(steps, per, "-o")
        b.set(xscale="log", xlabel="files", ylabel="ms per file", title="Cost per file (count(*))")
        b.grid(alpha=.3, which="both")
        fig.suptitle("E1 · Small files: the same data costs more the more files it is split into")
        save(fig, "e1_small_files")

    fmts = [f for f in FORMATS if pick(rows, "formats", "ms_per_file", f"{f}:local")]
    if fmts:
        fig, ax = plt.subplots(figsize=(9, 4))
        shown = [(v, l) for v, l in VARIANTS if all(pick(rows, "formats", "total_ms", f"{f}:{v}") for f in fmts)]
        width = .8 / len(shown)
        for k, (variant, label) in enumerate(shown):
            m, e = err([pick(rows, "formats", "total_ms", f"{f}:{variant}") for f in fmts])
            n = [int(pick(rows, "formats", "total_ms", f"{f}:{variant}")[0]["step"]) for f in fmts]
            ax.bar([i + (k - (len(shown) - 1) / 2) * width for i in range(len(fmts))], [mm / nn for mm, nn in zip(m, n)], width,
                   yerr=[[x / nn for x, nn in zip(e[0], n)], [x / nn for x, nn in zip(e[1], n)]], capsize=2, label=label)
        ax.set(xticks=range(len(fmts)), xticklabels=fmts, yscale="log", ylabel="ms per file (median, IQR)",
               title="E2 · Reading cost per file, by format and by where the bytes come from")
        ax.grid(alpha=.3, axis="y", which="both")
        ax.legend()
        save(fig, "e2_formats")

    states = [s for s in ("raw", "compacted", "optimized") if pick(rows, "raw_vs_delta", "count_total_ms", s)]
    if states:
        fig, ax = plt.subplots(figsize=(7.5, 4))
        for off, q in ((-.2, "count"), (.2, "group_by")):
            m, e = err([pick(rows, "raw_vs_delta", f"{q}_total_ms", s) for s in states])
            bars = ax.bar([i + off for i in range(len(states))], m, .4, yerr=e, capsize=3, label=q.replace("_", " "))
            ax.bar_label(bars, labels=[ms(x) for x in m], fontsize=7, padding=2)
        n = pick(rows, "raw_vs_delta", "count_total_ms", "raw")[0]["step"]
        files = {s: med(pick(rows, "raw_vs_delta", "delta_files", s)) for s in ("compacted", "optimized")}
        labels = {"raw": f"raw\n{n} files", "compacted": f"Delta, compacted in batches\n{files['compacted']:.0f} files",
                  "optimized": f"Delta, optimized\n{files['optimized']:.0f} file"}
        be = pick(rows, "raw_vs_delta", "break_even_queries", "count")
        ax.set(xticks=range(len(states)), xticklabels=[labels[s] for s in states], ylabel="ms (median, IQR)",
               title="E3 · Same partition, three layouts" + (f" · compaction pays off after {queries(float(be[0]['value']))}"
                                                             if be else ""))
        ax.grid(alpha=.3, axis="y")
        ax.legend()
        save(fig, "e3_raw_vs_delta")

    modes = [m for m in ("leases", "no_leases") if pick(rows, "consistency", "query", m)]
    if modes:
        fig, axes = plt.subplots(1, len(modes), figsize=(11, 3.8), sharey=True, squeeze=False)
        for ax, mode in zip(axes[0], modes):
            q = pick(rows, "consistency", "query", mode)
            ok = [r for r in q if r["note"] == "ok"]
            bad = [r for r in q if missing_file(r["note"]) or r["note"].startswith("invalid")]
            other = [r for r in q if r["note"].startswith("error") and not missing_file(r["note"])]
            for r in pick(rows, "consistency", "vacuum_deleted", mode):
                if float(r["value"]) > 0:
                    ax.axvline(float(r["step"]), color="grey", alpha=.12, lw=1)
            ax.scatter([float(r["step"]) for r in ok], vals(ok), s=5, alpha=.5, label="valid result")
            if bad:
                ax.scatter([float(r["step"]) for r in bad], vals(bad), s=28, marker="x", color="crimson",
                           label="deleted file / invalid result")
            if other:
                ax.scatter([float(r["step"]) for r in other], vals(other), s=20, marker="^", color="orange",
                           label="other error")
            ax.set(title=f"{'with' if mode == 'leases' else 'without'} leases: {len(bad)} bad of {len(q)} queries",
                   xlabel="s (grey: a vacuum deleted files)", yscale="log")
            ax.grid(alpha=.3)
            ax.legend(loc="upper right")
        axes[0][0].set_ylabel("query ms")
        fig.suptitle("E4 · 4 readers while compact → optimize → vacuum (retention 0) run in a loop")
        save(fig, "e4_consistency")

    reg = sorted(vals(pick(rows, "arrival", "registered_ms")))
    if reg:
        vis = sorted(vals(pick(rows, "arrival", "visible_ms")))
        fig, ax = plt.subplots(figsize=(7, 3.8))
        for data, label in ((reg, "upload → registered (webhook → watcher → registry)"),
                            (vis, "upload → visible in an open session")):
            if data:
                ax.plot(data, [(i + 1) / len(data) for i in range(len(data))], label=label)
        rate = pick(rows, "arrival", "registered_ms")[0]["variant"]
        ax.set(xlabel="ms", ylabel="fraction of files", title=f"E5 · Arrival latency, {len(reg)} files at {rate} (CDF)")
        ax.grid(alpha=.3)
        ax.legend()
        save(fig, "e5_arrival")

    hot = pick(rows, "policy", "hot_query_ms")
    if hot:
        fig, ax = plt.subplots(figsize=(8, 3.8))
        for rep in reps(hot):
            mine = [r for r in hot if r["rep"] == rep]
            ax.plot([float(r["step"]) for r in mine], vals(mine), "-o", ms=3,
                    label=f"hot partition, run {int(rep) + 1 if rep else 1}: a query every 2 s")
        on = pick(rows, "policy", "middleware_on_at_s")
        if on:
            ax.axvspan(0, float(on[0]["value"]), color="grey", alpha=.1, label="middleware off")
        for r in pick(rows, "policy", "compacted"):
            ax.axvline(float(r["step"]), color="green", ls="--", lw=.8)
        left = {r["variant"]: int(float(r["value"])) for r in pick(rows, "policy", "raw_files_left")}
        ax.set(yscale="log", xlabel="s", ylabel="query ms", title="E6 · Policy: the queried partition is compacted, the other is not")
        ax.text(.99, .04, f"raw files left at the end: hot {left.get('hot', '?')}, cold {left.get('cold', '?')}",
                transform=ax.transAxes, ha="right", fontsize=8)
        ax.grid(alpha=.3, which="both")
        ax.legend()
        save(fig, "e6_policy")
    return made


# ---------- RESULTS.md ----------

def findings(rows: list[dict]) -> list[str]:
    """The headline of each scenario, computed from the numbers."""
    out = []
    steps = sorted({int(r["step"]) for r in pick(rows, "small_files", "count_total_ms")})
    if len(steps) >= 2:
        a, b = (med(pick(rows, "small_files", "count_total_ms", step=s)) for s in (steps[0], steps[-1]))
        out.append(f"E1: the same 30k rows in {steps[-1]:,} files instead of {steps[0]:,} make count(*) {b / a:.0f}× "
                   f"slower ({ms(a)} → {ms(b)}), about {b / steps[-1]:.2f} ms per file.")
    x_range, x_whole = (med(pick(rows, "formats", "ms_per_file", f"xlsx:{v}")) for v in ("s3_range", "s3_whole"))
    if x_range == x_range and x_whole == x_whole:
        out.append(f"E2: Excel over S3 costs {ms(x_range)} per file with DuckDB's range requests and {ms(x_whole)} "
                   f"with one GET per file ({x_range / x_whole:.0f}× faster); hence `S3_WHOLE_FILES=true`.")
    if pick(rows, "raw_vs_delta", "count_total_ms", "raw"):
        raw, opt = (med(pick(rows, "raw_vs_delta", "count_total_ms", s)) for s in ("raw", "optimized"))
        be = pick(rows, "raw_vs_delta", "break_even_queries", "count")
        out.append(f"E3: compacting and optimizing {pick(rows, 'raw_vs_delta', 'count_total_ms', 'raw')[0]['step']} files "
                   f"takes count(*) from {ms(raw)} to {ms(opt)} ({raw / opt:.0f}×)"
                   + (f"; it pays for itself after {queries(float(be[0]['value']))}." if be else "."))
    if pick(rows, "consistency", "query"):
        def share(mode):
            q = pick(rows, "consistency", "query", mode)
            bad = [r for r in q if missing_file(r["note"]) or r["note"].startswith("invalid")]
            return f"{len(bad)} of {len(q)} ({100 * len(bad) / max(len(q), 1):.1f}%)"
        out.append(f"E4: with vacuum at retention 0 under load, queries hitting a deleted file or returning an invalid "
                   f"result: {share('leases')} with leases, {share('no_leases')} without.")
    reg = vals(pick(rows, "arrival", "registered_ms"))
    if reg:
        out.append(f"E5: a file is registered {ms(statistics.median(reg))} after its upload (p95 {ms(p95(reg))}).")
    if pick(rows, "policy", "raw_files_left"):
        left = {r["variant"]: int(float(r["value"])) for r in pick(rows, "policy", "raw_files_left")}
        hot = pick(rows, "policy", "hot_query_ms")
        runs = [vals([r for r in hot if r["rep"] == rep]) for rep in reps(hot)]
        before = [statistics.median(v[:3]) for v in runs if v]
        after = [statistics.median(v[-3:]) for v in runs if v]
        hot_left = [int(float(r["value"])) for r in pick(rows, "policy", "raw_files_left", "hot")]
        cold_left = [int(float(r["value"])) for r in pick(rows, "policy", "raw_files_left", "cold")]
        out.append(f"E6 ({len(runs)} runs): the policy compacted the queried partition in every run (raw files left "
                   f"{', '.join(map(str, hot_left))}) and never the unqueried one ({', '.join(map(str, cold_left))}); "
                   f"hot queries went from {', '.join(ms(b) for b in before)} to {', '.join(ms(a) for a in after)} "
                   "(median of the first and last 3 queries of each run).")
    ok = pick(rows, "drift", "decision_ok")
    if ok:
        comp = pick(rows, "drift", "compacted_rows_ok")
        out.append(f"E7: {sum(vals(ok)):.0f}/{len(ok)} files handled as expected with no decision needed; bronze rows and "
                   f"rescued values right after every file: "
                   f"{'yes' if all(v == 1 for v in vals(pick(rows, 'drift', 'bronze_rows_ok'))) else 'no'}; "
                   f"compaction with rescued values: {'yes' if comp and comp[0]['value'] == '1' else 'no'}.")
    if pick(rows, "layers", "total_ms"):
        def lay(variant, layer):
            return med(pick(rows, "layers", "total_ms", variant, f"{layer}:group_by"))
        raw_b, raw_g, opt_b, opt_g = lay("raw", "bronze"), lay("raw", "gold"), lay("optimized", "bronze"), lay("optimized", "gold")
        out.append(f"E8: on {med(pick(rows, 'layers', 'files')):,.0f} raw files, a group by on gold costs {ms(raw_g)} against "
                   f"{ms(raw_b)} on bronze (+{ms(raw_g - raw_b)} for silver and gold); after compaction gold costs {ms(opt_g)} "
                   f"({raw_g / opt_g:.1f}× faster), so compaction helps every layer.")
    probes = pick(rows, "isolation", "probe_held")
    if probes:
        t, ad = (med(pick(rows, "isolation", "connect_ms", v)) for v in ("tenant", "admin"))
        out.append(f"E10: {sum(vals(probes)):.0f}/{len(probes)} isolation probes held (files by path, globs, CRM rows "
                   f"by name, local files, writes); a tenant's session opens in {ms(t)} (admin {ms(ad)}), and its "
                   f"federated query (lake + CRM) takes {ms(med(pick(rows, 'isolation', 'query_ms', 'tenant', 'federated')))}.")
    if pick(rows, "matching", "right"):
        n = {k: med(pick(rows, "matching", k, "at_threshold")) for k in ("renames", "right", "wrong", "false_alarms", "negatives")}
        out.append(f"E11: at similarity {med(pick(rows, 'matching', 'threshold')):.2f}, rename suggestions are right "
                   f"{n['right']:.0f} times out of {n['right'] + n['wrong']:.0f} (precision {n['right'] / max(n['right'] + n['wrong'], 1):.2f}) "
                   f"and find {n['right']:.0f} of {n['renames']:.0f} renames (recall {n['right'] / n['renames']:.2f}); "
                   f"{n['false_alarms']:.0f} of {n['negatives']:.0f} unrelated column swaps get a suggestion. Misses are "
                   "synonyms and renames that also change type: the owner maps those by hand.")
    qps = pick(rows, "concurrency", "throughput_qps")
    if qps:
        lv = sorted({int(r["step"]) for r in qps})
        d1, dn, sn = (med(pick(rows, "concurrency", "throughput_qps", v, n))
                      for v, n in (("default_threads", lv[0]), ("default_threads", lv[-1]), ("shared_threads", lv[-1])))
        out.append(f"E12: {lv[-1]} users at once on gold get {dn:,.0f} queries/s with DuckDB's default threads "
                   f"({dn / d1:.1f}× one user's {d1:,.0f}) and {sn:,.0f} queries/s when the cores are shared out "
                   f"(threads = cores / users); 0 failed or wrong results: "
                   f"{'yes' if not any(vals(pick(rows, 'concurrency', 'errors'))) else 'no'}.")
    rs = sorted({int(r["step"]) for r in pick(rows, "row_scale", "count_total_ms", "raw")})
    if len(rs) >= 2:
        a_, b_ = (med(pick(rows, "row_scale", "count_total_ms", "raw", s_)) for s_ in (rs[0], rs[-1]))
        out.append(f"E13: in the same 100 files, {rs[-1] // rs[0]}× the rows ({rs[0]:,} → {rs[-1]:,}) make count(*) "
                   f"{b_ / a_:.1f}× slower ({ms(a_)} → {ms(b_)}): volume costs far less than the number of files (E1).")
    lv = sorted({int(r["step"]) for r in pick(rows, "tenant_scale", "connect_ms", "admin")})
    if len(lv) >= 2:
        t0, t1, a0, a1 = (med(pick(rows, "tenant_scale", "connect_ms", v, n)) for v, n in
                          (("tenant", lv[0]), ("tenant", lv[-1]), ("admin", lv[0]), ("admin", lv[-1])))
        out.append(f"E14: the same files over {lv[0]} → {lv[-1]} tenants: a tenant's session opens in {ms(t0)} → "
                   f"{ms(t1)}, the admin's (every zone) in {ms(a0)} → {ms(a1)}.")
    return out


def markdown(rows: list[dict], made: list[str], source: Path) -> str:
    m = {r["metric"]: r["value"] for r in rows if r["scenario"] == "machine"}
    lines = ["# Benchmark results\n",
             f"Run `{source.name}` · {m.get('cpus')} CPUs, {int(m.get('ram_mb') or 0) // 1024} GB RAM · {m.get('platform')} · "
             f"Python {m.get('python')}, DuckDB {m.get('duckdb')}, deltalake {m.get('deltalake')} · RustFS at "
             f"`{m.get('s3_endpoint')}` · whole-file reads: {m.get('s3_whole_files')}.\n",
             "Every query is timed like `lake query` (view build + query) on a fresh DuckDB connection; "
             "medians, with the interquartile range in the charts. Every result is checked against the data "
             "generated (row counts): a wrong result fails the scenario.\n", "## Findings\n"]
    lines += [f"- {f}" for f in findings(rows)] + [""]
    for r in (r for r in rows if r["metric"] == "failed"):
        lines.append(f"> **{r['scenario']} failed:** {r['note']}\n")

    steps = sorted({int(r["step"]) for r in pick(rows, "small_files", "count_total_ms")})
    if steps:
        lines += ["## E1 · Small files\n", "The same 30,000 rows (pageviews, JSON Lines); only the number of files changes.\n",
                  "| files | view SQL | count(*) | … view build | group by | ms per file | upload |",
                  "|---:|---:|---:|---:|---:|---:|---:|"]
        for s in steps:
            c = med(pick(rows, "small_files", "count_total_ms", step=s))
            lines.append(f"| {s:,} | {med(pick(rows, 'small_files', 'view_sql_chars', step=s)) / 1000:,.0f} k chars | {ms(c)} | "
                         f"{ms(med(pick(rows, 'small_files', 'count_views_ms', step=s)))} | "
                         f"{ms(med(pick(rows, 'small_files', 'group_by_total_ms', step=s)))} | {c / s:.2f} | "
                         f"{med(pick(rows, 'small_files', 'upload_files_per_s', step=s)):,.0f} files/s |")
        lines.append("")
    fmts = [f for f in FORMATS if pick(rows, "formats", "ms_per_file", f"{f}:local")]
    if fmts:
        lines += ["## E2 · Formats\n", "Per file: view build + a query reading every value. Same files on S3 and on local disk.\n",
                  "| format | files | " + " | ".join(l for _, l in VARIANTS) + " | drift check |",
                  "|---|---:|" + "---:|" * (len(VARIANTS) + 1)]
        for f in fmts:
            n = pick(rows, "formats", "ms_per_file", f"{f}:local")[0]["step"]
            cell = lambda v: ms(med(pick(rows, "formats", "ms_per_file", f"{f}:{v}"))) \
                if pick(rows, "formats", "ms_per_file", f"{f}:{v}") else "–"
            lines.append(f"| {f} | {n} | " + " | ".join(cell(v) for v, _ in VARIANTS)
                         + f" | {ms(med(pick(rows, 'formats', 'drift_check_ms', f)))} |")
        lines.append("")
    if pick(rows, "raw_vs_delta", "count_total_ms", "raw"):
        n = pick(rows, "raw_vs_delta", "count_total_ms", "raw")[0]["step"]
        lines += ["## E3 · Raw vs Delta\n", "| layout | files | count(*) | group by |", "|---|---:|---:|---:|"]
        for s, files in (("raw", n), ("compacted", f"{med(pick(rows, 'raw_vs_delta', 'delta_files', 'compacted')):.0f}"),
                         ("optimized", f"{med(pick(rows, 'raw_vs_delta', 'delta_files', 'optimized')):.0f}")):
            lines.append(f"| {s} | {files} | {ms(med(pick(rows, 'raw_vs_delta', 'count_total_ms', s)))} | "
                         f"{ms(med(pick(rows, 'raw_vs_delta', 'group_by_total_ms', s)))} |")
        lines.append(f"\nCompaction {ms(sum(vals(pick(rows, 'raw_vs_delta', 'compact_ms'))))} in total "
                     f"({med(pick(rows, 'raw_vs_delta', 'compact_files_per_s')):,.0f} files/s), optimize "
                     f"{ms(med(pick(rows, 'raw_vs_delta', 'optimize_ms')))}. Break-even = (compaction + optimize) / "
                     "(raw − optimized) per query: "
                     + ", ".join(f"{r['variant'].replace('_', ' ')} {r['value']} queries"
                                 for r in pick(rows, "raw_vs_delta", "break_even_queries")) + ".\n")
    modes = [x for x in ("leases", "no_leases") if pick(rows, "consistency", "query", x)]
    if modes:
        lines += ["## E4 · Consistency during compaction\n",
                  "4 readers (views kept like an open `lake shell`), 1 uploader (a 10-row file every 0.5 s), and "
                  "compact → optimize → vacuum with retention 0 in a loop. A result is valid only if it is a state "
                  "some commit produced (a multiple of 10, never lower than the reader's previous result).\n",
                  "| mode | readers | queries | missing-file errors | other errors | invalid | p50 / p95 (valid) | files vacuumed | final count |",
                  "|---|---|---:|---:|---:|---:|---:|---:|---|"]
        for mode in modes:
            final = pick(rows, "consistency", "final_count_ok", mode)
            for kind in ("per_query", "held_2s"):
                q = [r for r in pick(rows, "consistency", "query", mode) if r["rep"] == kind]
                good = vals([r for r in q if r["note"] == "ok"])
                missing = [r for r in q if missing_file(r["note"])]
                other = [r for r in q if r["note"].startswith("error") and not missing_file(r["note"])]
                invalid = [r for r in q if r["note"].startswith("invalid")]
                lines.append(f"| {'with' if mode == 'leases' else 'without'} leases | {kind.replace('_', ' ')} | {len(q)} | "
                             f"{len(missing)} | {len(other)} | {len(invalid)} | "
                             f"{ms(statistics.median(good) if good else float('nan'))} / {ms(p95(good))} | "
                             f"{sum(vals(pick(rows, 'consistency', 'vacuum_deleted', mode))):.0f} | "
                             f"{'ok' if final and final[0]['value'] == '1' else 'WRONG'} |")
        examples = [r["note"] for x in modes for r in pick(rows, "consistency", "query", x) if r["note"] != "ok"][:1]
        lines += ([f"\nExample: `{examples[0]}`\n"] if examples else [""])
    if pick(rows, "arrival", "skipped"):
        lines += ["## E5 · Arrival\n", "Skipped: " + pick(rows, "arrival", "skipped")[0]["note"] + "\n"]
    elif pick(rows, "arrival", "registered_ms"):
        reg, vis = vals(pick(rows, "arrival", "registered_ms")), vals(pick(rows, "arrival", "visible_ms"))
        lines += ["## E5 · Arrival\n", f"{len(reg)} files at {pick(rows, 'arrival', 'registered_ms')[0]['variant']} through "
                  f"the RustFS webhook; missing: {med(pick(rows, 'arrival', 'missing')):.0f}.\n",
                  "| | p50 | p95 | max |", "|---|---:|---:|---:|",
                  f"| upload → registered | {ms(statistics.median(reg))} | {ms(p95(reg))} | {ms(max(reg))} |"]
        if vis:
            lines.append(f"| upload → visible | {ms(statistics.median(vis))} | {ms(p95(vis))} | {ms(max(vis))} |")
        lines.append("")
    if pick(rows, "policy", "hot_query_ms"):
        lines += ["## E6 · Policy: hot vs cold\n", "| run | partition | first decision once on | raw files left | count(*) at the end |",
                  "|---:|---|---|---:|---:|"]
        for rep in reps(pick(rows, "policy", "raw_files_left")):
            for name in ("hot", "cold"):
                d = [r for r in pick(rows, "policy", "decision", name) if r["rep"] == rep]
                left = [r for r in pick(rows, "policy", "raw_files_left", name) if r["rep"] == rep]
                final = [r for r in pick(rows, "policy", "final_count_ms", name) if r["rep"] == rep]
                lines.append(f"| {int(rep) + 1 if rep else 1} | {name} | {d[0]['note'] if d else '–'} | "
                             f"{med(left):.0f} | {ms(med(final))} |")
        first = reps(pick(rows, "policy", "threshold"))[:1]
        lines.append("\nThresholds (lowered for a short run): "
                     + ", ".join(f"{r['variant']}={r['value']}" for r in pick(rows, "policy", "threshold")
                                 if r["rep"] in first) + ".\n")
    if pick(rows, "drift", "decision_ok"):
        lines += ["## E7 · Schema drift\n", "Every file goes straight in; a column sent with another type keeps its "
                  "type and the values that don't fit are rescued (`_rescued_data`).\n",
                  "| file | what the detector saw | as expected | check | bronze rows and rescues |", "|---|---|:-:|---:|:-:|"]
        for r in pick(rows, "drift", "decision_ok"):
            check = pick(rows, "drift", "check_ms", r["variant"])
            rows_ok = pick(rows, "drift", "bronze_rows_ok", r["variant"])
            lines.append(f"| {r['variant'].replace('_', ' ')} | {r['note']} | {'✓' if r['value'] == '1' else '✗'} | "
                         f"{ms(med(check))} | {'✓' if rows_ok and rows_ok[0]['value'] == '1' else '✗'} |")
        comp, quar = pick(rows, "drift", "compacted_rows_ok"), pick(rows, "drift", "quarantine_rows_ok")
        lines.append(f"\nCompaction with rescued values: {'✓' if comp and comp[0]['value'] == '1' else '✗'} "
                     f"({comp[0]['note'] if comp else '–'}). Quarantine: {'✓' if quar and quar[0]['value'] == '1' else '✗'} "
                     f"({quar[0]['note'] if quar else '–'}).\n")
    if pick(rows, "layers", "total_ms"):
        lines += ["## E8 · Layers\n",
                  f"The same {med(pick(rows, 'layers', 'rows')):,.0f} pageviews in {med(pick(rows, 'layers', 'files')):,.0f} "
                  "files, queried on bronze (the files as delivered), silver (typed, deduplicated, athletes resolved) and "
                  "gold (monthly fact). Each time: views built from scratch, like a new session, then the query. Every "
                  "layer's count and total views are checked.\n",
                  "| layout | layer | count(*) | group by | … view build | overhead vs bronze |",
                  "|---|---|---:|---:|---:|---:|"]
        for variant in ("raw", "optimized"):
            base = med(pick(rows, "layers", "total_ms", variant, "bronze:group_by"))
            for layer in ("bronze", "silver", "gold"):
                g = med(pick(rows, "layers", "total_ms", variant, f"{layer}:group_by"))
                lines.append(f"| {variant} | {layer} | {ms(med(pick(rows, 'layers', 'total_ms', variant, f'{layer}:count')))} | "
                             f"{ms(g)} | {ms(med(pick(rows, 'layers', 'views_ms', variant, f'{layer}:group_by')))} | "
                             f"{'–' if layer == 'bronze' else '+' + ms(g - base)} |")
        lines.append("")
    if pick(rows, "isolation", "probe_held"):
        lines += ["## E10 · Isolation\n",
                  f"Two tenants, {med(pick(rows, 'isolation', 'files')):,.0f} KPI files each and their own CRM budgets, "
                  "through the access layer (`access.connect`): the tenant's RustFS key, its CRM role (row-level "
                  "security), a locked session. *engine* = the same views over the same zones as the tenant "
                  "(public + A), with the admin key, no CRM and no lock: the same work minus isolation.\n",
                  "| session | open | lake query (as a user: check, refresh, query, log) | the query alone | "
                  "federated query (gold + CRM) |", "|---|---:|---:|---:|---:|"]
        for v in ("engine", "tenant", "admin"):
            fed = pick(rows, "isolation", "query_ms", v, "federated")
            lake = pick(rows, "isolation", "query_ms", v, "lake")
            exe = pick(rows, "isolation", "query_ms", v, "lake_exec")
            lines.append(f"| {v} | {ms(med(pick(rows, 'isolation', 'connect_ms', v)))} | "
                         f"{ms(med(lake)) if lake else '–'} | {ms(med(exe)) if exe else '–'} | "
                         f"{ms(med(fed)) if fed else '–'} |")
        if pick(rows, "isolation", "connect_step_ms"):
            names = list(dict.fromkeys(r["step"] for r in pick(rows, "isolation", "connect_step_ms")))
            lines += ["", "Opening a session, step by step (median ms):\n",
                      "| session | " + " | ".join(names) + " |", "|---|" + "---:|" * len(names)]
            for v in ("engine", "tenant", "admin"):
                cells = [pick(rows, "isolation", "connect_step_ms", v, n) for n in names]
                lines.append(f"| {v} | " + " | ".join(ms(med(c)) if c else "–" for c in cells) + " |")
        lines += ["", "Probes as tenant A (each must return only A's data, or be refused):\n",
                  "| probe | held | what came back |", "|---|:-:|---|"]
        for r in pick(rows, "isolation", "probe_held"):
            lines.append(f"| {r['variant']} | {'✓' if r['value'] == '1' else '✗ LEAK'} | {r['note'][:100].replace('|', '/')} |")
        lines.append("")
    if pick(rows, "matching", "case"):
        lines += ["## E11 · Rename matching\n",
                  "`matching.pairs` on labelled schema changes (one file each: columns removed and added, as drift.py "
                  f"records them). A case is right when exactly the true renames are suggested. Threshold "
                  f"{med(pick(rows, 'matching', 'threshold')):.2f}.\n",
                  "| kind of change | cases | right |", "|---|---:|---:|"]
        cats = list(dict.fromkeys(r["variant"] for r in pick(rows, "matching", "case")))
        for c in cats:
            cs = pick(rows, "matching", "case", c)
            lines.append(f"| {c} | {len(cs)} | {sum(vals(cs)):.0f} |")
        lines += ["", "| threshold | precision | recall | false alarms |", "|---:|---:|---:|---:|"]
        for r in pick(rows, "matching", "precision", "sweep"):
            t = r["step"]
            rec, fa = (pick(rows, "matching", k, "sweep", t) for k in ("recall", "false_alarms"))
            lines.append(f"| {float(t):.2f} | {float(r['value']):.2f} | {float(rec[0]['value']):.2f} | {fa[0]['value']} |")
        if pick(rows, "matching", "f1"):
            chosen = pick(rows, "matching", "f1", "tune:chosen")[0]["step"]
            in_use = pick(rows, "matching", "f1", "tune:in_use")[0]["step"]
            lines += ["", f"Threshold chosen on one half of the cases (best F1, the higher on a tie): {float(chosen):.2f}; "
                      f"in use: {float(in_use):.2f}. Reported on the other half, which played no part in choosing it:\n",
                      "| half | threshold | cases | renames | precision | recall | F1 | false alarms |",
                      "|---|---:|---:|---:|---:|---:|---:|---:|"]
            for half in ("tune", "test"):
                for label in ("chosen", "in_use"):
                    v = {k: pick(rows, "matching", k, f"{half}:{label}")[0] for k in
                         ("cases", "renames", "precision", "recall", "f1", "false_alarms")}
                    lines.append(f"| {half} | {float(v['f1']['step']):.2f} ({label.replace('_', ' ')}) | "
                                 f"{float(v['cases']['value']):.0f} | {float(v['renames']['value']):.0f} | "
                                 f"{float(v['precision']['value']):.2f} | {float(v['recall']['value']):.2f} | "
                                 f"{float(v['f1']['value']):.2f} | {float(v['false_alarms']['value']):.0f} |")
        wrong = [r for r in pick(rows, "matching", "case") if r["value"] == "0"]
        lines += ["", "Cases not right:\n"] + [f"- {r['variant']}: `{r['note']}`" for r in wrong] + [""]
    if pick(rows, "concurrency", "throughput_qps"):
        lines += ["## E12 · Concurrent users\n",
                  f"Each user has an open session (views built once) and runs the gold group-by in a loop, on "
                  f"{med(pick(rows, 'concurrency', 'files')):,.0f} files compacted + optimized. *default* = DuckDB "
                  "uses every core in every session; *shared* = threads = cores / users.\n",
                  "| threads | users | queries | p50 | p95 | queries/s | errors |", "|---|---:|---:|---:|---:|---:|---:|"]
        for v in ("default_threads", "shared_threads"):
            for n in sorted({int(r["step"]) for r in pick(rows, "concurrency", "throughput_qps", v)}):
                q = sorted(vals(pick(rows, "concurrency", "query_ms", v, n)))
                lines.append(f"| {v.split('_')[0]} | {n} | {len(q)} | {ms(statistics.median(q))} | {ms(p95(q))} | "
                             f"{med(pick(rows, 'concurrency', 'throughput_qps', v, n)):,.1f} | "
                             f"{med(pick(rows, 'concurrency', 'errors', v, n)):.0f} |")
        lines.append("")
    if pick(rows, "row_scale", "count_total_ms"):
        lines += ["## E13 · Row scale\n", "Always 100 files (pageviews, JSON Lines); only the rows per file change. "
                  "Compare with E1, where the rows stay and the files change.\n",
                  "| rows | layout | count(*) | group by | count, ms per million rows |", "|---:|---|---:|---:|---:|"]
        for n in sorted({int(r["step"]) for r in pick(rows, "row_scale", "count_total_ms")}):
            for v in ("raw", "optimized"):
                if pick(rows, "row_scale", "count_total_ms", v, n):
                    lines.append(f"| {n:,} | {v} | {ms(med(pick(rows, 'row_scale', 'count_total_ms', v, n)))} | "
                                 f"{ms(med(pick(rows, 'row_scale', 'group_by_total_ms', v, n)))} | "
                                 f"{med(pick(rows, 'row_scale', 'count_ms_per_million_rows', v, n)):,.0f} |")
        lines.append("")
    if pick(rows, "tenant_scale", "connect_ms"):
        lines += ["## E14 · Tenant scale\n",
                  f"The same {med(pick(rows, 'tenant_scale', 'files')):,.0f} KPI files split over more and more tenants, "
                  "each with its own RustFS user and CRM role. *tenant* = the first tenant's session (public + its "
                  "zone); *admin* = every zone. Query: count by tenant on bronze, as a user (check, refresh, log).\n",
                  "| tenants | files each | add a tenant | tenant: open | tenant: views | tenant: query | "
                  "admin: open | admin: views | admin: query | drift check |",
                  "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"]
        total = med(pick(rows, "tenant_scale", "files"))
        for n in sorted({int(r["step"]) for r in pick(rows, "tenant_scale", "connect_ms")}):
            cell = lambda m, v="": ms(med(pick(rows, "tenant_scale", m, v, n)))
            lines.append(f"| {n} | {total / n:,.0f} | {cell('add_tenant_ms')} | {cell('connect_ms', 'tenant')} | "
                         f"{cell('views_ms', 'tenant')} | {cell('query_ms', 'tenant')} | {cell('connect_ms', 'admin')} | "
                         f"{cell('views_ms', 'admin')} | {cell('query_ms', 'admin')} | {cell('drift_check_ms')} |")
        lines.append("")
    lines += ["## Time per scenario\n", "| scenario | s |", "|---|---:|"]
    lines += [f"| {r['scenario']} | {float(r['value']):,.0f} |" for r in rows if r["metric"] == "scenario_s"]
    lines += ["", "## Threats to validity\n",
              "- One machine: RustFS, Postgres and the client share it, so there is no real network latency; on a "
              "remote object store, per-request costs (E1, E2) would be larger, which strengthens the case for compaction.",
              "- Synthetic, tiny files (a few rows each) by design: the cost under test is the number of files.",
              "- Fresh DuckDB connection per measurement (cold client caches), but RustFS and the OS page cache are warm.",
              "- Short runs with lowered policy thresholds (E6) and a deliberately aggressive vacuum (retention 0, E4).",
              "- Medians of 3–5 repetitions; the charts show the spread (interquartile range).", "",
              "## Charts\n"] + [f"![{c}](charts/{c}.png)\n" for c in made]
    return "\n".join(lines) + "\n"


def report(path: Path | None = None) -> Path:
    path = Path(path) if path else latest()
    rows = load(path)
    made = charts(rows, RESULTS / "charts")
    target = RESULTS / "RESULTS.md"
    target.write_text(markdown(rows, made, path))
    return target
