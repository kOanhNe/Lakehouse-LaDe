"""Warm repetitions, wall time and sampled RSS in a single execution process."""
import gc
import hashlib
import json
import os
import platform
import threading
import time

import pandas as pd
import psutil


def profile(run, **tags):
    """Return materialized result and measurements. RSS is absolute, not net allocation."""
    process = psutil.Process()
    done = threading.Event()
    samples = []

    def sample():
        rss = 0
        for proc in [process, *process.children(recursive=True)]:
            try:
                rss += proc.memory_info().rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
        samples.append(rss / (1024 ** 2))

    def watch():
        while not done.wait(.02):
            sample()

    gc.collect()
    sample()
    monitor = threading.Thread(target=watch, daemon=True)
    monitor.start()
    start = time.perf_counter_ns()
    try:
        data = run()
    finally:
        ms = (time.perf_counter_ns() - start) / 1e6
        done.set()
        monitor.join()
    sample()
    return data, dict(**tags, ms=ms, rss_start_mib=samples[0], peak_rss_mib=max(samples))


def describe(data):
    return dict(median_ms=data.median(), min_ms=data.min(), max_ms=data.max(),
                iqr_ms=data.quantile(.75) - data.quantile(.25))


def report(path, out, records, **metadata):
    rows = pd.DataFrame(records)
    rows.to_csv(out / "timings.csv", index=False)
    groups = rows[rows.rep > 0].groupby(["engine", "task"])
    summary = pd.DataFrame([dict(engine=engine, task=task, n=len(g), **describe(g.ms),
                                 peak_rss_mib=g.peak_rss_mib.max()) for (engine, task), g in groups])
    summary.to_csv(out / "summary.csv", index=False)
    env = dict(os=platform.platform(), python=platform.python_version(), pandas=pd.__version__,
               cpu_logical=os.cpu_count(), memory_bytes=psutil.virtual_memory().total,
               sha256=hashlib.sha256(path.read_bytes()).hexdigest(), source_bytes=path.stat().st_size,
               warmup_rep=0, **metadata)
    (out / "protocol.json").write_text(json.dumps(env, indent=2, default=str), encoding="utf-8")
    print(summary.to_string(index=False))
    return summary
