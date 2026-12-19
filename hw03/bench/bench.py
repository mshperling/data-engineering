"""Профилирование: время (wall) и пик памяти (сумма RSS всего дерева процессов), N запусков.
Пример: python bench/bench.py 3"""
import json
import os
import statistics as st
import subprocess
import sys
import time

import psutil

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
N = int(sys.argv[1]) if len(sys.argv) > 1 else 3
MR = [sys.executable, "mr/run_skills.py", "--no-upload"]
CASES = [
    ("MR v1 baseline, k=1,2,3", MR + ["--version", "v1", "--ks", "1,2,3", "--workers", "2"]),
    ("MR v2 optimized, k=1,2,3", MR + ["--version", "v2", "--ks", "1,2,3", "--workers", "2"]),
    ("MR v2, k=1", MR + ["--version", "v2", "--ks", "1", "--workers", "2"]),
    ("MR v2, k=2", MR + ["--version", "v2", "--ks", "2", "--workers", "2"]),
    ("MR v2, k=3", MR + ["--version", "v2", "--ks", "3", "--workers", "2"]),
    ("MR v2, k=1,2,3, workers=1", MR + ["--version", "v2", "--ks", "1,2,3", "--workers", "1"]),
    ("DuckDB SQL, k=1,2,3", [sys.executable, "sql/run_duckdb.py"]),
]


def measure(cmd):
    t0 = time.perf_counter()
    p = psutil.Popen(cmd, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    peak = 0
    while p.poll() is None:
        try:
            procs = [p] + p.children(recursive=True)
            rss = sum(x.memory_info().rss for x in procs if x.is_running())
            peak = max(peak, rss)
        except psutil.Error:
            pass
        time.sleep(0.05)
    wall = time.perf_counter() - t0
    if p.returncode != 0:
        raise SystemExit(f"failed: {cmd}")
    return wall, peak / 2**20


res = []
for name, cmd in CASES:
    runs = [measure(cmd) for _ in range(N)]
    w = [r[0] for r in runs]
    m = [r[1] for r in runs]
    row = dict(case=name, runs=[[round(a, 2), round(b, 1)] for a, b in runs],
               wall_mean=round(st.mean(w), 2), wall_std=round(st.stdev(w), 2) if N > 1 else 0,
               peak_mb_mean=round(st.mean(m), 1), peak_mb_max=round(max(m), 1))
    res.append(row)
    print(f"{name:32s} wall {row['wall_mean']:6.2f} ± {row['wall_std']:4.2f} s   "
          f"peak RSS {row['peak_mb_mean']:7.1f} MiB (max {row['peak_mb_max']:.1f})   runs={row['runs']}", flush=True)
json.dump(res, open(os.path.join(ROOT, "results", "bench.json"), "w"), ensure_ascii=False, indent=1)
