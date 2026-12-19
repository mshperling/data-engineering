"""Запуск MapReduce: навыки / пары / тройки для вакансий варианта Go прямо из s3://hh-lake.

Пример:
  python mr/run_skills.py --ks 1,2,3 --version v2 --workers 2
  python mr/run_skills.py --ks 1 --fail 3:2000     # тест отказа: map-задача 3 падает после 2000 записей
"""
import argparse
import csv
import io
import json
import os
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "mr"))
from config import BUCKET, RAW_KEY, VARIANT, s3_client  # noqa: E402
from engine import run_job  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ks", default="1,2,3")
    ap.add_argument("--version", default="v2", choices=["v1", "v2"])
    ap.add_argument("--workers", type=int, default=2)
    ap.add_argument("--split-mb", type=int, default=64)
    ap.add_argument("--chunk-kb", type=int, default=1024)
    ap.add_argument("--reducers", type=int, default=4)
    ap.add_argument("--fail", default="", help="tid:after_records, напр. 3:2000")
    ap.add_argument("--no-upload", action="store_true")
    ap.add_argument("--tag", default="")
    a = ap.parse_args()

    s3 = s3_client()
    header = s3.get_object(Bucket=BUCKET, Key=RAW_KEY, Range="bytes=0-4095")["Body"].read()
    cols = next(csv.reader([header.split(b"\n")[0].decode()]))
    ks = [int(x) for x in a.ks.split(",")]
    job = dict(
        module="skills_job", bucket=BUCKET, key=RAW_KEY,
        params=dict(i_name=cols.index("name"), i_role=cols.index("role"),
                    i_skills=cols.index("key_skills"), ks=ks, version=a.version),
        split_size=a.split_mb * 2**20, chunk_size=a.chunk_kb * 2**10, reducers=a.reducers,
        workers=a.workers, combiner=(a.version == "v2"), work=f"/tmp/mr_work_{os.getpid()}",
        fail=dict([a.fail.split(":")]) if a.fail else {},
    )
    job["fail"] = {k: int(v) for k, v in job["fail"].items()}
    t0 = time.time()
    out, totals = run_job(job)
    wall = time.time() - t0

    stats = {"version": a.version, "ks": ks, "wall_s": round(wall, 2),
             "records": totals["records"], "matched": totals["matched"],
             "with_skills": totals["with_skills"], "prefiltered": totals.get("prefiltered", 0),
             "s3_bytes": totals["s3_bytes"], "s3_chunks": totals["s3_chunks"],
             "map_output_records": totals["map_output_records"]}
    for k in ks:
        rows = sorted(((key.split("\t", 1)[1], v) for key, v in out.items() if key.startswith(f"{k}\t")),
                      key=lambda x: (-x[1], x[0]))
        stats[f"k{k}_distinct"] = len(rows)
        stats[f"k{k}_total"] = sum(v for _, v in rows)
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(["combo", "cnt"])
        w.writerows(rows)
        os.makedirs(os.path.join(ROOT, "results", "mapreduce"), exist_ok=True)
        local = os.path.join(ROOT, "results", "mapreduce", f"k{k}.csv")
        open(local, "w", encoding="utf-8").write(buf.getvalue())
        if not a.no_upload:
            key = f"results/mapreduce/{VARIANT}/k{k}.csv"
            s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue().encode())
            print(f"[out] k={k}: {len(rows)} keys -> s3://{BUCKET}/{key}")
        print(f"[top k={k}] " + "; ".join(f"{c}={v}" for c, v in rows[:5]))
    print("[stats] " + json.dumps(stats, ensure_ascii=False))
    if not a.no_upload:
        s3.put_object(Bucket=BUCKET, Key=f"results/mapreduce/{VARIANT}/stats{a.tag}.json",
                      Body=json.dumps(stats, ensure_ascii=False, indent=1).encode())


if __name__ == "__main__":
    main()
