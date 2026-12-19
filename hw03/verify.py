"""Сверка MapReduce и DuckDB: полное совпадение множеств ключей и счётчиков для k=1,2,3.
Обе стороны читаются из хранилища: s3://hh-lake/results/{mapreduce,duckdb}/go/k*.csv"""
import csv
import io
import sys

from config import BUCKET, VARIANT, s3_client

s3 = s3_client()


def load(engine, k):
    body = s3.get_object(Bucket=BUCKET, Key=f"results/{engine}/{VARIANT}/k{k}.csv")["Body"].read().decode()
    r = csv.reader(io.StringIO(body))
    next(r)
    return {c: int(n) for c, n in r}


ok = True
print(f"{'k':>2} {'MR distinct':>12} {'DB distinct':>12} {'MR total':>10} {'DB total':>10} "
      f"{'only MR':>8} {'only DB':>8} {'diff cnt':>8}")
for k in (1, 2, 3):
    m, d = load("mapreduce", k), load("duckdb", k)
    only_m, only_d = m.keys() - d.keys(), d.keys() - m.keys()
    diff = [x for x in m.keys() & d.keys() if m[x] != d[x]]
    print(f"{k:>2} {len(m):>12} {len(d):>12} {sum(m.values()):>10} {sum(d.values()):>10} "
          f"{len(only_m):>8} {len(only_d):>8} {len(diff):>8}")
    ok &= not (only_m or only_d or diff)
print("RESULT:", "MapReduce == DuckDB (все ключи и счётчики совпали)" if ok else "РАСХОЖДЕНИЕ")
sys.exit(0 if ok else 1)
