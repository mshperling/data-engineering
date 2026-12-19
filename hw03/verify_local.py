"""Сверка последнего локального прогона MapReduce (results/mapreduce/k*.csv) с DuckDB (results/duckdb/k*.csv).
Используется после теста с отказом маппера (запуск с --no-upload)."""
import csv
import os

ROOT = os.path.dirname(os.path.abspath(__file__))
ok = True
for k in (1, 2, 3):
    rd = lambda e: {r[0]: int(r[1]) for r in list(csv.reader(open(f"{ROOT}/results/{e}/k{k}.csv", encoding="utf-8")))[1:]}  # noqa: E731
    same = rd("mapreduce") == rd("duckdb")
    ok &= same
    print(f"k={k}: MapReduce (после отказа) == DuckDB: {same}")
print("RESULT:", "OK" if ok else "MISMATCH")
