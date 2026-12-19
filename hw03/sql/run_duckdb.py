"""Выполняет sql/skills.sql в DuckDB против RustFS и печатает контрольные числа."""
import os
import sys
import time

import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from config import S3_ENDPOINT, S3_KEY, S3_SECRET  # noqa: E402


def connect():
    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs")
    host = S3_ENDPOINT.split("://", 1)[1]
    con.execute(f"""CREATE SECRET rfs (TYPE s3, KEY_ID '{S3_KEY}', SECRET '{S3_SECRET}',
                    ENDPOINT '{host}', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')""")
    return con


def main():
    con = connect()
    if len(sys.argv) > 1:
        con.execute(f"SET threads = {int(sys.argv[1])}")
    sql = open(os.path.join(ROOT, "sql", "skills.sql"), encoding="utf-8").read()
    t0 = time.time()
    con.execute(sql)  # весь скрипт целиком (DuckDB выполняет несколько операторов)
    wall = time.time() - t0
    q = lambda s: con.execute(s).fetchone()  # noqa: E731
    print("[duckdb] wall_s =", round(wall, 2))
    print("[duckdb] matched =", q("SELECT count(*) FROM go_vac")[0],
          " with_skills =", q("SELECT count(DISTINCT vacancy_id) FROM vac_skill")[0])
    for k in (1, 2, 3):
        d, t = q(f"SELECT count(*), sum(cnt) FROM k{k}")
        top = con.execute(f"SELECT combo, cnt FROM k{k} ORDER BY cnt DESC, combo LIMIT 5").fetchall()
        print(f"[duckdb] k{k}: distinct={d} total={t} top: " + "; ".join(f"{c}={n}" for c, n in top))
    os.makedirs(os.path.join(ROOT, "results", "duckdb"), exist_ok=True)
    for k in (1, 2, 3):
        con.execute(f"COPY (SELECT * FROM k{k} ORDER BY cnt DESC, combo) TO "
                    f"'{ROOT}/results/duckdb/k{k}.csv' (HEADER)")


if __name__ == "__main__":
    main()
