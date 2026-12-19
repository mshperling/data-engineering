"""Map-функция задачи «частоты навыков, пар и троек» для варианта Go.

v1 (baseline): каждая строка декодируется и разбирается csv-парсером.
v2 (optimized): дешёвый байтовый префильтр отбрасывает строки, которые заведомо
не проходят условие варианта (нет роли «Программист, разработчик» или нет «go» ни в каком
регистре), csv-парсер запускается только для оставшихся. Условие варианта при этом
проверяется полностью, префильтр лишь отсекает заведомо лишнее.
"""
import csv
import re
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from common import ROLE, SEP, combos, is_variant, norm_skills  # noqa: E402

ROLE_B = ROLE.encode()
GO_B = re.compile(rb"[gG][oO]")


def make_mapper(params, counters):
    i_name, i_role, i_skills = params["i_name"], params["i_role"], params["i_skills"]
    ks = params["ks"]
    optimized = params["version"] == "v2"

    def mapper(line: bytes):
        counters["records"] += 1
        if optimized and (ROLE_B not in line or not GO_B.search(line)):
            counters["prefiltered"] += 1
            return
        row = next(csv.reader([line.decode("utf-8")]))
        if len(row) <= i_skills:
            counters["bad_rows"] += 1
            return
        if not is_variant(row[i_role], row[i_name]):
            return
        counters["matched"] += 1
        skills = norm_skills(row[i_skills])
        if skills:
            counters["with_skills"] += 1
        for k in ks:
            for c in combos(skills, k):
                counters[f"emitted_k{k}"] += 1
                yield f"{k}\t{SEP.join(c)}", 1

    return mapper
