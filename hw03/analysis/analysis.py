"""Этапы 5-6: влияние пар/троек навыков на медианную зарплату и сравнение трёх регионов.
Читает отфильтрованные вакансии варианта из s3://hh-lake/curated/go/go_vacancies.parquet
(их записал sql/skills.sql), результаты пишет в s3://hh-lake/results/analysis/go/.

Зарплата одной вакансии:
  * только RUR (иностранные валюты выброшены, их мало и курс на дату неизвестен);
  * точка = (from + to) / 2, если есть обе границы, иначе та, что есть;
  * приведение к «на руки»: если gross = true, умножаем на 0.87 (НДФЛ 13%);
  * отсечение явного мусора: 15 000 <= зп <= 1 500 000.
Дубли: один работодатель публикует одну и ту же вакансию (то же название, навыки, вилка)
  в десятках городов. Для анализа зарплат такие клоны схлопываются в одну запись
  (ключ: employer_id, name, key_skills, вилка, валюта, gross), иначе одна вакансия даёт
  «пару» с 20+ наблюдениями. Дополнительно пара/тройка должна встречаться у >= 3 работодателей.
  Для регионов клоны схлопываются только внутри региона.
Прибавка пары (A, B): A = более частый навык (по всем вакансиям варианта),
  uplift = median(вакансии с A и B) - median(вакансии с A).
Прибавка тройки: база = самая частая из трёх вложенных пар, добавочный навык = оставшийся,
  uplift = median(тройка) - median(базовая пара).
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "sql"))
from run_duckdb import connect  # noqa: E402

MIN_PAIR, MIN_TRIPLE = 20, 15
OUT = "s3://hh-lake/results/analysis/go"
con = connect()

con.execute("""
CREATE TABLE v AS SELECT * FROM 's3://hh-lake/curated/go/go_vacancies.parquet';
CREATE TABLE vs AS
SELECT DISTINCT vacancy_id, CASE s WHEN 'golang' THEN 'go' ELSE s END AS skill FROM (
  SELECT vacancy_id, trim(regexp_replace(lower(raw), '\\s+', ' ', 'g')) AS s
  FROM (SELECT vacancy_id, unnest(string_split(coalesce(key_skills, ''), ';')) AS raw FROM v)
) WHERE s <> '';
CREATE TABLE vd AS SELECT * FROM v QUALIFY row_number() OVER (
  PARTITION BY employer_id, name, coalesce(key_skills, ''), coalesce(salary_from, ''),
               coalesce(salary_to, ''), coalesce(currency, ''), coalesce(gross, '')
  ORDER BY vacancy_id) = 1;
CREATE TABLE vr AS SELECT * FROM v QUALIFY row_number() OVER (
  PARTITION BY area, employer_id, name, coalesce(key_skills, ''), coalesce(salary_from, ''),
               coalesce(salary_to, ''), coalesce(currency, ''), coalesce(gross, '')
  ORDER BY vacancy_id) = 1;
CREATE TABLE sal_all AS
SELECT vacancy_id, employer_id, area, experience, schedule,
       CASE WHEN f IS NOT NULL AND t IS NOT NULL THEN (f + t) / 2 ELSE coalesce(f, t) END
         * CASE WHEN gross = 'true' THEN 0.87 ELSE 1 END AS salary
FROM (SELECT *, try_cast(salary_from AS DOUBLE) f, try_cast(salary_to AS DOUBLE) t FROM v)
WHERE currency = 'RUR' AND coalesce(f, t) IS NOT NULL;
DELETE FROM sal_all WHERE salary < 15000 OR salary > 1500000;
CREATE TABLE sal AS SELECT * FROM sal_all WHERE vacancy_id IN (SELECT vacancy_id FROM vd);
CREATE TABLE salr AS SELECT * FROM sal_all WHERE vacancy_id IN (SELECT vacancy_id FROM vr);
CREATE TABLE freq AS SELECT skill, count(*) n FROM vs GROUP BY 1;
CREATE TABLE ss AS SELECT s.vacancy_id, s.employer_id, s.salary, x.skill FROM sal s JOIN vs x USING (vacancy_id);
""")

R = {}
q = lambda s: con.execute(s).fetchall()  # noqa: E731
R["n_go"] = q("SELECT count(*) FROM v")[0][0]
R["n_sal_raw"] = q("SELECT count(*) FROM sal_all")[0][0]
R["n_dedup"] = q("SELECT count(*) FROM vd")[0][0]
R["n_sal"] = q("SELECT count(*) FROM sal")[0][0]
R["n_sal_skills"] = q("SELECT count(DISTINCT vacancy_id) FROM ss")[0][0]
R["median_all"] = q("SELECT median(salary) FROM sal")[0][0]
R["median_all_raw"] = q("SELECT median(salary) FROM sal_all")[0][0]
R["median_sal_skills"] = q("SELECT median(salary) FROM sal WHERE vacancy_id IN (SELECT vacancy_id FROM vs)")[0][0]

# распределение числа навыков в вакансии -> объяснение роста числа пар/троек
R["skills_per_vac"] = q("""
SELECT count(*) vacancies, round(avg(n), 2) mean, median(n) med, max(n) mx,
       sum(n) s1, sum(n*(n-1)/2) s2, sum(n*(n-1)*(n-2)/6) s3
FROM (SELECT vacancy_id, count(*)::BIGINT n FROM vs GROUP BY 1)""")[0]
R["n_hist"] = q("""SELECT n, count(*) FROM (SELECT vacancy_id, count(*) n FROM vs GROUP BY 1)
                   GROUP BY 1 ORDER BY 1""")

# медианы одиночных навыков (база для пар)
con.execute("""CREATE TABLE m1 AS SELECT skill, count(*) n_sal, median(salary) med FROM ss GROUP BY 1""")

# пары
con.execute(f"""
CREATE TABLE p AS
SELECT a.skill sa, b.skill sb, count(*) n_sal, count(DISTINCT a.employer_id) n_emp, median(a.salary) med
FROM ss a JOIN ss b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
GROUP BY 1, 2 HAVING count(*) >= {MIN_PAIR} AND count(DISTINCT a.employer_id) >= 3;
CREATE TABLE pu AS
SELECT p.*, CASE WHEN fa.n > fb.n OR (fa.n = fb.n AND p.sa < p.sb) THEN p.sa ELSE p.sb END base,
       CASE WHEN fa.n > fb.n OR (fa.n = fb.n AND p.sa < p.sb) THEN p.sb ELSE p.sa END added
FROM p JOIN freq fa ON fa.skill = p.sa JOIN freq fb ON fb.skill = p.sb;
CREATE TABLE pair_uplift AS
SELECT pu.sa || ' | ' || pu.sb AS pair, base, added, pu.n_sal, pu.n_emp, m1.n_sal AS base_n_sal,
       m1.med AS base_median, pu.med AS pair_median, pu.med - m1.med AS uplift,
       round(100 * (pu.med / m1.med - 1), 1) AS uplift_pct
FROM pu JOIN m1 ON m1.skill = pu.base;
""")

# тройки
con.execute(f"""
CREATE TABLE pall AS
SELECT a.skill sa, b.skill sb, count(*) n_all FROM vs a JOIN vs b
  ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill GROUP BY 1, 2;
CREATE TABLE pmed AS
SELECT a.skill sa, b.skill sb, count(*) n_sal, median(a.salary) med
FROM ss a JOIN ss b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill GROUP BY 1, 2;
CREATE TABLE t AS
SELECT a.skill sa, b.skill sb, c.skill sc, count(*) n_sal, count(DISTINCT a.employer_id) n_emp, median(a.salary) med
FROM ss a JOIN ss b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
          JOIN ss c ON b.vacancy_id = c.vacancy_id AND b.skill < c.skill
GROUP BY 1, 2, 3 HAVING count(*) >= {MIN_TRIPLE} AND count(DISTINCT a.employer_id) >= 3;
CREATE TABLE tb AS
SELECT t.*, arg_max(struct_pack(x := cand.x, y := cand.y, z := cand.z), cand.n_all) AS bp
FROM t, LATERAL (
  SELECT t.sa x, t.sb y, t.sc z, (SELECT n_all FROM pall WHERE sa = t.sa AND sb = t.sb) n_all
  UNION ALL SELECT t.sa, t.sc, t.sb, (SELECT n_all FROM pall WHERE sa = t.sa AND sb = t.sc)
  UNION ALL SELECT t.sb, t.sc, t.sa, (SELECT n_all FROM pall WHERE sa = t.sb AND sb = t.sc)
) cand
GROUP BY ALL;
CREATE TABLE triple_uplift AS
SELECT tb.sa || ' | ' || tb.sb || ' | ' || tb.sc AS triple,
       bp.x || ' | ' || bp.y AS base_pair, bp.z AS added, tb.n_sal, tb.n_emp,
       pm.n_sal AS base_n_sal, pm.med AS base_median, tb.med AS triple_median,
       tb.med - pm.med AS uplift, round(100 * (tb.med / pm.med - 1), 1) AS uplift_pct
FROM tb JOIN pmed pm ON pm.sa = bp.x AND pm.sb = bp.y;
""")


def top(table, order, n=10):
    cur = con.execute(f"SELECT * FROM {table} ORDER BY {order} LIMIT {n}")
    cols = [d[0] for d in cur.description]
    return [dict(zip(cols, r)) for r in cur.fetchall()]


R["pairs_up"] = top("pair_uplift", "uplift DESC, n_sal DESC")
R["pairs_down"] = top("pair_uplift", "uplift ASC, n_sal DESC")
R["triples_up"] = top("triple_uplift", "uplift DESC, n_sal DESC")
R["triples_down"] = top("triple_uplift", "uplift ASC, n_sal DESC")
R["n_pairs_eval"] = q("SELECT count(*) FROM pair_uplift")[0][0]
R["n_triples_eval"] = q("SELECT count(*) FROM triple_uplift")[0][0]
R["singles"] = top("m1 WHERE n_sal >= 30", "med DESC", 40)

# ---------- регионы ----------
REG = [r[0] for r in q("SELECT area FROM v GROUP BY 1 ORDER BY count(*) DESC LIMIT 3")]
R["regions"] = REG
R["n_vr"] = q("SELECT count(*) FROM vr")[0][0]
regs = ", ".join(f"'{r}'" for r in REG)
R["region_metrics"] = top(f"""(
SELECT v.area,
  count(*) AS vacancies,
  round(100.0 * count(*) / (SELECT count(*) FROM vr), 1) AS share_of_go_pct,
  count(s.vacancy_id) AS with_salary,
  round(quantile_cont(s.salary, 0.25)) AS p25,
  round(median(s.salary)) AS median,
  round(quantile_cont(s.salary, 0.75)) AS p75,
  round(100.0 * avg((v.experience IN ('От 3 до 6 лет', 'Более 6 лет'))::INT), 1) AS senior_pct,
  round(100.0 * avg((v.experience = 'Нет опыта')::INT), 1) AS no_exp_pct,
  round(100.0 * avg((v.schedule = 'Удаленная работа')::INT), 1) AS remote_pct,
  round(avg(nk.n), 1) AS skills_per_vac
FROM vr v LEFT JOIN salr s USING (vacancy_id)
LEFT JOIN (SELECT vacancy_id, count(*) n FROM vs GROUP BY 1) nk USING (vacancy_id)
WHERE v.area IN ({regs}) GROUP BY 1)""", "vacancies DESC")

con.execute(f"""
CREATE TABLE rs AS SELECT v.area, x.vacancy_id, x.skill FROM vr v JOIN vs x USING (vacancy_id) WHERE v.area IN ({regs});
CREATE TABLE rn AS SELECT area, count(DISTINCT vacancy_id) n FROM rs GROUP BY 1;
CREATE TABLE r1 AS SELECT area, skill AS combo, count(*) cnt FROM rs GROUP BY 1, 2;
CREATE TABLE r2 AS SELECT a.area, a.skill || ' | ' || b.skill AS combo, count(*) cnt FROM rs a JOIN rs b
  ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill GROUP BY 1, 2;
CREATE TABLE r3 AS SELECT a.area, a.skill || ' | ' || b.skill || ' | ' || c.skill AS combo, count(*) cnt
  FROM rs a JOIN rs b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
  JOIN rs c ON b.vacancy_id = c.vacancy_id AND b.skill < c.skill GROUP BY 1, 2;
""")
R["region_top"] = {}
for k, n in ((1, 6), (2, 4), (3, 4)):
    R["region_top"][k] = {
        reg: [(c, cnt, round(100.0 * cnt / rn, 1)) for c, cnt, rn in q(f"""
            SELECT combo, cnt, rn.n FROM r{k} JOIN rn USING (area) WHERE area = '{reg}'
            ORDER BY cnt DESC, combo LIMIT {n}""")]
        for reg in REG}
# навыки, заметно более частые в регионе, чем в остальных двух (доля в регионе - доля в остальных)
R["region_lift"] = {}
for reg in REG:
    R["region_lift"][reg] = q(f"""
    WITH a AS (SELECT skill, count(*) c FROM rs WHERE area = '{reg}' GROUP BY 1),
         b AS (SELECT skill, count(*) c FROM rs WHERE area <> '{reg}' GROUP BY 1),
         na AS (SELECT count(DISTINCT vacancy_id) n FROM rs WHERE area = '{reg}'),
         nb AS (SELECT count(DISTINCT vacancy_id) n FROM rs WHERE area <> '{reg}')
    SELECT a.skill, round(100.0 * a.c / na.n, 1) pa, round(100.0 * coalesce(b.c, 0) / nb.n, 1) pb
    FROM a LEFT JOIN b USING (skill), na, nb WHERE a.c >= 8
    ORDER BY 100.0 * a.c / na.n - 100.0 * coalesce(b.c, 0) / nb.n DESC LIMIT 5""")
# медиана по топ-навыкам в каждом регионе
R["region_skill_median"] = q(f"""
SELECT v.area, x.skill, count(*) n, round(median(s.salary)) med
FROM vr v JOIN vs x USING (vacancy_id) JOIN salr s USING (vacancy_id)
WHERE v.area IN ({regs}) AND x.skill IN ('go', 'postgresql', 'docker', 'kafka', 'kubernetes', 'redis')
GROUP BY 1, 2 ORDER BY 1, 2""")

for tname in ("pair_uplift", "triple_uplift"):
    con.execute(f"COPY (SELECT * FROM {tname} ORDER BY uplift DESC) TO '{OUT}/{tname}.csv' (HEADER)")
for k in (1, 2, 3):
    con.execute(f"COPY (SELECT * FROM r{k} ORDER BY area, cnt DESC) TO '{OUT}/regions_k{k}.csv' (HEADER)")

json.dump(R, open(os.path.join(ROOT, "results", "analysis.json"), "w"), ensure_ascii=False, indent=1, default=str)
con.execute(f"COPY (SELECT 1) TO '{OUT}/_SUCCESS.csv'")
print(json.dumps({k: R[k] for k in ("n_go", "n_dedup", "n_vr", "n_sal_raw", "n_sal", "n_sal_skills", "median_all_raw", "median_all", "skills_per_vac",
                                    "n_pairs_eval", "n_triples_eval", "regions")}, ensure_ascii=False, default=str))
