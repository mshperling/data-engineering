-- DuckDB: те же частоты навыков / пар / троек, условие варианта написано на SQL заново.
-- Источник: s3://hh-lake/raw/it_vacancies_2024.csv (RustFS через httpfs).

-- 1. Вакансии варианта 7: роль «Программист, разработчик» и Go/Golang отдельным словом в названии
CREATE OR REPLACE TABLE go_vac AS
SELECT vacancy_id, name, area, salary_from, salary_to, currency, gross,
       experience, schedule, employer_id, key_skills
FROM read_csv('s3://hh-lake/raw/it_vacancies_2024.csv', header = true, all_varchar = true)
WHERE role = 'Программист, разработчик'
  AND regexp_matches(lower(name), '(^|[^a-zа-яё0-9])(go|golang)([^a-zа-яё0-9+#]|$)');

-- 2. Пары (вакансия, навык): нижний регистр, обрезка, схлопывание пробелов, golang -> go, без дублей
CREATE OR REPLACE TABLE vac_skill AS
SELECT DISTINCT vacancy_id,
       CASE s WHEN 'golang' THEN 'go' ELSE s END AS skill
FROM (
    SELECT vacancy_id,
           trim(regexp_replace(lower(raw), '\s+', ' ', 'g')) AS s
    FROM (SELECT vacancy_id, unnest(string_split(coalesce(key_skills, ''), ';')) AS raw FROM go_vac)
)
WHERE s <> '';

-- 3. k = 1, 2, 3 (сочетания без повторов, навыки упорядочены внутри ключа)
CREATE OR REPLACE TABLE k1 AS
SELECT skill AS combo, count(*) AS cnt FROM vac_skill GROUP BY 1;

CREATE OR REPLACE TABLE k2 AS
SELECT a.skill || ' | ' || b.skill AS combo, count(*) AS cnt
FROM vac_skill a JOIN vac_skill b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
GROUP BY 1;

CREATE OR REPLACE TABLE k3 AS
SELECT a.skill || ' | ' || b.skill || ' | ' || c.skill AS combo, count(*) AS cnt
FROM vac_skill a
JOIN vac_skill b ON a.vacancy_id = b.vacancy_id AND a.skill < b.skill
JOIN vac_skill c ON b.vacancy_id = c.vacancy_id AND b.skill < c.skill
GROUP BY 1;

COPY (SELECT * FROM k1 ORDER BY cnt DESC, combo) TO 's3://hh-lake/results/duckdb/go/k1.csv' (HEADER);
COPY (SELECT * FROM k2 ORDER BY cnt DESC, combo) TO 's3://hh-lake/results/duckdb/go/k2.csv' (HEADER);
COPY (SELECT * FROM k3 ORDER BY cnt DESC, combo) TO 's3://hh-lake/results/duckdb/go/k3.csv' (HEADER);
COPY go_vac TO 's3://hh-lake/curated/go/go_vacancies.parquet' (FORMAT parquet);
