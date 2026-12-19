# ДЗ 3. MapReduce и DuckDB поверх RustFS. Вариант 7: Программист, разработчик на Go

Шперлинг Михаил Антонович, ИИИ-3-ИнжДан-1-2.

## Структура
| Путь | Что делает |
|---|---|
| `config.py` | endpoint RustFS, бакет `hh-lake`, ключ исходного объекта |
| `common.py` | условие варианта и нормализация навыков (Python-сторона) |
| `mr/engine.py` | свой MapReduce: input splits по байтам, Range GET из S3 чанками, combiner, shuffle по crc32, reduce, перезапуск упавших map-задач |
| `mr/skills_job.py` | map-функция: навыки, пары, тройки (v1 baseline, v2 с префильтром) |
| `mr/run_skills.py` | запуск задачи, запись `results/mapreduce/go/k{1,2,3}.csv` в `hh-lake` |
| `sql/skills.sql`, `sql/run_duckdb.py` | то же на DuckDB (условие варианта написано на SQL заново), запись `results/duckdb/go/k*.csv` |
| `verify.py`, `verify_local.py` | полная сверка ключей и счётчиков MR и DuckDB |
| `analysis/analysis.py` | влияние пар/троек на медианную зарплату, сравнение трёх регионов |
| `bench/bench.py` | профилирование: 3 запуска, wall time и пик RSS дерева процессов |
| `scripts/` | запуск RustFS и загрузка данных |
| `logs/` | выводы всех запусков, на которые ссылается отчёт |
| `report.pdf` | отчёт |

## Запуск
```bash
pip install -r requirements.txt
scripts/start_rustfs.sh
scripts/upload_data.sh        # в каталоге с it_vacancies_2024.csv и hh.zip
./run_all.sh
```
Или всё одной командой (Linux/WSL), включая скачивание данных и пуш на GitHub:
```bash
bash do_everything.sh
```

## Условие варианта
`role = 'Программист, разработчик'` и в названии вакансии есть слово `go` или `golang`
(регистр не важен, слева и справа не буква и не цифра, справа не `+`/`#`).
Навыки: `key_skills` через `;`, нижний регистр, обрезка, схлопывание пробелов, `golang -> go`, без дублей в вакансии.
