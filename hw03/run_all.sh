#!/bin/bash
# Полный пайплайн: MapReduce -> DuckDB -> сверка -> отказ маппера -> анализ -> профилирование
set -e
cd "$(dirname "$0")"
python3 mr/run_skills.py --ks 1,2,3 --version v2 --workers 2
python3 sql/run_duckdb.py
python3 verify.py
python3 mr/run_skills.py --ks 1,2,3 --version v2 --workers 2 --fail 3:2000 --no-upload
python3 verify_local.py
python3 analysis/analysis.py
python3 bench/bench.py 3
