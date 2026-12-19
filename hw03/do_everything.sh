#!/bin/bash
# Всё ДЗ одной командой (Linux / WSL x86_64). Запуск из папки репозитория:  bash do_everything.sh
# Делает: ставит зависимости, качает RustFS и датасет курса, поднимает хранилище, грузит данные в hh-lake,
# считает MapReduce и DuckDB, сверяет, тест отказа маппера, анализ, профилирование, пуш на GitHub.
set -e
REPO="$(cd "$(dirname "$0")" && pwd)"
WORK="$HOME/hw3-work"; mkdir -p "$WORK/bin" "$WORK/data"
export PATH="$WORK/bin:$HOME/.local/bin:$PATH"
export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1

echo "== 1. зависимости"
python3 -m pip install --user -q boto3 duckdb psutil awscli gdown 2>/dev/null || \
python3 -m pip install --user -q --break-system-packages boto3 duckdb psutil awscli gdown

echo "== 2. RustFS"
if ! command -v rustfs >/dev/null; then
  curl -L -o "$WORK/rustfs.zip" https://github.com/rustfs/rustfs/releases/download/1.0.1/rustfs-linux-x86_64-musl-v1.0.1.zip
  unzip -o -q "$WORK/rustfs.zip" -d "$WORK/bin" && chmod +x "$WORK/bin/rustfs"
fi
rustfs --version | head -1
LAB="$WORK/lab" bash "$REPO/scripts/start_rustfs.sh"

echo "== 3. датасет курса (Google Drive)"
cd "$WORK/data"
[ -f it_vacancies_2024.csv ] || gdown 1rLEu3N2isIBhAkK1EcSJ2482ouOPAots
[ -f hh.zip ] || gdown 1ABEMVb1pbkCfn2fTq5OcFAV2B5dCHqEC
bash "$REPO/scripts/upload_data.sh"

echo "== 4. расчёты"
cd "$REPO"
mkdir -p logs
python3 mr/run_skills.py --ks 1,2,3 --version v2 --workers 2      2>&1 | tee logs/mr_v2_first.log
python3 mr/run_skills.py --ks 1,2,3 --version v1 --workers 2 --no-upload 2>&1 | tee logs/mr_v1_first.log
python3 sql/run_duckdb.py                                           2>&1 | tee logs/duckdb_first.log
python3 verify.py                                                   2>&1 | tee logs/verify.log
python3 mr/run_skills.py --ks 1,2,3 --version v2 --workers 2 --fail 3:2000 --no-upload 2>&1 | tee logs/mr_fail_mapper.log
python3 verify_local.py                                             2>&1 | tee logs/verify_local.log
python3 analysis/analysis.py                                        2>&1 | tee logs/analysis.log
python3 bench/bench.py 3                                            2>&1 | tee logs/bench.log
aws --endpoint-url http://127.0.0.1:9000 s3 ls s3://hh-lake/ --recursive --human-readable | grep -v hh_json/ | tee logs/s3_ls.log

echo "== 5. GitHub"
cd "$REPO"
[ -d .git ] || git init -q -b main
git add -A && git commit -q -m "ДЗ 3: MapReduce и DuckDB поверх RustFS, вариант 7 (Go)" || true
if command -v gh >/dev/null && gh auth status >/dev/null 2>&1; then
  gh repo create hw3-mapreduce-go --public --source=. --remote=origin --push
  gh repo view --web || true
else
  echo "gh не установлен или не залогинен. Сделай:  gh auth login  и снова:  bash do_everything.sh"
fi
echo "== готово. Консоль RustFS для скриншотов: http://127.0.0.1:9001 (rustfsadmin / rustfsadmin)"
