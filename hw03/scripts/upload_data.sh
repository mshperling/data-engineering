#!/bin/bash
# Загрузка датасета курса в бакет hh-lake. Файлы: it_vacancies_2024.csv и hh.zip (10 000 JSON).
set -e
export AWS_ACCESS_KEY_ID=rustfsadmin AWS_SECRET_ACCESS_KEY=rustfsadmin AWS_DEFAULT_REGION=us-east-1
E="--endpoint-url http://127.0.0.1:9000"
aws configure set default.s3.addressing_style path
aws $E s3 mb s3://hh-lake || true
aws $E s3 cp it_vacancies_2024.csv s3://hh-lake/raw/it_vacancies_2024.csv
unzip -q -o hh.zip -d hh_json && aws $E s3 cp hh_json/hh s3://hh-lake/raw/hh_json/ --recursive --only-show-errors
aws $E s3 ls s3://hh-lake/raw/
