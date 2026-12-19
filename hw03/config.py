"""Общие настройки стенда: RustFS (S3), бакет, ключи объектов."""
import os

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://127.0.0.1:9000")
S3_KEY = os.getenv("S3_KEY", "rustfsadmin")
S3_SECRET = os.getenv("S3_SECRET", "rustfsadmin")
BUCKET = "hh-lake"
RAW_KEY = "raw/it_vacancies_2024.csv"
VARIANT = "go"  # вариант 7: Программист, разработчик на Go


def s3_client():
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_KEY,
        aws_secret_access_key=S3_SECRET, region_name="us-east-1",
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 5}),
    )
