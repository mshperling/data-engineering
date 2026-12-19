FROM python:3.12-slim
RUN pip install --no-cache-dir boto3
WORKDIR /job
COPY compute.py common.py k2.csv ./
ENTRYPOINT ["python","-u","compute.py"]
