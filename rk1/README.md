# РК 1 · Обработка пар навыков в Spark

[Выполненный ноутбук](analysis.ipynb) · [Скачать скринкаст](https://raw.githubusercontent.com/mshperling/data-engineering/b81857e1e0dc5b17cda6d33a2b65ae8532ecd6da/rk1/demo.mp4) · [План](plan.txt) · [Стадии](stages.json)

В Jupyter показаны расчёт из ДЗ 6 и физический план. В Spark UI открыто задание 0 группы rk1-pairs. Снимок из Jobs → DAG Visualization встроен в ноутбук. [Открыть граф отдельно](dag.png).

Чтобы увидеть граф в своём запуске, откройте Jobs до выполнения ячейки spark.stop(). При работе в Docker опубликуйте порт 4040 на localhost. Время, ID приложения и размеры обмена могут отличаться.

## Повторный запуск в PowerShell

Из папки rk1 клонированного репозитория подготовьте каталог Silver. Если уже запускали ДЗ 6, можно использовать имеющийся каталог lake с папкой de вместо распаковки архива. В примере использован Spark 4.0.1, Iceberg 1.10.0 и Python 3.10.12.

~~~powershell
New-Item -ItemType Directory -Force lake
tar -xzf ../hw06/warehouse.tar.gz -C lake
curl.exe -fsSL https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.0/iceberg-spark-runtime-4.0_2.13-1.10.0.jar -o rk.jar
docker run -d --name rk-replay -u 0 -v "${PWD}/lake:/warehouse:ro" -v "${PWD}/rk.jar:/opt/spark/jars/rk.jar:ro" -v "${PWD}/..:/repo" -w /repo/rk1 apache/spark:4.0.1 sleep infinity
docker exec rk-replay pip3 install pyarrow==18.1.0 pandas==2.2.3 nbclient ipykernel
docker exec -e PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.9-src.zip rk-replay python3 -c "import nbformat as nb; from nbclient import NotebookClient; b=nb.read('analysis.ipynb',4); NotebookClient(b,timeout=180).execute(); nb.write(b,'repeat.ipynb')"
~~~

Выполнение обновляет plan.txt и stages.json. Идентификаторы выражений и задачи чтения зависят от окружения. Сверка частот использует соседнюю папку hw03. Видеозапись и dag.png относятся к исходному запуску.

