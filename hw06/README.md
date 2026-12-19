# Spark SQL и Apache Iceberg

[Отчёт](report.pdf) · [Исходный журнал](run.log) · [Архив таблиц](warehouse.tar.gz)

Для нового запуска из этой папки в PowerShell нужны Docker, input/course.csv, соседняя папка hw03 и пустой каталог lake.

~~~powershell
curl.exe -fLsS https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.8.1/iceberg-spark-runtime-3.5_2.12-1.8.1.jar -o iceberg.jar
New-Item -ItemType Directory lake
./start.ps1
~~~

Результат появится в repeat.log, диагностика в spark.err. Скрипт сверяет частоты с тремя CSV из ДЗ 3 и сравнивает текущую витрину с версией по метке hw3. Для чтения готовых таблиц распакуйте архив отдельно и подключите каталог с папкой de по пути /warehouse в контейнере Spark. Метаданные содержат абсолютные пути.
