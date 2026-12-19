from pyspark.sql import SparkSession
import json,csv
spark=SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sql=spark.sql
fields="vacancy_id long, grade string, work_format string, model string, answered_at string"
batch=spark.read.schema(fields).json("/job/buffer.jsonl")
sql("CREATE TABLE lake.de.answers ("+fields+") USING iceberg")
batch.writeTo("lake.de.answers").append()
answers=sql("SELECT * FROM lake.de.answers ORDER BY answered_at")
rows=answers.collect()
source=[r["vacancy_id"] for r in json.load(open("/job/input.json"))]
actual=[r.vacancy_id for r in rows]
print("input",len(source),"rows",len(actual),"distinct",len(set(actual)))
print("missing",set(source)-set(actual),"extra",set(actual)-set(source))
assert len(actual)==len(set(actual))==150 and set(source)==set(actual)
for col in ("grade","work_format"):
    answers.groupBy(col).count().orderBy(col).show()
with open("/job/answers.csv","w",newline="",encoding="utf-8") as f:
    writer=csv.writer(f)
    writer.writerow(answers.columns)
    writer.writerows(rows)
sql("select snapshot_id,operation from lake.de.answers.snapshots").show(truncate=False)
