from pyspark.sql import SparkSession
import json
spark=SparkSession.builder.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
rows=spark.sql("""
with ranked as (
select s.id vacancy_id,s.name,b.description,s.published,
row_number() over(partition by b.description order by s.published desc,s.id desc) rn
from lake.de.silver s join lake.de.bronze b on s.id=cast(b.vacancy_id as bigint)
where b.description is not null)
select vacancy_id,name,description from ranked where rn=1 order by published desc,vacancy_id desc limit 150
""").collect()
assert len(set(r.vacancy_id for r in rows))==len(rows)==150
json.dump([r.asDict() for r in rows],open('/job/input.json','w'))
print(len(rows),rows[0].vacancy_id,rows[-1].vacancy_id)
