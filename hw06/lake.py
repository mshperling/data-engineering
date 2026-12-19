from pyspark.sql import SparkSession, functions as F
import csv, itertools, json
from pathlib import Path
spark=SparkSession.builder.appName("Go vacancies").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
sql=spark.sql
sql("CREATE NAMESPACE IF NOT EXISTS lake.de")
raw=spark.read.options(header=True,escape='"',mode="FAILFAST",maxCharsPerColumn=2000000).csv("/input/course.csv")
raw.writeTo("lake.de.bronze").using("iceberg").tableProperty("write.format.default","parquet").createOrReplace()
bronze=spark.table("lake.de.bronze")
print("Bronze",bronze.count(),len(bronze.columns),flush=True)
segment=bronze.filter((F.col("role")=="Программист, разработчик") & F.lower("name").rlike("(^|[^a-zа-яё0-9])(go|golang)([^a-zа-яё0-9+#]|$)"))
@F.udf("array<string>")
def skills(text):
    clean={" ".join(x.lower().split()) for x in (text or "").split(";")}
    return sorted({"go" if x=="golang" else x for x in clean if x})
s=segment.selectExpr("cast(vacancy_id as long) id","cast(employer_id as long) employer","name","role","to_date(published_at) published","to_date(snapshot_date) snapshot","key_skills","cast(salary_from as double) lo","cast(salary_to as double) hi","currency","cast(gross as boolean) gross")
s=s.withColumn("skills",skills("key_skills"))
net=F.coalesce((s.lo+s.hi)/2,s.lo,s.hi)*F.when(s.gross,.87).otherwise(1.)
s=s.withColumn("net",F.when((s.currency=="RUR") & net.between(15000,1500000),net)).cache()
checks={
    # Without a key or title we cannot trace the vacancy or verify its segment.
    "missing_key": "id is null or name is null",
    # Future or unparseable dates break monthly partitioning.
    "invalid_date":"published is null or published > current_date()",
    # A reversed salary range usually signals an input mistake.
    "reversed_range":"lo > hi",
    # Duplicate skills would inflate counts within one vacancy.
    "duplicate_skill":"size(skills) <> size(array_distinct(skills))",
    # A nonempty source that cleans to nothing can indicate a delimiter error.
    "lost_skills":"length(trim(key_skills)) > 0 and size(skills)=0"}
print("Checks",s.select(*[F.sum(F.expr(q).cast("int")).alias(k) for k,q in checks.items()]).first().asDict())
s.writeTo("lake.de.silver").using("iceberg").partitionedBy(F.months("published")).createOrReplace()
sql("select partition,record_count from lake.de.silver.partitions order by partition").show(100,False)
@F.udf("array<struct<k:int,combo:string>>")
def stacks(items):
    return [(k," | ".join(t)) for k in (1,2,3) for t in itertools.combinations(items,k)]
silver=spark.table("lake.de.silver")
print("Silver",silver.count(),silver.filter("net is not null").count())
silver.select("net",F.explode(stacks("skills")).alias("item")).select("net","item.*").createOrReplaceTempView("pairs")
agg=sql("select k,combo,count(*) n,count(net) paid,percentile(net,0.5) med from pairs group by k,combo").cache()
def gold(limit):
    return agg.select("k","combo","n","paid",F.when(agg.paid>=limit,agg.med).alias("median"))
gold(30).writeTo("lake.de.gold").using("iceberg").createOrReplace()
for k in [1,2,3]:
    ref={r["combo"]:int(r["cnt"]) for r in csv.DictReader(open(f"/ref/k{k}.csv"))}
    rows=sql(f"select * from lake.de.gold where k={k} order by n desc,combo").collect()
    assert {r.combo:r.n for r in rows}==ref
    print("MATCH",k,len(rows),sum(r.n for r in rows))
    for row in rows[:10]: print(row)
sql("ALTER TABLE lake.de.gold CREATE TAG hw3")
gold(10).writeTo("lake.de.gold").overwrite(F.lit(True))
sql("select committed_at,snapshot_id,operation from lake.de.gold.snapshots").show(truncate=False)
sql("select * from lake.de.gold.refs").show(truncate=False)
sql("select * from lake.de.gold VERSION AS OF 'hw3'").createOrReplaceTempView("old")
sql("select k,count(*) stacks,count(o.median) old_medians,count(g.median) new_medians,sum(if(o.median is null and g.median is not null,1,0)) added from old o join lake.de.gold g using(k,combo) group by k order by k").show()
sql("select k,combo,g.paid,o.median previous,g.median current_net from old o join lake.de.gold g using(k,combo) where o.median is null and g.median is not null order by g.paid desc,combo limit 10").show(truncate=False)
spark.stop()
