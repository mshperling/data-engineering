import csv, os, json, resource, sys
from collections import Counter
from pathlib import Path
from common import is_variant, norm_skills, SEP, combos
csv.field_size_limit(10000000)
parts=int(os.getenv("PARTS","1"))
index=int(os.getenv("JOB_COMPLETION_INDEX","0"))
counts=Counter()
if os.getenv("S3"):
    import boto3
    s3=boto3.client("s3",endpoint_url="http://rustfs:9000",region_name="us-east-1")
    bucket="hh-lake"
    key="raw/it_vacancies_2024.csv"
    if sys.argv[-1]=="upload":
        if bucket not in [b["Name"] for b in s3.list_buckets()["Buckets"]]:
            s3.create_bucket(Bucket=bucket)
        s3.upload_file("/data/course.csv",bucket,key)
        print(s3.head_object(Bucket=bucket,Key=key)["ContentLength"])
        sys.exit()
    if sys.argv[-1]=="merge":
        for n in range(parts):
            counts.update(json.load(s3.get_object(Bucket=bucket,Key=f"parts/{n}.json")["Body"]))
    else:
        size=s3.head_object(Bucket=bucket,Key=key)["ContentLength"]
        start,end=index*size//parts,(index+1)*size//parts
        body=s3.get_object(Bucket=bucket,Key=key,Range=f"bytes={max(0,start-1)}-{min(size-1,end+1000000)}")["Body"]
        stream=body.iter_lines(chunk_size=131072,keepends=True)
        offset=max(0,start-1)+len(next(stream))
        for line in stream:
            if offset>=end: break
            offset+=len(line)
            if offset>end+1000000: raise RuntimeError("short range")
            row=next(csv.reader([line.decode()]))
            if is_variant(row[11],row[10]):
                counts.update(SEP.join(p) for p in combos(norm_skills(row[20]),2))
        s3.put_object(Bucket=bucket,Key=f"parts/{index}.json",Body=json.dumps(counts).encode())
        print(index,start,end,sum(counts.values()))
        sys.exit()
else:
    with open("/data/course.csv",encoding="utf-8-sig",newline="") as f:
        for row in csv.DictReader(f):
            if is_variant(row["role"],row["name"]):
                counts.update(SEP.join(p) for p in combos(norm_skills(row["key_skills"]),2))
print("RSS KiB",resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)
print("cgroup peak bytes",Path("/sys/fs/cgroup/memory.peak").read_text() if Path("/sys/fs/cgroup/memory.peak").exists() else "unavailable")
assert counts=={row["combo"]:int(row["cnt"]) for row in csv.DictReader(open("k2.csv",encoding="utf8"))}
print("HW3 MATCH",len(counts),sum(counts.values()))
for pair,n in counts.most_common(10): print(pair,n)


