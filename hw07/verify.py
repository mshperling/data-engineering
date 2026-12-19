import json,csv
from datetime import datetime
from pathlib import Path
source=json.load(open("input.json"))
ids=[r["vacancy_id"] for r in source]
assert len(set(r["description"] for r in source))==150
assert len(set(ids))==len(ids)==150
for role in ("decision","sink"):
    lines=[row.split() for row in Path(role+".log").read_text().splitlines()]
    assert [int(row[2]) for row in lines]==list(range(150))
    assert [int(row[3]) for row in lines]==ids
    print(role,lines[74],lines[75])
with open("answers.csv",encoding="utf8") as f:
    rows=list(csv.DictReader(f))
assert list(rows[0])==["vacancy_id","grade","work_format","model","answered_at"]
assert [int(r["vacancy_id"]) for r in rows]==ids
assert all(r["grade"] in {"lead","senior","middle","junior","unknown"} and r["work_format"] in {"офис","гибрид","удалённо","не указано"} for r in rows)
times=[datetime.fromisoformat(r["answered_at"]) for r in rows]
elapsed=(times[-1]-times[0]).total_seconds()
gap=(times[75]-times[74]).total_seconds()
print("gap",gap,"elapsed",elapsed,"active rate",148*60/(elapsed-gap),"overall",149*60/elapsed)
