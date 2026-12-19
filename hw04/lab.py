import csv, json, time, os, sys, logging, subprocess, uuid
from collections import Counter
from pathlib import Path
import psutil
from kazoo.client import KazooClient
from kazoo.exceptions import BadVersionError, NodeExistsError, ConnectionLoss, SessionExpiredError
from common import is_variant, norm_skills, combos, SEP

hosts = "127.0.0.1:2181,127.0.0.1:2182,127.0.0.1:2183"
logs = Path("logs")
logs.mkdir(exist_ok=True)
csv.field_size_limit(10000000)

def prepare(source):
    assert source.stat().st_size == 847619384
    with source.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream)
        skills = [norm_skills(row["key_skills"]) for row in rows if is_variant(row["role"], row["name"])]
        assert rows.line_num == 229389
    Path("skills.json").write_text(json.dumps(skills))
    print("Filtered:",len(skills))

def worker(root, name):
    client = KazooClient(hosts=hosts,timeout=10)
    client.start()
    def log(message):
        print(f"{time.time():.3f} {name} {message}",flush=True)
    while True:
        try:
            client.create(root+"/leader",name.encode(),ephemeral=True)
            break
        except NodeExistsError:
            time.sleep(.1)
    epoch=client.set(root+"/epoch",name.encode()).version
    log(f"leader epoch={epoch}")
    data=json.loads(Path("skills.json").read_text())
    checkpoint=Path(root[1:]+".json")
    state=json.loads(checkpoint.read_text()) if checkpoint.exists() else [0,{}]
    pos, counts=state[0],Counter(state[1])
    log(f"resume={pos}/{len(data)}")
    while pos<len(data):
        for skills in data[pos:pos+150]:
            counts.update(SEP.join(pair) for pair in combos(skills,2))
        pos=min(pos+150,len(data))
        try:
            current = client.connected and client.get(root+"/epoch")[1].version == epoch
        except (ConnectionLoss, SessionExpiredError):
            current = False
        if current:
            tmp=checkpoint.with_suffix(".tmp")
            tmp.write_text(json.dumps([pos,counts]))
            tmp.replace(checkpoint)
        log(f"progress={pos}")
        time.sleep(.65)
    with open("k2.csv",encoding="utf-8-sig") as ref:
        assert counts=={r["combo"]:int(r["cnt"]) for r in csv.DictReader(ref)}
    log(f"HW3 match: distinct={len(counts)} total={sum(counts.values())}")
    # A separate storage connection survives expiration of the election lease.
    sink=KazooClient(hosts=hosts,timeout=10)
    sink.start()
    result=logs/(root[1:]+"-"+name+".json")
    result.write_text(json.dumps(counts))
    transaction=sink.transaction()
    if os.environ["FENCING"]=="1":
        transaction.check(root+"/epoch",version=epoch)
    transaction.set_data(root+"/result",result.name.encode())
    outcome=transaction.commit()
    if any(isinstance(x,BadVersionError) for x in outcome):
        log("BadVersionError")
    else:
        assert not any(isinstance(x,Exception) for x in outcome),outcome
        log("записал результат")
    sink.stop()
    client.stop()

def run(mode):
    root="/lab4-"+uuid.uuid4().hex[:8]
    zk=KazooClient(hosts=hosts)
    zk.start()
    for key in ["epoch","result"]:
        zk.create(root+"/"+key,b"",makepath=True)
    def start(name):
        path=logs/f"{root[1:]}-{name}.log"
        with path.open("w",encoding="utf8") as stream:
            process=subprocess.Popen([sys.executable,__file__,root,name],stdout=stream,stderr=stream,
                env=dict(os.environ,FENCING=str(mode),PYTHONUTF8="1"))
        return process,path
    a,first=start("A")
    for _ in range(200):
        if "progress=600" in first.read_text(encoding="utf8"):
            break
        assert a.poll() is None
        time.sleep(.05)
    else:
        raise TimeoutError()
    b,second=start("B")
    time.sleep(.2)
    proc=psutil.Process(a.pid)
    proc.suspend()
    paused=time.time()
    try:
        assert b.wait(timeout=55)==0
        time.sleep(max(0,40-(time.time()-paused)))
    finally:
        proc.resume()
    assert a.wait(timeout=45)==0
    elected=float(next(line for line in second.read_text(encoding="utf8").splitlines() if "B leader epoch=" in line).split()[0])
    value,stat=zk.get(root+"/result")
    print(f"FENCING={mode} pause={paused:.3f} failover={elected-paused:.3f}s version={stat.version} pointer={value.decode()}",flush=True)
    assert stat.version==2-mode
    zk.stop()

if __name__=="__main__":
    if len(sys.argv)==3:
        worker(*sys.argv[1:])
    else:
        prepare(Path(sys.argv[1]))
        run(0)
        run(1)

