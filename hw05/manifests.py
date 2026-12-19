import json,sys
from pathlib import Path
out=Path("manifests")
out.mkdir(exist_ok=True)
def save(name,kind,spec,api="v1"):
    obj=dict(apiVersion=api,kind=kind,metadata=dict(name=name),spec=spec)
    (out/(name+".json")).write_text(json.dumps(obj,indent=2))
def job(name,memory,action=None):
    c=dict(name="pairs",image="de-pairs:v1",imagePullPolicy="Never",
           resources=dict(requests=dict(cpu="250m",memory="4Mi"),limits=dict(cpu="2",memory=memory)))
    pod=dict(restartPolicy="Never",containers=[c])
    if action in (None,"upload"):
        pod["volumes"]=[dict(name="input",hostPath=dict(path="/course",type="Directory"))]
        c["volumeMounts"]=[dict(name="input",mountPath="/data",readOnly=True)]
    if action:
        c["args"]=[action]
        c["env"]=[dict(name=k,value=v) for k,v in dict(S3="1",PARTS="4",AWS_ACCESS_KEY_ID="rustfsadmin",AWS_SECRET_ACCESS_KEY="rustfsadmin").items()]
    spec=dict(backoffLimit=0,template=dict(spec=pod))
    if action=="split":spec.update(completionMode="Indexed",parallelism=4,completions=4)
    save(name,"Job",spec,"batch/v1")
job("oom","6Mi")
job("measure","512Mi")
job("tuned",sys.argv[1])
for action in ["upload","split","merge"]:job(action,"384Mi",action)
c=dict(name="rustfs",image="rustfs/rustfs:1.0.1",imagePullPolicy="Never",
       env=[dict(name=k,value=v) for k,v in dict(RUSTFS_VOLUMES="/data/disk{1...8}",RUSTFS_UNSAFE_BYPASS_DISK_CHECK="true",RUSTFS_ACCESS_KEY="rustfsadmin",RUSTFS_SECRET_KEY="rustfsadmin").items()],
       volumeMounts=[dict(name="store",mountPath="/data")])
save("rustfs","Pod",dict(containers=[c],securityContext=dict(fsGroup=10001),volumes=[dict(name="store",emptyDir={})]))
path=out/"rustfs.json"
obj=json.loads(path.read_text())
obj["metadata"]["labels"]={"app":"rustfs"}
path.write_text(json.dumps(obj,indent=2))
save("storage","Service",dict(selector={"app":"rustfs"},ports=[dict(port=9000,targetPort=9000)]))
service=out/"storage.json"
service.write_text(service.read_text().replace('"name": "storage"','"name": "rustfs"'))

