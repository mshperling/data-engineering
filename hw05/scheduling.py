from pathlib import Path
import json
def write(name,data):
    Path("manifests/"+name+".json").write_text(json.dumps(data,indent=2))
for name,value in [("de-low",-100),("de-high",-10)]:
    write(name,dict(apiVersion="scheduling.k8s.io/v1",kind="PriorityClass",metadata=dict(name=name),value=value))
for name,priority,cpu in [("low","de-low","17"),("waiting","de-low","3"),("high","de-high","17"),("quota-test","de-low","2")]:
    container=dict(name="idle",image="de-pairs:v1",imagePullPolicy="Never",command=["sleep","1800"],resources=dict(requests=dict(cpu=cpu)))
    write(name,dict(apiVersion="v1",kind="Pod",metadata=dict(name=name,namespace="de-schedule"),spec=dict(priorityClassName=priority,terminationGracePeriodSeconds=1,containers=[container])))
write("quota",dict(apiVersion="v1",kind="ResourceQuota",metadata=dict(name="cpu",namespace="de-schedule"),spec=dict(hard={"requests.cpu":"1"})))
