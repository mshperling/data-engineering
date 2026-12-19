import json,sys,time,re,subprocess
from datetime import datetime,timezone
from confluent_kafka import Producer, Consumer
from confluent_kafka.admin import AdminClient,NewTopic
cfg={'bootstrap.servers':'localhost:9092'}
def now(): return datetime.now(timezone.utc).isoformat()
def send(p,topic,data):
    errors=[]
    p.produce(topic,json.dumps(data).encode(),on_delivery=lambda e,m: errors.append(e) if e else None)
    assert p.flush(30)==0 and not errors
def classify(r):
    text=(r['name']+' '+r['description']).lower().replace('ё','е')
    grade=next((k for k,pat in [('lead',r'\b(?:lead\b|team ?lead|тимлид|ведущ)'),('senior',r'\b(?:senior|sr\b|сеньор|старш)'),('middle',r'\b(?:middle|мидл|миддл)'),('junior',r'\b(?:junior|jr\b|джун|стажер)')] if re.search(pat,text)),'unknown')
    fmt=next((k for k,pat in [('гибрид','гибрид|hybrid'),('удалённо',r'удален|дистанцион|remote|из дома'),('офис',r'офис|onsite')] if re.search(pat,text)),'не указано')
    return grade,fmt
def read(role):
    topic='vacancies' if role=='decision' else 'answers'
    c=Consumer({**cfg,'group.id':role,'auto.offset.reset':'earliest','enable.auto.commit':False,'session.timeout.ms':10000})
    c.subscribe([topic])
    p=Producer(cfg)
    while True:
        m=c.poll(10)
        if m is None: continue
        if m.error(): raise RuntimeError(m.error())
        r=json.loads(m.value())
        if role=='decision':
            g,f=classify(r)
            time.sleep(1)
            send(p,'answers',dict(vacancy_id=r['vacancy_id'],grade=g,work_format=f,model='regex-v1',answered_at=now()))
        else:
            with open('buffer.jsonl','a') as out: print(json.dumps(r),file=out)
        c.commit(message=m,asynchronous=False)
        print(now(),role,m.offset(),r['vacancy_id'],flush=True)
        if m.offset()>=149: break
    c.close()
def run():
    admin=AdminClient(cfg)
    for future in admin.create_topics([NewTopic(t,1,1) for t in ('vacancies','answers')]).values(): future.result()
    p=Producer(cfg)
    for r in json.load(open('input.json')): send(p,'vacancies',dict(**r,sent_at=now()))
    def start(role):
        return subprocess.Popen([sys.executable,'-u',__file__,role],stdout=open(role+'.log','a'))
    def lag():
        subprocess.run(['docker','exec','de7-kafka','/opt/kafka/bin/kafka-consumer-groups.sh','--bootstrap-server','localhost:9092','--describe','--group','decision'],check=True)
    sink=start('sink')
    service=start('decision')
    print(now(),'start',flush=True)
    time.sleep(20)
    lag()
    while len(open('decision.log').readlines())<75:
        assert service.poll() is None
        time.sleep(.05)
    service.kill()
    service.wait()
    print(now(),'kill',flush=True)
    time.sleep(120)
    lag()
    print(now(),'restart',flush=True)
    assert start('decision').wait(160)==0
    assert sink.wait(20)==0
    print(now(),'finish',flush=True)
    lag()
if __name__=='__main__':
    if len(sys.argv)>1: read(sys.argv[1])
    else: run()
