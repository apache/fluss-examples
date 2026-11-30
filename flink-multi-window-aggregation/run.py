#!/usr/bin/env python3
"""Run the isolated tutorial and compare live tables with a current-image oracle."""
from pathlib import Path
import argparse,csv,datetime as dt,json,subprocess,time,urllib.request,re
ROOT=Path(__file__).resolve().parent
E=ROOT/'evidence'
BASE='http://127.0.0.1:18096'

def command(args,log=None,timeout=180,input=None):
    p=subprocess.run(args,cwd=ROOT,input=input,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=timeout)
    if log:(E/log).write_text(p.stdout)
    if p.returncode:raise RuntimeError(f'{args[:4]} exited {p.returncode}\n{p.stdout[-6000:]}')
    return p.stdout

def compose(*args,**kw):return command(['docker','compose',*args],**kw)
def api(path,data=None):
    request=urllib.request.Request(BASE+path,data=None if data is None else json.dumps(data).encode(),headers={'Content-Type':'application/json'})
    with urllib.request.urlopen(request,timeout=10) as r:return json.load(r)
def until(fn,timeout=120):
    end=time.monotonic()+timeout
    while time.monotonic()<end:
        value=fn()
        if value:return value
        time.sleep(1)
    raise TimeoutError('Condition did not become true')
def sql_file(name):
    return (ROOT / 'sql' / name).read_text()


def sql_client(statements, log=None, *, batch=False, use_database=True):
    settings = ["SET 'parallelism.default' = '1';", "SET 'table.local-time-zone' = 'UTC';"]
    if batch:
        settings.extend([
            "SET 'execution.runtime-mode' = 'batch';",
            "SET 'table.dml-sync' = 'true';",
            "SET 'sql-client.execution.result-mode' = 'tableau';",
            "SET 'sql-client.display.max-column-width' = '256';",
        ])
    script = settings + [sql_file('catalog.sql')]
    if use_database:
        script.append('USE hotel_blog;')
    script.append(statements)
    out = compose('exec', '-T', 'jobmanager', '/opt/flink/bin/sql-client.sh',
                  '-f', '/dev/stdin', input='\n'.join(script) + '\n', log=log)
    if '[ERROR]' in out:
        raise RuntimeError(out[-6000:])
    return out


def snapshot(table, label):
    columns = 'hotel_id stay_date window_minutes window_start window_end nights revenue_cents channel_nights channel_revenue_cents'.split()
    fields = ', '.join(f'CAST({column} AS STRING)' for column in columns)
    out = sql_client(f"SELECT CONCAT_WS('|', 'RESULT', {fields}) FROM {table};",
                     log=f'{label}-{table}.log', batch=True)
    result = {}
    for record in re.findall(r'^\|\s+RESULT\|(.+?)\s+\|$', out, re.MULTILINE):
        fields = record.split('|')
        fields[3:5] = [dt.datetime.fromisoformat(value).isoformat(sep=' ') for value in fields[3:5]]
        result[tuple(fields[:5])] = list(map(int, fields[5:]))
    if not result:
        raise AssertionError('No snapshot rows: ' + out[-2000:])
    return result


def oracle(limit):
    # Independent algorithm: retain current order images, then recompute every group.
    images={};touched=set()
    def row_windows(row):
        hotel,order,stay,obs,created,updated,cancel,amount,rate=row
        obs,created,updated=map(dt.datetime.fromisoformat,(obs,created,updated))
        if dt.date.fromisoformat(stay)<obs.date():return []
        epoch=dt.datetime(1970,1,1)
        minute=int((obs-epoch).total_seconds()//60)
        out=[]
        for length in (2,4):
            if updated<obs-dt.timedelta(minutes=length):continue
            # Enumerate starts, independently of the SQL's end-offset expansion.
            for start_minute in range(minute-length+1,minute+1):
                start=epoch+dt.timedelta(minutes=start_minute);end=start+dt.timedelta(minutes=length)
                if not start<=obs<end:continue
                factor=int(start<=created<=end)-int(int(cancel)==1 and start<=updated<=end)
                selected=int(rate=='OTA');amount=int(amount)
                key=(hotel,stay,str(length),start.isoformat(sep=' '),end.isoformat(sep=' '))
                out.append((key,[factor,factor*amount,selected*factor,selected*factor*amount]))
        return out
    for c in list(csv.reader((ROOT/'data/images.csv').open()))[:limit]:
        op,*row=c
        key=tuple(row[:3])
        touched.update(k for k,_ in row_windows(row))
        if op in ('INSERT','UPDATE_AFTER'):images[key]=row
        else:
            if images.get(key)!=row:raise AssertionError('Incomplete/inconsistent before image: '+str(c))
            images.pop(key)
    result={k:[0,0,0,0] for k in touched}
    for row in images.values():
        for key,values in row_windows(row):
            for i,n in enumerate(values):result[key][i]+=n
    return result

def append_order_changes(start, stop, label):
    changes = list(csv.reader((ROOT / 'data/images.csv').open()))[start:stop]

    def quote(value):
        return "'" + value.replace("'", "''") + "'"

    statements = []
    for kind, *image in changes:
        if kind == 'UPDATE_BEFORE':
            # The primary-key table generates this old image from its current value.
            continue
        if kind == 'DELETE':
            hotel, order, stay = map(quote, image[:3])
            statements.append(
                f'DELETE FROM orders WHERE hotel_id = {hotel} AND order_id = {order}'
                f' AND stay_date = {stay};'
            )
        else:
            values = [*map(quote, image[:6]), str(int(image[6])), str(int(image[7])), quote(image[8])]
            statements.append(f"INSERT INTO orders VALUES ({', '.join(values)});")
    sql_client('\n'.join(statements), log=f'{label}-orders.log', batch=True)


def compare(limit,label):
    expected=oracle(limit)
    # This bounded demo has tiny input; wait for asynchronous sink flush, then snapshot.
    time.sleep(3)
    for attempt in range(6):
        candidate=snapshot('window_totals',label)
        baseline=snapshot('baseline',label)
        if candidate==baseline==expected:
            report={'input_images':limit,'window_groups':len(expected),'candidate_matches_oracle':True,'baseline_matches_oracle':True,
                    'rows':[{'key':list(k),'values':v} for k,v in sorted(expected.items())]}
            (E/f'{label}.json').write_text(json.dumps(report,indent=2))
            print(label,'PASS',len(expected),'groups',flush=True);return report
        time.sleep(2)
    (E/f'{label}-mismatch.json').write_text(json.dumps({'expected':[(k,v) for k,v in expected.items()],
        'candidate':[(k,v) for k,v in candidate.items()],'baseline':[(k,v) for k,v in baseline.items()]},indent=2))
    raise AssertionError(label+' differs; inspect evidence')

def checkpoint(job,label):
    request=api('/jobs/'+job+'/checkpoints',{'checkpointType':'FULL'})
    trigger=request['request-id']
    def completed():
        status=api('/jobs/'+job+'/checkpoints/'+trigger)
        if status.get('status',{}).get('id')=='COMPLETED':
            if 'failure-cause' in status.get('operation',{}):raise RuntimeError(str(status))
            return status
    result=until(completed)
    info=api('/jobs/'+job+'/checkpoints')
    (E/(label+'.json')).write_text(json.dumps({'trigger':result,'checkpoints':info},indent=2))
    return info['latest']['completed']['id']

def verify():
    E.mkdir(exist_ok=True)
    jobs=api('/jobs/overview')['jobs']
    if any(j['state']=='RUNNING' for j in jobs):raise RuntimeError('Tutorial already has a running job; use cleanup before a fresh verification')
    sql_client(sql_file('setup.sql'), log='setup.log', batch=True, use_database=False)
    out = sql_client(sql_file('transform.sql') + sql_file('write.sql'), log='job-submission.log')
    match=re.search(r'Job ID:\s*([0-9a-f]{32})',out)
    if not match:raise RuntimeError(out)
    job=match.group(1)
    def running():
        state=api('/jobs/'+job)['state']
        if state in ('FAILED','CANCELED'):raise RuntimeError('Job state '+state)
        return state=='RUNNING'
    until(running)
    graph=api('/jobs/'+job+'/plan')
    (E/'job-graph.json').write_text(json.dumps(graph,indent=2))
    nodes=[n['description'] for n in graph['plan']['nodes']]
    if any('Source: Values' in n for n in nodes):raise AssertionError('Window expansion must not use a replaying constant source')
    append_order_changes(0, 2, '01-created')
    compare(2,'01-created')
    saved=checkpoint(job,'02-checkpoint')
    append_order_changes(2, 4, '03-price-corrected-uncheckpointed')
    compare(4,'03-price-corrected-uncheckpointed')
    # Force replay of successful writes after the completed source/sink checkpoint.
    compose('kill','-s','SIGKILL','taskmanager',log='taskmanager-kill.log')
    compose('up','-d','taskmanager',log='taskmanager-restart.log')
    until(lambda:(api('/jobs/'+job+'/checkpoints')['latest']['restored'] or {}).get('id')==saved and running(),timeout=120)
    compare(4,'04-recovered')
    restored=api('/jobs/'+job+'/checkpoints')
    if restored['latest']['restored']['id']!=saved:raise AssertionError('Wrong restored checkpoint')
    (E/'recovery.json').write_text(json.dumps(restored,indent=2))
    previous = 4
    for limit,label in [(6,'05-cancelled'),(7,'06-deleted'),(8,'07-new-order')]:
        append_order_changes(previous, limit, label)
        compare(limit, label)
        previous = limit
    committed=checkpoint(job,'08-checkpoint-after-recovery')
    before=api('/jobs/'+job+'/checkpoints')['latest']['restored']['restore_timestamp']
    compose('kill','-s','SIGKILL','taskmanager',log='committed-taskmanager-kill.log')
    compose('up','-d','taskmanager',log='committed-taskmanager-restart.log')
    def restored_again():
        latest=api('/jobs/'+job+'/checkpoints')['latest']['restored']
        return latest and latest['id']==committed and latest['restore_timestamp']>before and running()
    until(restored_again,timeout=120)
    compare(8,'09-recovered-committed')
    (E/'committed-recovery.json').write_text(json.dumps(api('/jobs/'+job+'/checkpoints'),indent=2))
    report={'status':'PASS','job_id':job,'flink':'1.20.3','fluss':'1.0.0','restored_checkpoint':saved,'committed_checkpoint':committed,
            'scope':'single job, parallelism 1, static lookup, full window keys; source replay after TaskManager SIGKILL',
            'phases':['01-created','03-price-corrected-uncheckpointed','04-recovered','05-cancelled','06-deleted','07-new-order','09-recovered-committed']}
    (E/'result.json').write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('action',choices=['verify','query','cleanup']);args=parser.parse_args()
    if args.action=='verify':verify()
    elif args.action=='query':print(json.dumps([{'key':k,'values':v} for k,v in sorted(snapshot('window_totals','query').items())],indent=2))
    else:compose('down','-v','--remove-orphans')
