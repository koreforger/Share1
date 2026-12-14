"""Live integration proof. Requires the service API and Docker test dependencies.
Uses only Python's standard library. Creates uniquely named test events; never deletes SQL data.
"""
import copy,json,os,pathlib,secrets,subprocess,time,urllib.request,urllib.error,uuid
BASE=os.environ.get('API_URL','http://127.0.0.1:8080')
TOKEN=os.environ.get('API_TOKEN','')
RUN='full-'+uuid.uuid4().hex
results=[]
def request(path,method='GET',body=None,revision=None,base=BASE,token=TOKEN,expected=200):
 headers={'Content-Type':'application/json'}
 if token:headers['Authorization']='Bearer '+token
 if revision is not None:headers['If-Match']='"'+str(revision)+'"'
 req=urllib.request.Request(base+path,data=json.dumps(body).encode() if body is not None else (b'' if method=='POST' else None),headers=headers,method=method)
 try:
  with urllib.request.urlopen(req,timeout=40) as response:status=response.status;raw=response.read()
 except urllib.error.HTTPError as e:status=e.code;raw=e.read()
 assert status==expected,(path,status,raw.decode(errors='replace'))
 try:return json.loads(raw)
 except json.JSONDecodeError:return raw.decode()
def get(path):return request('/api/v1'+path)
def state():return get('/state')
def wait(check,seconds=45):
 end=time.monotonic()+seconds
 while time.monotonic()<end:
  result=check()
  if result:return result
  time.sleep(.25)
 raise AssertionError('Timed out waiting for condition')
def sql(query):
 cmd=['docker','compose','exec','-T','sql','bash','-c','/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d DcsDemo -h -1 -W -Q "$1"','proof','SET NOCOUNT ON; '+query]
 result=subprocess.run(cmd,check=True,capture_output=True,text=True)
 return result.stdout.strip()
def count(table,column,prefix):return int(sql(f"SELECT COUNT(*) FROM dbo.{table} WHERE {column} LIKE N'{prefix}%';"))
def report(label,details=None):
 results.append({'check':label,'passed':True,'details':details});print('PASS:',label,details or '',flush=True)
def mutate(path,body,method='PUT',expected=200):return request('/api/v1'+path,method,body,get('/config')['revision'],expected=expected)
def reload():return request('/api/v1/actions/reload','POST',revision=get('/config')['revision'])
def restart():
 cursor=get('/events')['cursor']
 rev=get('/config')['revision'];request('/api/v1/actions/restart','POST',revision=rev,expected=202)
 result=wait(lambda:(s:=state())['activeRevision']==rev and s['ready'] and not s['draining'])
 lifecycle=get('/events?after='+str(cursor))['items']
 assert any('Pipeline drained, SQL flushed, durable offsets committed' in item['msg'] for item in lifecycle),lifecycle
 assert not any('Shutdown timeout' in item['msg'] for item in lifecycle),lifecycle
 return result
def publish(messages):return request('/api/v1/publish','POST',{'messages':messages})
def demo(suffix,ignored=False,kind='demo.transaction.v1',amount=1234):return {'type':kind,'DoNotStore':ignored,'event_id':RUN+'-'+suffix,'customer':'Integration proof','amount_minor':amount}
def card(suffix):
 value=get('/samples/CardTransaction.v2');value['transactionId']=RUN+'-'+suffix;return value

wait(lambda:state()['ready'])
original=get('/config')
try:
 report('Liveness and readiness endpoints',request('/health/ready'))
 schema=request('/api/schema');assert schema['$schema'];spec=request('/openapi.json');assert spec['openapi']=='3.1.0';report('OpenAPI and machine-readable configuration schema')
 cfg=copy.deepcopy(original);bad=copy.deepcopy(cfg);bad['runtime']['consumers']=0
 request('/api/v1/config/validate','POST',bad,expected=422)
 request('/api/v1/config','PUT',cfg,revision=cfg['revision']-1,expected=412)
 assert get('/config')['revision']==original['revision'];report('Invalid configuration and stale revision rejected without modifying disk')
 mapping=next(m for m in cfg['mappings'] if m['type']=='CardTransaction.v2')
 before=state()['keyGen']['currentKeyStr'];preview=request('/api/v1/dry-run','POST',{'mapping':mapping,'payload':card('preview')})
 assert preview['keyCount']==6
 rows=preview['entities'];assert rows[2]['rows'][0]['payment_id']==rows[1]['rows'][0]['payment_id'];assert rows[2]['rows'][1]['payment_id']==rows[1]['rows'][1]['payment_id'];assert rows[2]['rows'][2]['payment_id']==rows[1]['rows'][1]['payment_id'];assert state()['keyGen']['currentKeyStr']==before
 report('Dry-run preserves exact nested parentage and allocates no real keys')
 runtime=copy.deepcopy(cfg['runtime']);runtime.update(consumers=2,workers=3,rawChannelCap=8,batchChannelCap=8,minBatchSize=12,maxBatchWaitMs=1500,maxBatchRows=1000,keyBlockSize=10)
 mutate('/runtime',runtime);request('/api/v1/actions/reload','POST',revision=get('/config')['revision'],expected=409)
 assert state()['restartPending'];restart();report('Runtime staging, reload refusal, and graceful pipeline restart')
 before=state();publish([card('nested0'),card('nested1')]);wait(lambda:count('CardTransactions','external_txn_id',RUN+'-nested')==2)
 assert int(sql(f"SELECT COUNT(*) FROM dbo.Payments p JOIN dbo.CardTransactions t ON t.transaction_id=p.transaction_id WHERE t.external_txn_id LIKE N'{RUN}-nested%';"))==4
 assert int(sql(f"SELECT COUNT(*) FROM dbo.Beneficiaries b JOIN dbo.Payments p ON p.payment_id=b.payment_id JOIN dbo.CardTransactions t ON t.transaction_id=p.transaction_id WHERE t.external_txn_id LIKE N'{RUN}-nested%';"))==6
 assert int(sql(f"SELECT COUNT(*) FROM (SELECT p.payment_id FROM dbo.Payments p JOIN dbo.CardTransactions t ON t.transaction_id=p.transaction_id JOIN dbo.Beneficiaries b ON b.payment_id=p.payment_id WHERE t.external_txn_id LIKE N'{RUN}-nested%' GROUP BY p.payment_id,p.amount HAVING SUM(b.share_amount)<>p.amount) x;"))==0
 wait(lambda:state()['metrics']['flushesBySize']>before['metrics']['flushesBySize']);report('Size-triggered TVP batch: 2 transactions, 4 payments, 6 beneficiaries with correct foreign keys')
 before=state();publish([{'type':'not.configured','DoNotStore':True},demo('ignored',True)])
 wait(lambda:state()['metrics']['droppedMsgs']>=before['metrics']['droppedMsgs']+2)
 assert state()['keyGen']['currentKeyStr']==before['keyGen']['currentKeyStr'];assert count('Transactions','EventId',RUN+'-ignored')==0;report('DoNotStore bypasses domain parsing, key allocation and SQL')
 before=state();publish([demo('timer')]);wait(lambda:count('Transactions','EventId',RUN+'-timer')==1)
 assert state()['metrics']['flushesByTimer']>before['metrics']['flushesByTimer'];report('Timer-triggered microbatch below size threshold')
 # Bad JSON and invalid domain records must be durable before committing past them.
 malformed='{"type":\n'
 subprocess.run(['docker','compose','exec','-T','kafka','kafka-console-producer','--bootstrap-server','kafka:9092','--topic',runtime['topic'].split(',')[0]],input=malformed,text=True,capture_output=True,check=True)
 before=state()['metrics']['parseErrors'];publish([{'type':'demo.transaction.v1','DoNotStore':False},demo('after-invalid')])
 wait(lambda:count('Transactions','EventId',RUN+'-after-invalid')==1);wait(lambda:state()['metrics']['parseErrors']>before)
 letters=get('/deadletters')['items'];assert any('invalid JSON' in d['error'] for d in letters);assert any('missing field' in d['error'] for d in letters);report('Malformed JSON and invalid records quarantined durably; subsequent messages persist')
 # Enable the real dynamic override and change a field that the fixed Rust struct would reject.
 override=copy.deepcopy(mapping);override['mode']='dynamic';override['rules']['entities'][0]['columns']['external_txn_id']='$.externalRef'
 mutate('/mappings/'+override['id'],override);assert state()['restartPending'];reload()
 payload=card('override');payload['externalRef']=payload.pop('transactionId');publish([payload]);wait(lambda:count('CardTransactions','external_txn_id',RUN+'-override')==1)
 report('Dynamic override bypasses fixed Rust structure with changed production field; hot reload works')
 mutate('/mappings/'+mapping['id'],mapping);reload()
 # New message type targets an existing provisioned TVP and procedure.
 custom=copy.deepcopy(next(m for m in cfg['mappings'] if m['type']=='demo.transaction.v1'));custom.update(id='proof_custom_'+uuid.uuid4().hex[:8],type='Custom.'+RUN,mode='dynamic',description='Integration-created mapping')
 mutate('/mappings',custom,'POST');reload();publish([demo('sql-bad',kind=custom['type'],amount=-1),demo('sql-good',kind=custom['type'])])
 wait(lambda:count('Transactions','EventId',RUN+'-sql-good')==1);assert count('Transactions','EventId',RUN+'-sql-bad')==0
 wait(lambda:any('SQL rejected record' in d['error'] and RUN.encode() in bytes(d['payload']) for d in get('/deadletters')['items']))
 report('New dynamic type created through API; SQL-invalid row isolated without poisoning good rows')
 # Force shutdown while records may still be queued. Replayed receipts keep the operation idempotent.
 publish([demo('drain-'+str(i)) for i in range(30)]);restart();wait(lambda:count('Transactions','EventId',RUN+'-drain-')==30)
 report('Bounded backpressure and restart draining: all 30 queued records persisted')
 before=int(sql('SELECT COUNT(*) FROM dbo.IngestionReceipts;'));runtime['consumerGroup']='proof-replay-'+uuid.uuid4().hex;mutate('/runtime',runtime);restart()
 wait(lambda:state()['metrics']['replayedMsgs']>=16)
 wait(lambda:all(lag==0 for lag in state()['partitionLag'].values()) and bool(state()['partitionLag']),seconds=60)
 assert count('Transactions','EventId',RUN+'-drain-')==30;assert count('CardTransactions','external_txn_id',RUN+'-nested')==2
 assert int(sql('SELECT COUNT(*) FROM dbo.IngestionReceipts;'))==before
 report('Fresh consumer-group replay leaves SQL rows and durable receipt count unchanged')
 assert int(sql('SELECT COUNT(*) FROM (SELECT Id FROM dbo.Transactions UNION ALL SELECT transaction_id FROM dbo.CardTransactions UNION ALL SELECT payment_id FROM dbo.Payments UNION ALL SELECT beneficiary_id FROM dbo.Beneficiaries) keys GROUP BY Id HAVING COUNT(*)>1;') or '0')==0
 report('Primary keys unique across all four domain tables')
 metrics=get('/metrics');assert 'pulsebridge_messages_received_total' in metrics;assert get('/events')['items'];report('Real metrics, event log, lag and error counters exposed through API')
 # Authentication and emergency key blocks in a second running instance.
 authdir=pathlib.Path('artifacts/auth-config');authdir.mkdir(exist_ok=True)
 authcfg=copy.deepcopy(get('/config'));authcfg['runtime']['keyMode']='sql_emergency_block';authcfg['runtime']['consumers']=1;authcfg['runtime']['consumerGroup']='auth-'+uuid.uuid4().hex
 (authdir/'service.json').write_text(json.dumps(authcfg),encoding='utf8')
 auth_token=secrets.token_urlsafe(32);env=os.environ.copy();env.update(CONFIG_DIR=str(authdir.resolve()),DATA_DIR=str(pathlib.Path('artifacts/auth-data').resolve()),HTTP_BIND='127.0.0.1:8081',API_TOKEN=auth_token)
 logfile=open('artifacts/auth-service.log','w');flags=subprocess.CREATE_NO_WINDOW if os.name=='nt' else 0
 proc=subprocess.Popen(['target/debug/dcs-log-writer.exe','serve'],env=env,stdout=logfile,stderr=subprocess.STDOUT,creationflags=flags)
 try:
  def auth_live():
   try:return request('/health/live',base='http://127.0.0.1:8081',token='')
   except (OSError,urllib.error.URLError):return False
  wait(auth_live)
  request('/api/v1/state',base='http://127.0.0.1:8081',token='',expected=401)
  request('/api/v1/state',base='http://127.0.0.1:8081',token='wrong',expected=401)
  request('/api/v1/state',base='http://127.0.0.1:8081',token=auth_token)
  request('/api/v1/actions/reserve-keys','POST',base='http://127.0.0.1:8081',token=auth_token)
  second=request('/api/v1/state',base='http://127.0.0.1:8081',token=auth_token)['keyGen']
  request('/api/v1/actions/reserve-keys','POST')
  first=state()['keyGen'];assert int(first['nextKeyStr'])>int(second['blockEndStr'])
  report('Bearer authentication enforced; simultaneous emergency instance reserves non-overlapping SQL key ranges')
 finally:proc.terminate();proc.wait(timeout=10);logfile.close()
 # Dependency health must report a real outage while HTTP stays alive.
 subprocess.run(['docker','compose','stop','sql'],check=True,capture_output=True)
 try:
  wait(lambda:not state()['sqlReady'],seconds=20)
  request('/health/ready',expected=503);request('/health/live');publish([demo('outage')]);report('SQL outage makes readiness 503 while liveness and Kafka publish remain available')
 finally:subprocess.run(['docker','compose','start','sql'],check=True,capture_output=True)
 wait(lambda:state()['sqlReady'],seconds=60);wait(lambda:count('Transactions','EventId',RUN+'-outage')==1,seconds=60)
 report('SQL recovery retries pending batch without losing the Kafka record')
 subprocess.run(['docker','compose','stop','kafka'],check=True,capture_output=True)
 try:
  wait(lambda:not all(state()['consumerHealth'].values()),seconds=20)
  request('/health/ready',expected=503);request('/health/live');report('Kafka outage makes readiness 503 while HTTP liveness remains available')
 finally:subprocess.run(['docker','compose','start','kafka'],check=True,capture_output=True)
 wait(lambda:state()['ready'],seconds=60);publish([demo('kafka-recovery')]);wait(lambda:count('Transactions','EventId',RUN+'-kafka-recovery')==1,seconds=60)
 report('Kafka reconnect and group rejoin resume durable ingestion')
 suffix=uuid.uuid4().hex;upper='proofcaseA_'+suffix;lower='proofcasea_'+suffix
 for topic in [upper,lower]:subprocess.run(['docker','compose','exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:9092','--create','--topic',topic,'--partitions','1','--replication-factor','1'],check=True,capture_output=True)
 runtime['topic']=upper+','+lower;runtime['consumerGroup']='proof-case-'+suffix;mutate('/runtime',runtime);restart()
 publish([demo('case-first')])
 subprocess.run(['docker','compose','exec','-T','kafka','kafka-console-producer','--bootstrap-server','kafka:9092','--topic',lower],input=json.dumps(demo('case-second'))+'\n',text=True,capture_output=True,check=True)
 wait(lambda:count('Transactions','EventId',RUN+'-case-')==2)
 assert int(sql(f"SELECT COUNT(*) FROM dbo.IngestionReceipts WHERE Topic IN (N'{upper}',N'{lower}') AND OffsetId=0;"))==2
 report('Case-sensitive multi-topic receipts preserve both messages at the same partition and offset')
 empty=copy.deepcopy(custom);empty.update(id='proof_empty_'+suffix[:8],type='Empty.'+RUN);empty['rules']['entities'][0]['source']='$.rows[*]'
 mutate('/mappings',empty,'POST');runtime['maxBatchWaitMs']=60000;mutate('/runtime',runtime);restart()
 before=state();deliveries=publish([{'type':empty['type'],'DoNotStore':False,'rows':[]} for _ in range(runtime['minBatchSize'])])['deliveries']
 wait(lambda:state()['metrics']['persistedMsgs']>=before['metrics']['persistedMsgs']+runtime['minBatchSize'])
 assert state()['metrics']['flushesBySize']>before['metrics']['flushesBySize']
 assert state()['keyGen']['currentKeyStr']==before['keyGen']['currentKeyStr']
 assert int(sql(f"SELECT COUNT(*) FROM dbo.IngestionReceipts WHERE Topic=N'{upper}' AND OffsetId BETWEEN {deliveries[0]['offset']} AND {deliveries[-1]['offset']};"))==runtime['minBatchSize']
 report('Empty-array mappings have bounded batch message counts, durable receipts, and zero key allocations')
finally:
 try:
  mutate('/config',original);restart()
 except Exception as e:print('Configuration restore failed:',e,flush=True);raise
pathlib.Path('artifacts').mkdir(exist_ok=True)
evidence={'run':RUN,'checks':results,'sqlVersion':sql('SELECT @@VERSION;'),'state':state(),'sampleRows':sql(f"SELECT Id,EventId,AmountMinor,KafkaPartition,KafkaOffset FROM dbo.Transactions WHERE EventId LIKE N'{RUN}%' ORDER BY Id;")}
pathlib.Path('artifacts/full-proof.json').write_text(json.dumps(evidence,indent=2),encoding='utf8')
print(f'All {len(results)} live checks passed. Evidence: artifacts/full-proof.json',flush=True)
