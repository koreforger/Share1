import json,pathlib,subprocess,time,urllib.request,urllib.error,uuid
root=pathlib.Path('artifacts/container-config');root.mkdir(exist_ok=True)
doc=json.loads(pathlib.Path('config/service.json').read_text(encoding='utf8'));doc['runtime'].update(keyMode='sql_emergency_block',brokers='kafka:9092',consumerGroup='container-proof-'+uuid.uuid4().hex,sqlConnString='Server=sql,1433;Database=DcsDemo;User Id=sa;TrustServerCertificate=true;')
doc['runtime'].update(topic='container.proof.'+uuid.uuid4().hex,minBatchSize=1000,maxBatchWaitMs=60000,shutdownTimeoutMs=10000)
subprocess.run(['docker','compose','exec','-T','kafka','kafka-topics','--bootstrap-server','kafka:9092','--create','--topic',doc['runtime']['topic'],'--partitions','1','--replication-factor','1'],check=True)
(root/'service.json').write_text(json.dumps(doc),encoding='utf8')
image=subprocess.check_output(['docker','image','inspect','dcs-log-writer:demo','--format','{{.Id}}']).decode().strip()
name='pulsebridge-proof-'+uuid.uuid4().hex[:8];token='local-container-proof-token-12345';port=8082
subprocess.run(['docker','run','-d','--name',name,'--network','dcs-log-writer_default','-p',f'127.0.0.1:{port}:8080','-v',str(root.resolve())+':/data/config','-e','CONFIG_DIR=/data/config','-e','DATA_DIR=/data/events','-e','HTTP_BIND=0.0.0.0:8080','-e','API_TOKEN='+token,image],check=True)
def api(path,body=None):
 req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,headers={'Authorization':'Bearer '+token,'Content-Type':'application/json'},data=json.dumps(body).encode() if body is not None else None)
 with urllib.request.urlopen(req,timeout=5) as response:return json.load(response)
try:
 deadline=time.monotonic()+60
 while time.monotonic()<deadline:
  try:
   if api('/health/ready')['status']=='ready':break
  except (OSError,urllib.error.URLError):pass
  time.sleep(.5)
 else:raise AssertionError('Container not ready')
 payload=api('/api/v1/samples/CardTransaction.v2');payload['transactionId']='container-proof-'+uuid.uuid4().hex
 api('/api/v1/publish',{'messages':[payload]})
 deadline=time.monotonic()+30
 while time.monotonic()<deadline:
  snapshot=api('/api/v1/state')
  if snapshot['metrics']['currentBatchRows']==6:break
  time.sleep(.5)
 else:raise AssertionError('Container did not persist published message')
 subprocess.run(['docker','exec',name,'dcs-log-writer','healthcheck'],check=True)
 assert snapshot['metrics']['persistedMsgs']==0
 subprocess.run(['docker','stop','--timeout','20',name],check=True)
 inspect=json.loads(subprocess.check_output(['docker','inspect',name]))[0]
 logs=subprocess.check_output(['docker','logs',name],stderr=subprocess.STDOUT).decode()
 pathlib.Path('artifacts/container-proof.log').write_text(logs,encoding='utf8')
 assert inspect['State']['ExitCode']==0,inspect['State']
 assert 'Pipeline drained, SQL flushed, durable offsets committed' in logs
 assert 'trigger=SHUTDOWN_DRAIN' in logs and '6 rows' in logs
 query="SET NOCOUNT ON; SELECT (SELECT COUNT(*) FROM dbo.CardTransactions WHERE external_txn_id=N'"+payload['transactionId']+"'), (SELECT COUNT(*) FROM dbo.Payments p JOIN dbo.CardTransactions t ON t.transaction_id=p.transaction_id WHERE t.external_txn_id=N'"+payload['transactionId']+"'), (SELECT COUNT(*) FROM dbo.Beneficiaries b JOIN dbo.Payments p ON p.payment_id=b.payment_id JOIN dbo.CardTransactions t ON t.transaction_id=p.transaction_id WHERE t.external_txn_id=N'"+payload['transactionId']+"');"
 counts=subprocess.check_output(['docker','compose','exec','-T','sql','bash','-c','/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d DcsDemo -h -1 -W -Q "$1"','proof',query]).decode().split()
 assert counts==['1','2','3'],counts

 pathlib.Path('artifacts/container-proof.log').write_text(logs,encoding='utf8')
 evidence={'image':image,'ready':True,'published':payload['transactionId'],'bufferedRowsAtSignal':snapshot['metrics']['currentBatchRows'],'shutdownFlushVerified':'trigger=SHUTDOWN_DRAIN' in logs,'exitCode':inspect['State']['ExitCode'],'sigtermDrainVerified':True,'sqlRows':{'transactions':1,'payments':2,'beneficiaries':3}}
 pathlib.Path('artifacts/container-proof.json').write_text(json.dumps(evidence,indent=2),encoding='utf8')
 print(json.dumps(evidence,indent=2))
finally:subprocess.run(['docker','rm','-f',name],check=False)
