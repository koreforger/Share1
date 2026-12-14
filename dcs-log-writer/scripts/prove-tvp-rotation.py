"""Native scalar roundtrip and externally managed dead-letter segment proof.
Requires initialized Compose dependencies and target/debug/dcs-log-writer.exe.
Runs a separate instance on 8085; preserves test rows and evidence.
"""
import json
import os
import pathlib
import shutil
import subprocess
import time
import urllib.error
import urllib.request
import uuid

run = uuid.uuid4().hex
root = pathlib.Path('artifacts/tvp-rotation', run).resolve()
config = root / 'config'
data = root / 'data'
archive = root / 'external-archive'
for folder in [config, data, archive]:
    folder.mkdir(parents=True, exist_ok=True)


def sql(query):
    return subprocess.check_output(['docker', 'compose', 'exec', '-T', 'sql', 'bash', '-c',
        '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d DcsDemo -h -1 -W -Q "$1"',
        'proof', 'SET NOCOUNT ON; ' + query]).decode().strip()


def api(path, body=None):
    request = urllib.request.Request('http://127.0.0.1:8085' + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={'Content-Type': 'application/json'})
    return json.load(urllib.request.urlopen(request, timeout=10))


def wait(check, seconds=45):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        try:
            result = check()
            if result:
                return result
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(.25)
    raise AssertionError('Timed out waiting for proof condition')


sql("""
IF TYPE_ID('dbo.NativeValueProofTvp') IS NULL EXEC('CREATE TYPE dbo.NativeValueProofTvp AS TABLE (
 Id bigint NOT NULL, TestId nvarchar(100) NOT NULL, ExactAmount decimal(38,4) NOT NULL,
 TinyFraction decimal(38,38) NOT NULL, Enabled bit NOT NULL, SmallValue int NOT NULL,
 OptionalNumber bigint NULL, DayValue date NOT NULL, LocalTime datetime2(7) NOT NULL,
 ZonedTime datetimeoffset(7) NOT NULL, UnicodeValue nvarchar(max) NOT NULL, AsciiValue varchar(max) NOT NULL)');
IF OBJECT_ID('dbo.NativeValueProof') IS NULL CREATE TABLE dbo.NativeValueProof (
 Id bigint NOT NULL PRIMARY KEY, TestId nvarchar(100) NOT NULL,
 ExactAmount decimal(38,4) NOT NULL, TinyFraction decimal(38,38) NOT NULL,
 Enabled bit NOT NULL, SmallValue int NOT NULL, OptionalNumber bigint NULL,
 DayValue date NOT NULL, LocalTime datetime2(7) NOT NULL, ZonedTime datetimeoffset(7) NOT NULL,
 UnicodeValue nvarchar(max) NOT NULL, AsciiValue varchar(max) NOT NULL);
""")
sql("EXEC(N'CREATE OR ALTER PROCEDURE dbo.IngestNativeValueProof @values dbo.NativeValueProofTvp READONLY AS BEGIN SET NOCOUNT ON; INSERT dbo.NativeValueProof SELECT * FROM @values; END')")
doc = json.loads(pathlib.Path('config/service.json').read_text(encoding='utf8'))
doc['runtime'].update(keyMode='sql_emergency_block', topic='tvp.rotation.' + run,
    consumerGroup='tvp-rotation-' + run, deadLetterMaxFileBytes=1024,
    minBatchSize=100, maxBatchWaitMs=120)
types = {'Id': 'bigint', 'TestId': 'nvarchar(100)', 'ExactAmount': 'decimal(38,4)',
    'TinyFraction': 'decimal(38,38)', 'Enabled': 'bit', 'SmallValue': 'int',
    'OptionalNumber': 'bigint', 'DayValue': 'date', 'LocalTime': 'datetime2',
    'ZonedTime': 'datetimeoffset', 'UnicodeValue': 'nvarchar(max)', 'AsciiValue': 'varchar(max)'}
doc['mappings'].append({'id': 'native_value_proof', 'type': 'native.values.v1',
    'description': 'Native scalar wire proof', 'mode': 'dynamic',
    'doNotStorePath': '$.DoNotStore', 'storedProc': 'dbo.IngestNativeValueProof',
    'rules': {'entities': [{'table': 'dbo.NativeValueProof', 'tvpType': 'dbo.NativeValueProofTvp',
        'parameter': 'values', 'source': '$', 'assignKeyAs': 'id', 'parentKeyRef': None,
        'columns': {name: '@key:id' if name == 'Id' else '$.' + name for name in types},
        'columnTypes': types, 'nullable': ['OptionalNumber']}]}})
(config / 'service.json').write_text(json.dumps(doc), encoding='utf8')
subprocess.run(['docker', 'compose', 'exec', '-T', 'kafka', 'kafka-topics',
    '--bootstrap-server', 'kafka:9092', '--create', '--topic', doc['runtime']['topic'],
    '--partitions', '1', '--replication-factor', '1'], check=True, capture_output=True)
env = {**os.environ, 'HTTP_BIND': '127.0.0.1:8085', 'API_TOKEN': '',
    'CONFIG_DIR': str(config), 'DATA_DIR': str(data)}
proc = None
log = open(root / 'service.log', 'w', encoding='utf8')


def start():
    process = subprocess.Popen(['target/debug/dcs-log-writer.exe', 'serve'], env=env,
        stdout=log, stderr=subprocess.STDOUT,
        creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
    try:
        # Forced Windows process termination leaves a broker session to expire.
        wait(lambda: api('/health/ready')['status'] == 'ready', seconds=100)
    except Exception:
        process.terminate()
        process.wait(timeout=15)
        raise
    return process


try:
    proc = start()
    assert 'native TDS TVP' in api('/api/v1/capabilities')['sqlTransport']
    payload = {'type': 'native.values.v1', 'DoNotStore': False, 'TestId': run,
        'ExactAmount': '9999999999999999999999999999999999.1234',
        'TinyFraction': '0.' + '0' * 37 + '1', 'Enabled': True, 'SmallValue': -2147483648,
        'OptionalNumber': None, 'DayValue': '0001-01-01',
        'LocalTime': '2026-12-08T10:20:30.1234567+02:00',
        'ZonedTime': '2026-12-08T10:20:30.1234567+02:00',
        'UnicodeValue': 'é😀' * 2500, 'AsciiValue': 'x' * 9000}
    api('/api/v1/publish', {'messages': [payload]})
    wait(lambda: api('/api/v1/state')['metrics']['persistedMsgs'] == 1)
    check = sql(f"""SELECT COUNT(*) FROM dbo.NativeValueProof WHERE TestId=N'{run}'
      AND ExactAmount=CAST('9999999999999999999999999999999999.1234' AS decimal(38,4))
      AND TinyFraction=CAST('0.{('0'*37)}1' AS decimal(38,38))
      AND Enabled=1 AND SmallValue=-2147483648 AND OptionalNumber IS NULL
      AND DayValue=CAST('0001-01-01' AS date)
      AND LocalTime=CAST('2026-12-08T08:20:30.1234567' AS datetime2(7))
      AND ZonedTime=CAST('2026-12-08T10:20:30.1234567+02:00' AS datetimeoffset(7))
      AND DATEPART(TZOFFSET,ZonedTime)=120
      AND DATALENGTH(UnicodeValue)=15000 AND DATALENGTH(AsciiValue)=9000;""")
    assert check == '1', check
    bad = [{'type': 'native.values.v1', 'DoNotStore': False, 'TestId': run + '-bad-' + str(i)} for i in range(10)]
    api('/api/v1/publish', {'messages': bad})
    wait(lambda: len(api('/api/v1/deadletters')['items']) == 10)
    closed = list(data.glob('deadletters.closed.*.jsonl'))
    assert closed, 'No rotated segments'
    records = []
    for file in closed:
        assert file.stat().st_size <= 1024
        records.extend(json.loads(line) for line in file.read_text(encoding='utf8').splitlines())
        shutil.move(str(file), str(archive / file.name))
    records.extend(json.loads(line) for line in (data / 'deadletters.active.jsonl').read_text(encoding='utf8').splitlines())
    assert len(records) == 10 and len({r['offset'] for r in records}) == 10
    delivery = api('/api/v1/publish', {'messages': [{'type': 'native.values.v1', 'DoNotStore': False, 'TestId': run + '-after-move'}]})['deliveries'][0]
    wait(lambda: len(api('/api/v1/deadletters')['items']) == 11)
    coordinate = delivery['topic'] + ':' + str(delivery['partition'])
    wait(lambda: int(api('/api/v1/state')['committedOffsets'].get(coordinate, '-1')) >= int(delivery['offset']) + 1)
    active_ids = [json.loads(line)['id'] for line in (data / 'deadletters.active.jsonl').read_text(encoding='utf8').splitlines()]
    proc.terminate()
    proc.wait(timeout=15)
    proc = start()
    assert sorted(item['id'] for item in api('/api/v1/deadletters')['items']) == sorted(active_ids)
    evidence = {'nativeTvpScalarRoundtrip': True, 'decimal38Exact': True, 'nullableAndUnicodeMax': True,
        'dateAndOffsetPrecision': True, 'rotationLimitBytes': 1024, 'closedFilesMovedWhileRunning': len(closed),
        'rejectionsPreservedBeforeMove': 10, 'appendAfterExternalMove': True,
        'activeOnlyRestartRecovery': True, 'directory': str(root)}
    pathlib.Path('artifacts/tvp-rotation-proof.json').write_text(json.dumps(evidence, indent=2), encoding='utf8')
    print(json.dumps(evidence, indent=2))
finally:
    if proc is not None:
        proc.terminate()
        proc.wait(timeout=15)
    log.close()
