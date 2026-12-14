"""Isolated certificate-authenticated Kafka proof. Requires Compose SQL and Kafka images.
Run: python scripts/prove-mtls.py (build dcs-log-writer:tls first).
Only containers created by this script are removed. Test certificates remain in artifacts.
"""
import json
import os
import pathlib
import subprocess
import time
import urllib.error
import urllib.request
import uuid

suffix = uuid.uuid4().hex[:8]
root = pathlib.Path('artifacts/mtls-proof', suffix).resolve()
root.mkdir(parents=True, exist_ok=True)
broker = 'mtls-broker-' + suffix
app = 'mtls-app-' + suffix
network = 'dcs-log-writer_default'
image = 'dcs-log-writer:tls'
token = 'isolated-mtls-proof-token-123456'
topic = 'mtls.proof.' + suffix


def docker(*args, **kwargs):
    return subprocess.check_output(['docker', *args], stderr=subprocess.STDOUT, **kwargs).decode()


def api(path, body=None):
    request = urllib.request.Request('http://127.0.0.1:8083' + path,
        headers={'Authorization': 'Bearer ' + token, 'Content-Type': 'application/json'},
        data=json.dumps(body).encode() if body is not None else None)
    return json.load(urllib.request.urlopen(request, timeout=5))


try:
    # Use tools already shipped in the pinned broker image; no host OpenSSL dependency.
    docker('run', '--rm', '-u', '0', '-v', str(root) + ':/proof', '--entrypoint', 'bash',
        'confluentinc/cp-kafka:7.6.1', '-ec', '''
cd /proof
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=ProofCA -keyout ca.key -out ca.pem
openssl req -newkey rsa:2048 -nodes -subj /CN=broker -keyout broker.key -out broker.csr
printf 'subjectAltName=DNS:mtls-broker\nextendedKeyUsage=serverAuth\n' > broker.ext
openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile broker.ext -out broker.pem
openssl pkcs12 -export -in broker.pem -inkey broker.key -certfile ca.pem -name broker -passout pass:proof-password -out broker.p12
keytool -importcert -noprompt -alias ca -file ca.pem -keystore truststore.jks -storepass proof-password
openssl req -newkey rsa:2048 -nodes -subj /CN=pulsebridge -keyout client.key -out client.csr
printf 'extendedKeyUsage=clientAuth\n' > client.ext
openssl x509 -req -in client.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile client.ext -out client.pem
chmod 644 *.pem *.key *.p12 *.jks
'''.replace('truststore.jks', 'truststore-' + suffix + '.jks'))
    properties = f'''process.roles=broker,controller
node.id=1
controller.quorum.voters=1@mtls-broker:9093
listeners=SSL://:9092,CONTROLLER://:9093
advertised.listeners=SSL://mtls-broker:9092
listener.security.protocol.map=SSL:SSL,CONTROLLER:PLAINTEXT
inter.broker.listener.name=SSL
controller.listener.names=CONTROLLER
log.dirs=/tmp/kraft-logs
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
ssl.keystore.type=PKCS12
ssl.keystore.location=/proof/broker.p12
ssl.keystore.password=proof-password
ssl.key.password=proof-password
ssl.truststore.location=/proof/truststore-{suffix}.jks
ssl.truststore.password=proof-password
ssl.client.auth=required
security.protocol=SSL
ssl.endpoint.identification.algorithm=https
'''
    (root / 'broker.properties').write_text(properties, encoding='utf8')
    # Broker's own TLS connection also needs clientAuth usage.
    docker('run', '--rm', '-u', '0', '-v', str(root) + ':/proof', '--entrypoint', 'bash',
        'confluentinc/cp-kafka:7.6.1', '-ec', '''cd /proof
printf 'subjectAltName=DNS:mtls-broker\nextendedKeyUsage=serverAuth,clientAuth\n' > broker.ext
openssl x509 -req -in broker.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile broker.ext -out broker.pem
openssl pkcs12 -export -in broker.pem -inkey broker.key -certfile ca.pem -name broker -passout pass:proof-password -out broker.p12
chmod 644 broker.p12
''')
    docker('run', '-d', '--name', broker, '--network', network, '--network-alias', 'mtls-broker',
        '-v', str(root) + ':/proof:ro', '--entrypoint', 'bash', 'confluentinc/cp-kafka:7.6.1',
        '-ec', 'kafka-storage format -t MkU3OEVBNTcwNTJENDM2Qk -c /proof/broker.properties && exec kafka-server-start /proof/broker.properties')
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        try:
            docker('exec', broker, 'kafka-topics', '--bootstrap-server', 'mtls-broker:9092',
                '--command-config', '/proof/broker.properties', '--create', '--if-not-exists',
                '--topic', topic, '--partitions', '1', '--replication-factor', '1', timeout=15)
            break
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
            time.sleep(1)
    else:
        raise AssertionError('TLS broker did not initialize')
    config = root / 'config'
    config.mkdir(exist_ok=True)
    docker('run', '--rm', '-v', str(config) + ':/config', '-e', 'CONFIG_DIR=/config', image, 'validate')
    doc = json.loads((config / 'service.json').read_text(encoding='utf8'))
    settings = {'security.protocol': 'SSL', 'ssl.ca.location': '/proof/ca.pem',
        'ssl.certificate.location': '/proof/client.pem', 'ssl.key.location': '/proof/client.key',
        'enable.ssl.certificate.verification': 'true', 'ssl.endpoint.identification.algorithm': 'https'}
    doc['runtime'].update(brokers='mtls-broker:9092', topic=topic, consumerGroup='mtls-' + suffix,
        keyMode='sql_emergency_block', kafkaSettings=settings,
        sqlConnString='Server=sql,1433;Database=DcsDemo;User Id=sa;TrustServerCertificate=true;')
    (config / 'service.json').write_text(json.dumps(doc), encoding='utf8')
    sql_password = docker('compose', 'exec', '-T', 'sql', 'printenv', 'MSSQL_SA_PASSWORD').strip()
    docker('run', '-d', '--name', app, '--network', network, '-p', '127.0.0.1:8083:8080',
        '-v', str(root) + ':/proof:ro', '-v', str(config) + ':/config', '-e', 'CONFIG_DIR=/config',
        '-e', 'DATA_DIR=/data', '-e', 'HTTP_BIND=0.0.0.0:8080', '-e', 'API_TOKEN=' + token,
        '-e', 'SQL_PASSWORD', image, env={**os.environ, 'SQL_PASSWORD': sql_password})
    deadline = time.monotonic() + 100
    while time.monotonic() < deadline:
        try:
            if api('/health/ready')['status'] == 'ready':
                break
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(1)
    else:
        raise AssertionError('mTLS service not ready')
    payload = api('/api/v1/samples/demo.transaction.v1')
    payload['event_id'] = 'mtls-' + suffix
    api('/api/v1/publish', {'messages': [payload]})
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        state = api('/api/v1/state')
        if state['metrics']['persistedMsgs'] == 1:
            break
        time.sleep(.5)
    else:
        raise AssertionError('Authenticated consumer did not persist message')
    # No certificate: native client must fail authentication, even with the trusted CA.
    bad = json.loads(json.dumps(doc))
    for key in ['ssl.certificate.location', 'ssl.key.location']:
        del bad['runtime']['kafkaSettings'][key]
    bad_config = root / 'no-client'
    bad_config.mkdir(exist_ok=True)
    (bad_config / 'service.json').write_text(json.dumps(bad), encoding='utf8')
    rejected = subprocess.run(['docker', 'run', '--rm', '--network', network, '-v', str(root) + ':/proof:ro',
        '-v', str(bad_config) + ':/config:ro', '-e', 'CONFIG_DIR=/config', image, 'publish', 'rejected', '1'],
        capture_output=True, text=True, timeout=40)
    assert rejected.returncode != 0, 'Broker accepted a client without a certificate'
    (root / 'missing-client-certificate.log').write_text(rejected.stdout + rejected.stderr, encoding='utf8')
    broker_log = docker('logs', broker)
    assert 'Failed authentication' in broker_log and 'SSL handshake failed' in broker_log
    query = "SET NOCOUNT ON; SELECT COUNT(*) FROM dbo.Transactions WHERE EventId=N'mtls-" + suffix + "';"
    count = docker('compose', 'exec', '-T', 'sql', 'bash', '-c',
        '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -b -d DcsDemo -h -1 -W -Q "$1"', 'proof', query).strip()
    assert count == '1', count
    evidence = {'mutualTlsRequired': True, 'producerAuthenticated': True, 'consumerAuthenticated': True,
        'sqlRows': 1, 'missingClientCertificateRejected': True, 'hostnameVerification': True,
        'image': docker('image', 'inspect', image, '--format', '{{.Id}}').strip()}
    pathlib.Path('artifacts/mtls-proof.json').write_text(json.dumps(evidence, indent=2), encoding='utf8')
    print(json.dumps(evidence, indent=2))
finally:
    for name in [app, broker]:
        result = subprocess.run(['docker', 'logs', name], capture_output=True)
        (root / (name + '.log')).write_bytes(result.stdout + result.stderr)
        subprocess.run(['docker', 'rm', '-f', name], capture_output=True)
