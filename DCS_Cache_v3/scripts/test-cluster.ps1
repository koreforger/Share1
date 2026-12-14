param([int]$PortA=17210,[int]$PortB=17211,[switch]$NoBuild,[switch]$FaultTests)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$cluster='test-'+[guid]::NewGuid().ToString('N')
$out=Join-Path $root ".local/$cluster"
New-Item -ItemType Directory -Path $out -Force|Out-Null
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secure)
$saved=@{};foreach($name in @('DCS_SQL_CONNECTION','DCS_ADMIN_TOKEN','DCS_REPLICATION_TOKEN','DCS_CLUSTER_NAME')){$saved[$name]=[Environment]::GetEnvironmentVariable($name)}
$a=$null;$b=$null;$account=-[long](Get-Random -Minimum 10000000 -Maximum 20000000)
try{
    if(-not $NoBuild){Push-Location $root;try{cargo build --release;if($LASTEXITCODE -ne 0){throw 'Build failed'}}finally{Pop-Location}}
    $env:DCS_SQL_CONNECTION="Server=tcp:127.0.0.1,11433;Database=DcsCache;User ID=sa;Password=$($credential.GetNetworkCredential().Password);Encrypt=true;TrustServerCertificate=true"
    $env:DCS_ADMIN_TOKEN=[Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
    $env:DCS_REPLICATION_TOKEN=$env:DCS_ADMIN_TOKEN;$env:DCS_CLUSTER_NAME=$cluster
    $headers=@{Authorization="Bearer $env:DCS_ADMIN_TOKEN"}
    function Start-Node([string]$node,[int]$port,[int]$peer){
        Start-Process -FilePath (Join-Path $root 'target/release/dcs-cache-service.exe') -ArgumentList @('--listen',"127.0.0.1:$port",'--node-id',$node,'--snapshot-root',('"'+(Join-Path $out $node)+'"'),'--advertise-url',"http://127.0.0.1:$port",'--peers',"http://127.0.0.1:$peer",'--refresh-seconds','0') -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput (Join-Path $out "$node.log") -RedirectStandardError (Join-Path $out "$node.err.log")
    }
    function Ready([int]$port){$watch=[Diagnostics.Stopwatch]::StartNew();while($watch.Elapsed.TotalSeconds -lt 45){try{return Invoke-RestMethod "http://127.0.0.1:$port/health/ready" -Headers $headers -TimeoutSec 2}catch{Start-Sleep -Milliseconds 200}};throw "Node $port did not become ready"}
    function Wait-Lookup([int]$port,[string]$expected){$watch=[Diagnostics.Stopwatch]::StartNew();while($watch.Elapsed.TotalSeconds -lt 30){$r=Invoke-RestMethod "http://127.0.0.1:$port/v1/wealth-clients/$account/exists" -Headers $headers -TimeoutSec 2;if($r.status -eq $expected){return $r};Start-Sleep -Milliseconds 200};throw "Node $port did not serve $expected"}
    $a=Start-Node 'a' $PortA $PortB;$first=Ready $PortA
    $b=Start-Node 'b' $PortB $PortA;$second=Ready $PortB
    if(-not $first.is_leader -or $second.is_leader -or $first.cluster_id -ne $second.cluster_id){throw 'Initial authority/replication failure'}
    $headers['Idempotency-Key']='cluster-create'
    $operation=Invoke-RestMethod "http://127.0.0.1:$PortB/v1/admin/datasets/1/items" -Method Post -Headers $headers -ContentType application/json -Body "{`"account_number`":$account}"
    $again=Invoke-RestMethod "http://127.0.0.1:$PortB/v1/admin/datasets/1/items" -Method Post -Headers $headers -ContentType application/json -Body "{`"account_number`":$account}"
    if($operation.operation_id -ne $again.operation_id){throw 'Forwarded idempotency failure'}
    $foundA=Wait-Lookup $PortA 'found';$foundB=Wait-Lookup $PortB 'found'
    if($foundA.generation -ne $foundB.generation){throw 'Replicated generation differs'}
    $visible=Invoke-RestMethod "http://127.0.0.1:$PortB/v1/admin/operations/$($operation.operation_id)" -Headers $headers
    if($visible.state -ne 'active' -or $visible.activation_generation -ne $foundB.generation){throw 'Exact operation activation generation was not reported'}
    Stop-Process -Id $a.Id;$a.WaitForExit()
    $watch=[Diagnostics.Stopwatch]::StartNew();do{Start-Sleep -Milliseconds 250;$promoted=Ready $PortB;if($watch.Elapsed.TotalSeconds -gt 25){throw 'Follower did not take over'}}while(-not $promoted.is_leader)
    if($promoted.epoch -le $first.epoch){throw 'Failover epoch did not advance'}
    $headers['Idempotency-Key']='cluster-delete'
    Invoke-RestMethod "http://127.0.0.1:$PortB/v1/admin/datasets/1/items" -Method Delete -Headers $headers -ContentType application/json -Body "{`"account_number`":$account}"|Out-Null
    $removed=Wait-Lookup $PortB 'not_found'
    $a=Start-Node 'a' $PortA $PortB;$rejoined=Ready $PortA
    $caughtUp=Wait-Lookup $PortA 'not_found'
    if($rejoined.is_leader){throw 'Restarted node unexpectedly preempted current writer'}
    $takeover=$watch.Elapsed.TotalSeconds
    $faults=@()
    if($FaultTests){
        foreach($p in @($a,$b)){Stop-Process -Id $p.Id;$p.WaitForExit()}
        foreach($node in @('a','b')){
            $nodeRoot=Join-Path $out $node;$head=Get-Content -LiteralPath (Join-Path $nodeRoot 'active.json') -Raw|ConvertFrom-Json
            $wealth=$head.snapshots|Where-Object dataset_id -eq 1
            [IO.File]::WriteAllText((Join-Path $nodeRoot $wealth.file),'simulated corrupt head')
        }
        $b=Start-Node 'b' $PortB $PortA;$recovered=Ready $PortB
        $watch.Restart();do{Start-Sleep -Milliseconds 200;$repaired=Ready $PortB;if($watch.Elapsed.TotalSeconds -gt 30){throw 'Lost committed head was not replaced'}}while($repaired.generation -le $removed.generation)
        Wait-Lookup $PortB 'not_found'|Out-Null;$faults+='corrupt committed head rebuilt at higher generation'
        docker stop -t 5 dcs-cache-v3-sql|Out-Null
        Stop-Process -Id $b.Id;$b.WaitForExit();$b=Start-Node 'b' $PortB $PortA
        $offline=Ready $PortB;$lookup=Wait-Lookup $PortB 'not_found'
        if(-not $lookup.freshness_unknown -or $offline.mutation_available){throw 'Offline freshness/write status incorrect'}
        $faults+='offline SQL restart served validated last good mappings with unknown freshness'
        docker start dcs-cache-v3-sql|Out-Null
        & (Join-Path $PSScriptRoot 'start-sql.ps1')|Out-Null
    }
    $report=@{Passed=$true;Cluster=$cluster;FirstEpoch=$first.epoch;PromotedEpoch=$promoted.epoch;InitialGeneration=$first.generation;CreatedGeneration=$foundB.generation;DeletedGeneration=$removed.generation;RejoinedGeneration=$caughtUp.generation;TakeoverSeconds=$takeover;Checks=@('snapshot replication','authenticated mutation forwarding','stable idempotency','lease expiry failover','higher epoch','SQL-first deletion','rejoin without preemption')+$faults}
    $report|ConvertTo-Json -Depth 6|Set-Content -LiteralPath (Join-Path $out 'result.json');$report|ConvertTo-Json -Depth 6
}finally{
    if($FaultTests){docker start dcs-cache-v3-sql *> $null}
    foreach($p in @($a,$b)){if($p -and -not $p.HasExited){Stop-Process -Id $p.Id;$p.WaitForExit()}}
    foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
}
