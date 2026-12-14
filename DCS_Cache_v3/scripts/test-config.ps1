#requires -Version 5.1
[CmdletBinding()]
param([string]$ServerExecutable)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
if(-not $ServerExecutable){$ServerExecutable=Join-Path $root 'target/debug/dcs-cache-service.exe'}
$directory=Join-Path $root ('.local/config-validation-test-'+[guid]::NewGuid().ToString('N'))
[void][IO.Directory]::CreateDirectory($directory)
$missing=Join-Path $directory 'must not be created'
$saved=@{};foreach($entry in Get-ChildItem Env:DCS_*){$saved[$entry.Name]=$entry.Value;[Environment]::SetEnvironmentVariable($entry.Name,$null)}
$marker='synthetic-secret-'+[guid]::NewGuid().ToString('N')
$passed=0;$failed=0;$listener=$null
function Assert($Condition,[string]$Message){if(-not $Condition){throw $Message}}
function Invoke-Check([string]$Name,[string[]]$Arguments,[bool]$Success){
    $argumentsText=@($Arguments|ForEach-Object{
        if($_.Contains('"') -or $_.Contains([char]13) -or $_.Contains([char]10)){throw 'Invalid fixture argument.'}
        $trailing=[regex]::Match($_,'\\+$').Value
        '"'+$_+$trailing+'"'
    }) -join ' '
    $stdout=Join-Path $directory ($Name+'.out');$stderr=Join-Path $directory ($Name+'.err')
    $start=New-Object Diagnostics.ProcessStartInfo
    $start.FileName=$ServerExecutable;$start.Arguments=$argumentsText;$start.WorkingDirectory=$root
    $start.UseShellExecute=$false;$start.CreateNoWindow=$true;$start.RedirectStandardOutput=$true;$start.RedirectStandardError=$true
    $process=New-Object Diagnostics.Process;$process.StartInfo=$start
    [void]$process.Start()
    $outputTask=$process.StandardOutput.ReadToEndAsync();$errorTask=$process.StandardError.ReadToEndAsync()
    try{
        if(-not $process.WaitForExit(15000)){Stop-Process -Id $process.Id;$process.WaitForExit();throw 'Configuration check exceeded15s.'}
        $output=$outputTask.GetAwaiter().GetResult();$errors=$errorTask.GetAwaiter().GetResult()
        [IO.File]::WriteAllText($stdout,$output);[IO.File]::WriteAllText($stderr,$errors)
        Assert (($process.ExitCode -eq 0) -eq $Success) ('Unexpected validation outcome: '+$Name)
        Assert (-not ($output+$errors).Contains($marker)) 'Configuration output exposed a secret.'
        Assert (-not (Test-Path -LiteralPath $missing)) 'Configuration validation created its snapshot root.'
        if($Success){return $output|ConvertFrom-Json}
    }finally{$process.Dispose()}
}
function Test([string]$Name,[scriptblock]$Action){
    try{& $Action;$script:passed++;Write-Output ('PASS '+$Name)}
    catch{$script:failed++;Write-Output ('FAIL '+$Name+': '+$_.Exception.Message);Write-Output $_.ScriptStackTrace}
}
try{
    $listener=New-Object Net.Sockets.TcpListener([Net.IPAddress]::Loopback,0);$listener.Start()
    $port=$listener.LocalEndpoint.Port
    $common=@('--validate-config','--require-absolute-paths','--listen',('127.0.0.1:'+$port),'--data-dir',(Join-Path $root 'data'),'--snapshot-root',$missing)
    $env:DCS_ADMIN_TOKEN=$marker
    Test 'offline validation redacts secrets and succeeds while the requested listener port is occupied' {
        $answer=Invoke-Check 'valid-file' $common $true
        Assert ($answer.configuration_valid -and $answer.paths_absolute -and -not $answer.sql_configured) 'Missing validation summary.'
        Assert (-not $answer.source_content_validated -and -not $answer.service_account_permissions_validated) 'Offline check must not claim unperformed checks.'
    }
    Test 'SQL syntax validation does not connect or disclose credentials' {
        $env:DCS_SQL_CONNECTION='Server=tcp:127.0.0.1,1;Database=NotUsed;User ID=placeholder;Password='+$marker+';Encrypt=true;TrustServerCertificate=false'
        try{$answer=Invoke-Check 'valid-sql' $common $true;Assert ($answer.sql_configured -and -not $answer.sql_connectivity_validated) 'SQL validation scope is incorrect.'}
        finally{$env:DCS_SQL_CONNECTION=$null}
    }
    Test 'dataset overrides survive offline validation and reject unknown IDs or unsafe limits' {
        $env:DCS_RUNTIME_POLICY='{"resource_classes":{"small":{"max_build_memory_bytes":1048576}},"dataset_overrides":{"1":{"resource_class":"small","desired_freshness_seconds":60,"source_timeout_seconds":7,"retention_seconds":90}}}'
        try{
            $answer=Invoke-Check 'dataset-overrides' $common $true
            Assert ($answer.runtime_policy.dataset_overrides.'1'.source_timeout_seconds -eq 7) 'Dataset source deadline was lost.'
            Assert ($answer.runtime_policy.resource_classes.small.max_build_memory_bytes -eq 1048576) 'Resource class memory budget was lost.'
            foreach($invalid in @('{"dataset_overrides":{"999":{"retention_seconds":90}}}','{"dataset_overrides":{"1":{"retention_seconds":1}}}','{"dataset_overrides":{"1":{"desired_freshness_seconds":0}}}','{"dataset_overrides":{"1":{"resource_class":"undefined"}}}','{"resource_classes":{"small":{"max_build_memory_bytes":1024}}}')){
                $env:DCS_RUNTIME_POLICY=$invalid
                $null=Invoke-Check ('dataset-invalid-'+[guid]::NewGuid().ToString('N')) $common $false
            }
        }finally{$env:DCS_RUNTIME_POLICY=$null}
    }
    Test 'dataset enablement requires optional readiness for file and SQL profiles' {
        try{
            $env:DCS_RUNTIME_POLICY='{"dataset_overrides":{"1":{"enabled":false,"readiness_required":false}}}'
            $answer=Invoke-Check 'disabled-optional-file' $common $true
            Assert (-not $answer.runtime_policy.dataset_overrides.'1'.enabled) 'Disabled override was lost.'
            $env:DCS_SQL_CONNECTION='Server=tcp:127.0.0.1,1;Database=NotUsed;User ID=placeholder;Password='+$marker+';Encrypt=true;TrustServerCertificate=false'
            $answer=Invoke-Check 'disabled-optional-sql' $common $true
            Assert $answer.sql_configured 'SQL policy was not validated.'
            $env:DCS_SQL_CONNECTION=$null
            $env:DCS_RUNTIME_POLICY='{"dataset_overrides":{"1":{"enabled":false}}}'
            $null=Invoke-Check 'disabled-required-rejected' $common $false
            $env:DCS_RUNTIME_POLICY='{"dataset_overrides":{"1":{"enabled":false,"readiness_required":false},"2":{"enabled":false,"readiness_required":false},"3":{"enabled":false,"readiness_required":false}}}'
            $null=Invoke-Check 'all-disabled-rejected' $common $false
        }finally{$env:DCS_RUNTIME_POLICY=$null;$env:DCS_SQL_CONNECTION=$null}
    }
    Test 'per-instance profile ignores ambient configuration by default and CLI overrides its fields' {
        $serviceProfile=Join-Path $directory 'service.json'
        @{format_version=1;node_id='cache-file';listen=('127.0.0.1:'+$port);data_dir=(Join-Path $root 'data');snapshot_root=$missing;max_inflight=2}|ConvertTo-Json|Set-Content -LiteralPath $serviceProfile -Encoding UTF8
        # Windows PowerShell UTF8 writes a BOM; profile loading must accept it.
        $env:DCS_LISTEN='not-a-listener';$env:DCS_MAX_INFLIGHT='0';$env:DCS_NODE_ID='cache-env'
        try{
            $answer=Invoke-Check 'profile-default' @('--validate-config','--require-absolute-paths','--config-file',$serviceProfile) $true
            Assert ($answer.ignore_environment -and $answer.node_id -eq 'cache-file' -and -not $answer.admin_token_configured) 'Ambient environment unexpectedly replaced profile settings.'
            $answer=Invoke-Check 'profile-cli' @('--validate-config','--require-absolute-paths','--config-file',$serviceProfile,'--node-id','cache-cli') $true
            Assert ($answer.node_id -eq 'cache-cli') 'CLI must override profile fields.'
        }finally{$env:DCS_LISTEN=$null;$env:DCS_MAX_INFLIGHT=$null;$env:DCS_NODE_ID=$null}
    }
    Test 'profile rejects plaintext credentials and incomplete TLS configuration' {
        $serviceProfile=Join-Path $directory 'bad-profile.json'
        @{format_version=1;sql_connection=$marker}|ConvertTo-Json|Set-Content -LiteralPath $serviceProfile -Encoding UTF8
        $null=Invoke-Check 'profile-plaintext' ($common+@('--config-file',$serviceProfile)) $false
        @{format_version=1;tls_cert=(Join-Path $directory 'missing.pem')}|ConvertTo-Json|Set-Content -LiteralPath $serviceProfile -Encoding UTF8
        $null=Invoke-Check 'profile-tls-pair' ($common+@('--config-file',$serviceProfile)) $false
        Assert (([IO.File]::ReadAllText((Join-Path $directory 'profile-tls-pair.err'))).Contains('TLS certificate and private key must be configured together')) 'TLS pair validation was not reached.'
    }
    Test 'PS5.1 machine-DPAPI credentials interoperate with Rust and retain restricted ACLs' {
        $secretFile=Join-Path $directory 'protected/service.dpapi'
        $secure=ConvertTo-SecureString $marker -AsPlainText -Force
        $null=& (Join-Path $PSScriptRoot 'protect-service-secrets.ps1') -Path $secretFile -ServiceIdentity 'S-1-5-19' -Secrets @{reader_token=$secure;sql_connection=('Server=tcp:127.0.0.1,1;Database=NotUsed;User ID=placeholder;Password='+$marker+';Encrypt=true;TrustServerCertificate=false')}
        Assert (-not ([IO.File]::ReadAllText($secretFile)).Contains($marker)) 'Protected file contains plaintext.'
        $acl=Get-Acl -LiteralPath $secretFile
        Assert $acl.AreAccessRulesProtected 'Secret file inherited unrelated ACLs.'
        $allowed=@([Security.Principal.WindowsIdentity]::GetCurrent().User.Value,'S-1-5-18','S-1-5-32-544','S-1-5-19')
        foreach($rule in $acl.Access){
            $sid=$rule.IdentityReference.Translate([Security.Principal.SecurityIdentifier]).Value
            Assert ($allowed -contains $sid) 'Unexpected identity can access the protected file.'
            if($sid -eq 'S-1-5-19'){Assert (($rule.FileSystemRights -band [Security.AccessControl.FileSystemRights]::Write) -eq 0) 'Service identity must not write its secret file.'}
        }
        $env:DCS_SECRET_FILE=$secretFile
        try{
            $answer=Invoke-Check 'protected-secrets' $common $true
            Assert ($answer.secret_file_configured -and $answer.reader_token_configured -and $answer.sql_configured) 'Protected credentials were not loaded.'
            $env:DCS_READER_TOKEN='   '
            $null=Invoke-Check 'environment-override' $common $false
        }finally{$env:DCS_SECRET_FILE=$null;$env:DCS_READER_TOKEN=$null}
    }
    Test 'corrupt protected files fail closed without exposing plaintext or creating state' {
        $secretFile=Join-Path $directory 'protected/corrupt.dpapi'
        [IO.File]::WriteAllText($secretFile,'DCS-DPAPI-1:00010203')
        $env:DCS_SECRET_FILE=$secretFile
        try{$null=Invoke-Check 'corrupt-secret' $common $false}finally{$env:DCS_SECRET_FILE=$null}
    }
    Test 'protected reader/admin credentials authenticate a real owned HTTP fixture' {
        $secretFile=Join-Path $directory 'protected/live.dpapi'
        $readerToken=$marker+'-reader';$adminToken=$marker+'-admin'
        $null=& (Join-Path $PSScriptRoot 'protect-service-secrets.ps1') -Path $secretFile -ServiceIdentity 'S-1-5-19' -Secrets @{reader_token=(ConvertTo-SecureString $readerToken -AsPlainText -Force);admin_token=(ConvertTo-SecureString $adminToken -AsPlainText -Force)}
        $portProbe=New-Object Net.Sockets.TcpListener([Net.IPAddress]::Loopback,0);$portProbe.Start();$livePort=$portProbe.LocalEndpoint.Port;$portProbe.Stop()
        $env:DCS_SECRET_FILE=$secretFile;$env:DCS_ADMIN_TOKEN=$null
        $server=$null;$stdout=Join-Path $directory 'live.out';$stderr=Join-Path $directory 'live.err'
        try{
            $server=Start-Process -FilePath $ServerExecutable -ArgumentList @('--listen',('127.0.0.1:'+$livePort),'--data-dir',('"'+(Join-Path $root 'data')+'"'),'--snapshot-root',('"'+(Join-Path $directory 'live snapshots')+'"'),'--require-absolute-paths','--refresh-seconds','0') -WorkingDirectory $root -WindowStyle Hidden -PassThru -RedirectStandardOutput $stdout -RedirectStandardError $stderr
            $ready=$false
            foreach($attempt in 1..50){
                if($server.HasExited){throw 'Protected credential fixture exited.'}
                try{$answer=Invoke-RestMethod ('http://127.0.0.1:'+$livePort+'/health/ready') -Headers @{Authorization=('Bearer '+$readerToken)} -TimeoutSec 1;if($answer.status -eq 'ready'){$ready=$true;break}}
                catch{Start-Sleep -Milliseconds 100}
            }
            Assert $ready 'Protected reader credential did not authenticate.'
            $denied=0
            try{$null=Invoke-RestMethod ('http://127.0.0.1:'+$livePort+'/health/ready') -TimeoutSec 1}catch{$denied=[int]$_.Exception.Response.StatusCode}
            Assert ($denied -eq 401) 'Unauthenticated access must be denied.'
            $answer=Invoke-RestMethod ('http://127.0.0.1:'+$livePort+'/v1/admin/reload') -Method Post -ContentType 'application/json' -Body '{}' -Headers @{Authorization=('Bearer '+$adminToken)} -TimeoutSec 5
            Assert ($answer.generation -gt 1) 'Protected administrator credential did not activate a reload.'
        }finally{
            if($server -and -not $server.HasExited){Stop-Process -Id $server.Id;$server.WaitForExit()}
            $env:DCS_SECRET_FILE=$null;$env:DCS_ADMIN_TOKEN=$marker
        }
        foreach($file in @($stdout,$stderr)){Assert (-not ([IO.File]::ReadAllText($file)).Contains($marker)) 'Service logs exposed protected credential values.'}
    }
    Test 'invalid SQL syntax fails before creating a snapshot root' {
        $env:DCS_SQL_CONNECTION='not an ado connection '+$marker
        try{$null=Invoke-Check 'invalid-sql' $common $false}finally{$env:DCS_SQL_CONNECTION=$null}
    }
    Test 'unknown policy fields fail before filesystem mutation' {
        $env:DCS_RUNTIME_POLICY='{"unknown_setting":true}'
        try{$null=Invoke-Check 'invalid-policy' $common $false}finally{$env:DCS_RUNTIME_POLICY=$null}
    }
    Test 'unsafe request deadline fails offline validation' {
        $env:DCS_REQUEST_TIMEOUT_SECONDS='0'
        try{$null=Invoke-Check 'invalid-deadline' $common $false}finally{$env:DCS_REQUEST_TIMEOUT_SECONDS=$null}
    }
    Test 'service preflight rejects relative paths' {
        $null=Invoke-Check 'relative-path' @('--validate-config','--require-absolute-paths','--snapshot-root','relative','--data-dir',(Join-Path $root 'data')) $false
    }
    Test 'UNC snapshot roots are rejected before network storage access' {
        $null=Invoke-Check 'unc-path' @('--validate-config','--require-absolute-paths','--snapshot-root','\\not-a-real-cache-host\snapshot','--data-dir',(Join-Path $root 'data')) $false
    }
    Test 'invalid TLS files fail offline validation' {
        $null=Invoke-Check 'tls-files' ($common+@('--tls-cert',(Join-Path $directory 'missing.pem'),'--tls-key',(Join-Path $directory 'missing.key'))) $false
    }
}finally{
    if($listener){$listener.Stop()}
    foreach($entry in Get-ChildItem Env:DCS_*){[Environment]::SetEnvironmentVariable($entry.Name,$null)}
    foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name])}
}
$result=@{Passed=$passed;Failed=$failed;PowerShellVersion=$PSVersionTable.PSVersion.ToString();EvidenceDirectory=$directory;Scope='offline validation and owned HTTP credentials fixture; no SCM installation or SQL connection';Utc=[DateTime]::UtcNow.ToString('o')}
$result|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
$result|ConvertTo-Json
if($failed -gt 0){exit 1}
