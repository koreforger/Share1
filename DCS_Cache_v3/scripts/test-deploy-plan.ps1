#requires -Version 5.1
param([string]$ServerExecutable)
$ErrorActionPreference='Stop'
$workspace=Split-Path -Parent $PSScriptRoot
if(-not $ServerExecutable){$ServerExecutable=Join-Path $workspace 'target/debug/dcs-cache-service.exe'}
$directory=Join-Path $workspace ('.local/deploy-plan-test-'+[guid]::NewGuid().ToString('N'))
[void][IO.Directory]::CreateDirectory($directory)
$install=Join-Path $directory 'install';$state=Join-Path $directory 'state'
$fixtureProfile=Join-Path $directory 'service.json'
@{format_version=1;ignore_environment=$true;service_account='NT AUTHORITY\LocalService';listen='127.0.0.1:17246';node_id='deployment-fixture';cluster_name='DEPLOYMENT-FIXTURE';refresh_seconds=0}|ConvertTo-Json|Set-Content -LiteralPath $fixtureProfile -Encoding UTF8
$passed=0;$failed=0
Import-Module (Join-Path $PSScriptRoot 'deployment/Dcs.Deployment.psm1') -Force
function Check($Condition,[string]$Message){if(-not $Condition){throw $Message}}
function Test([string]$Name,[scriptblock]$Action){
    try{& $Action;$script:passed++;Write-Output ('PASS '+$Name)}
    catch{$script:failed++;Write-Output ('FAIL '+$Name+': '+$_.Exception.Message);Write-Output $_.ScriptStackTrace}
}
function RecoveryFixture([bool]$Initial=$false){
    $old=[pscustomobject]@{Owner='DCS_CACHE_SERVICE_V1';ServiceName='DcsCache';ImagePath='old image';ContractSha256='same-contract';ServiceAccount='account'}
    $new=[pscustomobject]@{Owner='DCS_CACHE_SERVICE_V1';ServiceName='DcsCache';ImagePath='new image';ContractSha256='same-contract';ServiceAccount='account'}
    [pscustomobject]@{Owner='DCS_CACHE_SERVICE_V1';Action=$(if($Initial){'Install'}else{'Update'});Previous=$(if($Initial){$null}else{$old});Target=$new;WasRunning=$true}
}
Test 'pending recovery chooses previous/target deterministically and preserves running intent' {
    $journal=RecoveryFixture
    $plan=Get-DcsRecoveryPlan $journal 'new image' 'account' 'DCS_CACHE_SERVICE_V1'
    Check ($plan.Action -eq 'RestorePrevious' -and $plan.Target.ImagePath -eq 'old image' -and $plan.WasRunning) 'Wrong previous recovery.'
    $plan=Get-DcsRecoveryPlan $journal 'old image' 'account' 'DCS_CACHE_SERVICE_V1' -RecoveryTarget Target
    Check ($plan.Action -eq 'ActivateTarget' -and $plan.Target.ImagePath -eq 'new image') 'Wrong target recovery.'
}
Test 'failed initial recovery requires exact path and does not adopt another application' {
    $journal=RecoveryFixture $true
    $plan=Get-DcsRecoveryPlan $journal 'new image' 'account' ''
    Check ($plan.Action -eq 'RemoveFailedInitial' -and $plan.PreserveData) 'Expected safe failed-install removal plan.'
    $rejected=0
    foreach($case in @(@('unknown image','DCS_CACHE_SERVICE_V1'),@('new image','ANOTHER_APPLICATION'))){
        try{$null=Get-DcsRecoveryPlan $journal $case[0] 'account' $case[1]}catch{$rejected++}
    }
    Check ($rejected -eq 2) 'Recovery accepted unowned SCM state.'
}
Test 'recovery refuses schema/account changes before any mutation' {
    $journal=RecoveryFixture;$journal.Previous.ContractSha256='other-contract';$rejected=0
    try{$null=Get-DcsRecoveryPlan $journal 'new image' 'account' 'DCS_CACHE_SERVICE_V1'}catch{$rejected++}
    $journal=RecoveryFixture
    try{$null=Get-DcsRecoveryPlan $journal 'new image' 'another-account' 'DCS_CACHE_SERVICE_V1'}catch{$rejected++}
    Check ($rejected -eq 2) 'Unsafe recovery accepted.'
}
Test 'deployment Plan validates the native profile without SCM or install/state mutation' {
    $plan=& (Join-Path $PSScriptRoot 'deploy-cache.ps1') -Action Plan -InstallRoot $install -StateRoot $state -SourceExecutable $ServerExecutable -ConfigFile $fixtureProfile -SourceDataDirectory (Join-Path $workspace 'data')
    Check (-not $plan.Applied -and $plan.ContractSha256 -match '^[0-9a-f]{64}$') 'Missing native deployment plan/fingerprint.'
    Check (-not (Test-Path -LiteralPath $install) -and -not (Test-Path -LiteralPath $state)) 'Planning mutated deployment directories.'
}
Test 'WhatIf leaves install/state roots untouched' {
    $plan=& (Join-Path $PSScriptRoot 'deploy-cache.ps1') -Action Install -InstallRoot $install -StateRoot $state -SourceExecutable $ServerExecutable -ConfigFile $fixtureProfile -SourceDataDirectory (Join-Path $workspace 'data') -WhatIf
    Check (-not $plan.Applied -and -not (Test-Path -LiteralPath $install) -and -not (Test-Path -LiteralPath $state)) 'WhatIf mutated state.'
}
Test 'deployment refuses unrelated directories and preserves their contents' {
    [void][IO.Directory]::CreateDirectory($install);$sentinel=Join-Path $install 'unrelated.txt';[IO.File]::WriteAllText($sentinel,'preserve')
    $rejected=$false
    try{$null=& (Join-Path $PSScriptRoot 'deploy-cache.ps1') -Action Plan -InstallRoot $install -StateRoot $state -SourceExecutable $ServerExecutable -ConfigFile $fixtureProfile -SourceDataDirectory (Join-Path $workspace 'data')}catch{$rejected=$true}
    Check ($rejected -and [IO.File]::ReadAllText($sentinel) -eq 'preserve') 'Unowned directory was not protected.'
}
Test 'an uncreated first install can archive its journal without SCM changes or data deletion' {
    $recoverInstall=Join-Path $directory 'recover-install';$recoverState=Join-Path $directory 'recover-state'
    $binaryHash=(Get-FileHash -LiteralPath $ServerExecutable -Algorithm SHA256).Hash
    $version=Join-Path (Join-Path $recoverInstall 'versions') $binaryHash.ToLowerInvariant()
    $deployment=Join-Path $recoverState 'deployments/fixture'
    [void][IO.Directory]::CreateDirectory($version);[void][IO.Directory]::CreateDirectory($deployment)
    $targetBinary=Join-Path $version 'dcs-cache-service.exe';Copy-Item -LiteralPath $ServerExecutable -Destination $targetBinary
    $targetProfile=Join-Path $deployment 'service.json';Copy-Item -LiteralPath $fixtureProfile -Destination $targetProfile
    $ownership=@{Owner='DCS_CACHE_SERVICE_V1';ServiceName='DcsCache'}
    $ownership|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $recoverInstall '.dcs-install.json')
    $ownership|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $recoverState '.dcs-state.json')
    $record=@{Owner='DCS_CACHE_SERVICE_V1';ServiceName='DcsCache';Binary=$targetBinary;BinarySha256=$binaryHash;Profile=$targetProfile;ProfileSha256=(Get-FileHash -LiteralPath $targetProfile -Algorithm SHA256).Hash;ImagePath='never-created-fixture';ContractSha256='fixture';ServiceAccount='NT AUTHORITY\LocalService'}
    $pending=Join-Path $recoverState 'pending-deployment.json'
    @{Owner='DCS_CACHE_SERVICE_V1';Action='Install';Previous=$null;Target=$record;WasRunning=$false}|ConvertTo-Json -Depth 5|Set-Content -LiteralPath $pending
    $sentinel=Join-Path $recoverState 'preserve.snapshot';[IO.File]::WriteAllText($sentinel,'preserve')
    $plan=& (Join-Path $PSScriptRoot 'deploy-cache.ps1') -Action Recover -InstallRoot $recoverInstall -StateRoot $recoverState
    Check ($plan.Applied -and $plan.Action -eq 'ArchiveUncreatedInitial') 'First-install recovery did not archive the owned journal.'
    Check (-not (Test-Path -LiteralPath $pending) -and [IO.File]::ReadAllText($sentinel) -eq 'preserve' -and (Test-Path -LiteralPath $targetBinary)) 'Recovery removed retained data/versions.'
    Check (@(Get-ChildItem -LiteralPath $recoverState -Filter 'recovered-uncreated-install-*.json').Count -eq 1) 'Recovery evidence was not retained.'
}
$result=@{Passed=$passed;Failed=$failed;PowerShellVersion=$PSVersionTable.PSVersion.ToString();EvidenceDirectory=$directory;Scope='Plan/WhatIf/ownership, pure recovery decisions and uncreated-install journal archive; no elevated SCM acceptance';Utc=[DateTime]::UtcNow.ToString('o')}
$result|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json')
$result|ConvertTo-Json
if($failed -gt 0){exit 1}
