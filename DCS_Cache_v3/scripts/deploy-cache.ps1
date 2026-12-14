#requires -Version 5.1
[CmdletBinding(SupportsShouldProcess=$true)]
param(
    [ValidateSet('Plan','Install','Update','Rollback','Recover','Remove')][string]$Action='Plan',
    [ValidateSet('Previous','Target')][string]$RecoveryTarget='Previous',
    [Parameter(Mandatory=$true)][string]$InstallRoot,
    [Parameter(Mandatory=$true)][string]$StateRoot,
    [string]$SourceExecutable,
    [string]$ConfigFile,
    [string]$SourceDataDirectory,
    [PSCredential]$Credential,
    [switch]$StartNow,
    [ValidateRange(15,3600)][int]$StartupTimeoutSeconds=300
)
$ErrorActionPreference='Stop'
$serviceName='DcsCache';$ownerTag='DCS_CACHE_SERVICE_V1'
$repo=Split-Path -Parent $PSScriptRoot
Import-Module (Join-Path $PSScriptRoot 'deployment/Dcs.Deployment.psm1') -Force
function Local-Path([string]$Value){
    if(-not $Value -or $Value -notmatch '^[A-Za-z]:[\\/]'){throw 'Deployment paths must be explicit absolute local-disk paths.'}
    $resolved=[IO.Path]::GetFullPath($Value).TrimEnd('\')
    if($resolved.Length -le 3 -or $resolved.Length -gt 140){throw 'Use dedicated deployment directories with paths4..140 characters long.'}
    $ancestor=$resolved
    while($ancestor){
        if(Test-Path -LiteralPath $ancestor){
            if(((Get-Item -LiteralPath $ancestor -Force).Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){throw 'Deployment paths must not traverse reparse points.'}
        }
        $next=[IO.Path]::GetDirectoryName($ancestor);if($next -eq $ancestor){break};$ancestor=$next
    }
    return $resolved
}
function Quote-Argument([string]$Value){
    if($Value.Contains('"') -or $Value.Contains([char]0) -or $Value.Contains([char]10) -or $Value.Contains([char]13)){throw 'Invalid deployment argument.'}
    return '"'+$Value+([regex]::Match($Value,'\\+$').Value)+'"'
}
function Write-Json([string]$Path,$Value){
    $temporary=$Path+'.'+[guid]::NewGuid().ToString('N')+'.tmp'
    try{
        $bytes=(New-Object Text.UTF8Encoding($false)).GetBytes(($Value|ConvertTo-Json -Depth 20))
        $stream=[IO.File]::Open($temporary,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
        try{$stream.Write($bytes,0,$bytes.Length);$stream.Flush($true)}finally{$stream.Dispose()}
        if(Test-Path -LiteralPath $Path){[IO.File]::Replace($temporary,$Path,$null)}else{[IO.File]::Move($temporary,$Path)}
    }finally{if(Test-Path -LiteralPath $temporary){Remove-Item -LiteralPath $temporary -Force}}
}
function Check-Root([string]$Path,[string]$Marker){
    $record=Join-Path $Path $Marker
    if(Test-Path -LiteralPath $record){
        $owned=Get-Content -LiteralPath $record -Raw|ConvertFrom-Json
        if($owned.Owner -ne $ownerTag -or $owned.ServiceName -ne $serviceName){throw 'Deployment directory belongs to another application.'}
    }elseif((Test-Path -LiteralPath $Path) -and @(Get-ChildItem -LiteralPath $Path -Force|Select-Object -First 1).Count -gt 0){throw 'Existing unrelated deployment directory left untouched.'}
}
function Account-Sid([string]$Account){
    if($Account -match '^S-1-'){return New-Object Security.Principal.SecurityIdentifier($Account)}
    return (New-Object Security.Principal.NTAccount($Account)).Translate([Security.Principal.SecurityIdentifier])
}
function Set-DirectoryAcl([string]$Path,$ServiceSid,[bool]$Writable,[object[]]$Readers=@()){
    $acl=[IO.Directory]::GetAccessControl($Path,[Security.AccessControl.AccessControlSections]::Access)
    foreach($rule in $acl.GetAccessRules($true,$false,[Security.Principal.SecurityIdentifier])){$acl.RemoveAccessRuleSpecific($rule)}
    $acl.SetAccessRuleProtection($true,$false)
    $inherit=[Security.AccessControl.InheritanceFlags]'ContainerInherit,ObjectInherit'
    foreach($sid in @([Security.Principal.WindowsIdentity]::GetCurrent().User,(Account-Sid 'S-1-5-18'),(Account-Sid 'S-1-5-32-544'))){
        $acl.AddAccessRule((New-Object Security.AccessControl.FileSystemAccessRule($sid,'FullControl',$inherit,'None','Allow')))
    }
    $rights=if($Writable){'Modify'}else{'ReadAndExecute'}
    $acl.AddAccessRule((New-Object Security.AccessControl.FileSystemAccessRule($ServiceSid,$rights,$inherit,'None','Allow')))
    foreach($sid in $Readers){$acl.AddAccessRule((New-Object Security.AccessControl.FileSystemAccessRule($sid,'ReadAndExecute',$inherit,'None','Allow')))}
    [IO.Directory]::SetAccessControl($Path,$acl)
}
function Native-Check([string]$Executable,[string[]]$Arguments){
    $start=New-Object Diagnostics.ProcessStartInfo
    $start.FileName=$Executable;$start.Arguments=(@($Arguments|ForEach-Object{Quote-Argument $_}) -join ' ')
    $start.UseShellExecute=$false;$start.CreateNoWindow=$true;$start.RedirectStandardOutput=$true;$start.RedirectStandardError=$true
    foreach($name in @($start.EnvironmentVariables.Keys)){if($name -like 'DCS_*'){$start.EnvironmentVariables.Remove($name)}}
    $process=New-Object Diagnostics.Process;$process.StartInfo=$start
    try{
        [void]$process.Start();$output=$process.StandardOutput.ReadToEndAsync();$errors=$process.StandardError.ReadToEndAsync()
        if(-not $process.WaitForExit(15000)){$process.Kill();$process.WaitForExit();throw 'Offline preflight exceeded15 seconds.'}
        $text=$output.GetAwaiter().GetResult();$null=$errors.GetAwaiter().GetResult()
        if($process.ExitCode -ne 0){throw 'Offline preflight failed; validate the configuration interactively. Child output is withheld to protect credentials.'}
        return $text|ConvertFrom-Json
    }finally{$process.Dispose()}
}
function Owned-Service{
    $service=Get-CimInstance Win32_Service -Filter "Name='DcsCache'"
    $pendingInitial=$service -and $Action -eq 'Recover' -and $pending -and $pending.Action -eq 'Install' -and [string]::IsNullOrEmpty($service.Description) -and $service.PathName -ceq $pending.Target.ImagePath
    if($service -and $service.Description -ne $ownerTag -and -not $pendingInitial){throw 'Existing service is not owned by this deployment tool; left untouched.'}
    return $service
}
function Stop-OwnedService{
    $check=Owned-Service
    if($Action -ne 'Recover' -and $current -and $check.PathName -cne $current.ImagePath){throw 'Service path changed after preflight; no stop was attempted.'}
    $controller=Get-Service -Name $serviceName
    if($controller.Status -ne 'Stopped'){
        $controller.Stop()
        $controller.WaitForStatus([ServiceProcess.ServiceControllerStatus]::Stopped,[TimeSpan]::FromSeconds(30))
    }
}
function Start-OwnedService{
    $controller=Get-Service -Name $serviceName
    $controller.Start()
    $watch=[Diagnostics.Stopwatch]::StartNew()
    while($watch.Elapsed.TotalSeconds -lt $StartupTimeoutSeconds){
        $controller.Refresh()
        if($controller.Status -eq 'Running'){return}
        if($controller.Status -eq 'Stopped'){throw 'Service stopped during startup; inspect SCM events and validate under the service identity.'}
        Start-Sleep -Milliseconds 500
    }
    throw 'Service startup deadline exceeded; pending deployment evidence was retained. No unrelated process was terminated.'
}
function Change-Image([string]$Image){
    $result=Invoke-CimMethod -InputObject (Owned-Service) -MethodName Change -Arguments @{PathName=$Image}
    if($result.ReturnValue -ne 0){throw ('SCM image-path change failed, code '+$result.ReturnValue)}
}
function Verify-Record($Record){
    if(-not $Record -or $Record.Owner -ne $ownerTag -or $Record.ServiceName -ne $serviceName){throw 'Invalid deployment ownership record.'}
    $binary=[IO.Path]::GetFullPath($Record.Binary)
    if(-not $binary.StartsWith((Join-Path $InstallRoot 'versions')+'\',[StringComparison]::OrdinalIgnoreCase)){throw 'Deployment executable escapes its owned versions directory.'}
    if((Get-FileHash -LiteralPath $binary -Algorithm SHA256).Hash -ne $Record.BinarySha256){throw 'Deployment executable hash mismatch.'}
    if((Get-FileHash -LiteralPath $Record.Profile -Algorithm SHA256).Hash -ne $Record.ProfileSha256){throw 'Deployment profile hash mismatch.'}
    if(-not ([IO.Path]::GetFullPath($Record.Profile)).StartsWith((Join-Path $StateRoot 'deployments')+'\',[StringComparison]::OrdinalIgnoreCase)){throw 'Deployment profile escapes its owned directory.'}
}
function Deployment-Signature{
    $parts=@()
    foreach($path in @($currentPath,$pendingPath)){
        if(Test-Path -LiteralPath $path){$parts+=@((Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash)}else{$parts+=@('absent')}
    }
    $observed=Get-CimInstance Win32_Service -Filter "Name='DcsCache'"
    $parts+=@([string]$observed.PathName,[string]$observed.Description)
    return $parts -join '|'
}
function Acquire-DeploymentLock([bool]$Initialize=$false){
    if($Initialize){
        Check-Root $InstallRoot '.dcs-install.json';Check-Root $StateRoot '.dcs-state.json'
        [void][IO.Directory]::CreateDirectory($InstallRoot);[void][IO.Directory]::CreateDirectory($StateRoot)
        if(-not (Test-Path -LiteralPath (Join-Path $InstallRoot '.dcs-install.json'))){Write-Json (Join-Path $InstallRoot '.dcs-install.json') @{Owner=$ownerTag;ServiceName=$serviceName}}
        if(-not (Test-Path -LiteralPath (Join-Path $StateRoot '.dcs-state.json'))){Write-Json (Join-Path $StateRoot '.dcs-state.json') @{Owner=$ownerTag;ServiceName=$serviceName}}
    }
    $lock=[IO.File]::Open((Join-Path $StateRoot '.deployment.lock'),[IO.FileMode]::OpenOrCreate,[IO.FileAccess]::ReadWrite,[IO.FileShare]::None)
    if((Deployment-Signature) -cne $preflightSignature){$lock.Dispose();throw 'Deployment state changed after preflight; rerun Plan before applying.'}
    return $lock
}
$deploymentLock=$null
try{
$InstallRoot=Local-Path $InstallRoot;$StateRoot=Local-Path $StateRoot
if($InstallRoot -eq $StateRoot){throw 'Use separate install and state directories.'}
Check-Root $InstallRoot '.dcs-install.json';Check-Root $StateRoot '.dcs-state.json'
$currentPath=Join-Path $StateRoot 'current-deployment.json'
$previousPath=Join-Path $StateRoot 'previous-deployment.json'
$pendingPath=Join-Path $StateRoot 'pending-deployment.json'
$preflightSignature=Deployment-Signature
$pending=if(Test-Path -LiteralPath $pendingPath){Get-Content -LiteralPath $pendingPath -Raw|ConvertFrom-Json}else{$null}
$service=Owned-Service
$current=if(Test-Path -LiteralPath $currentPath){Get-Content -LiteralPath $currentPath -Raw|ConvertFrom-Json}else{$null}
if($service -and -not $current -and $Action -ne 'Recover'){throw 'Owned service has no completed deployment record; use Recover with the retained journal.'}
if($service -and $Action -ne 'Recover'){Verify-Record $current;if($service.PathName -ne $current.ImagePath){throw 'SCM path differs from the recorded deployment; use Recover with retained pending-deployment.json.'}}
if($pending -and $Action -notin @('Plan','Recover')){throw 'A pending deployment must be recovered before another SCM change.'}
if($Action -eq 'Recover'){
    if(-not $pending){throw 'Recovery requires a retained pending journal.'}
    Verify-Record $pending.Target
    if($pending.Previous){Verify-Record $pending.Previous}
    if(-not $service){
        if($pending.Action -ne 'Install' -or $pending.Previous -or $RecoveryTarget -ne 'Previous'){throw 'Unexpected service absence requires operator reconciliation; no service was recreated.'}
        $recovery=[pscustomobject]@{Action='ArchiveUncreatedInitial';PreserveData=$true;Applied=$false}
        if($PSCmdlet.ShouldProcess($pendingPath,'Archive failed first-install journal; no service exists and all data/versions remain')){
            $deploymentLock=Acquire-DeploymentLock
            $archive=Join-Path $StateRoot ('recovered-uncreated-install-'+[guid]::NewGuid().ToString('N')+'.json')
            [IO.File]::Move($pendingPath,$archive);$recovery.Applied=$true
        }
        $recovery;return
    }
    $recovery=Get-DcsRecoveryPlan -Journal $pending -ServicePath $service.PathName -ServiceAccount $service.StartName -ServiceDescription $service.Description -RecoveryTarget $RecoveryTarget
    if($recovery.Target){$null=Native-Check $recovery.Target.Binary @('--validate-config','--require-absolute-paths','--config-file',$recovery.Target.Profile)}
    if(-not $PSCmdlet.ShouldProcess($serviceName,($recovery.Action+' exact journaled deployment; preserve cache/source/credential/version files'))){$recovery;return}
    if(-not ([Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)){throw 'Applying SCM recovery requires elevated Windows PowerShell5.1.'}
    $deploymentLock=Acquire-DeploymentLock
    Stop-OwnedService
    if($recovery.Action -eq 'RemoveFailedInitial'){
        $result=Invoke-CimMethod -InputObject (Owned-Service) -MethodName Delete
        if($result.ReturnValue -ne 0){throw ('SCM recovery removal failed, code '+$result.ReturnValue)}
        $archive=Join-Path $StateRoot ('recovered-failed-install-'+[guid]::NewGuid().ToString('N')+'.json')
        [IO.File]::Move($pendingPath,$archive)
        $recovery;return
    }
    Change-Image $recovery.Target.ImagePath
    & (Join-Path $env:SystemRoot 'System32/sc.exe') description $serviceName $ownerTag|Out-Null
    if($LASTEXITCODE -ne 0){throw 'Recovery could not restore the ownership marker; journal retained.'}
    if($StartNow -or $recovery.WasRunning){Start-OwnedService}
    Write-Json $currentPath $recovery.Target
    if($recovery.Previous){Write-Json $previousPath $recovery.Previous}
    $archive=Join-Path $StateRoot ('recovered-deployment-'+[guid]::NewGuid().ToString('N')+'.json')
    [IO.File]::Move($pendingPath,$archive)
    $recovery;return
}
if($Action -eq 'Install' -and $service){throw 'Service already exists; use Update.'}
if($Action -eq 'Update' -and -not $service){throw 'No owned service exists to update.'}
if($Action -in @('Rollback','Remove')){
    if(-not $service){throw 'No owned service exists.'}
    $target=$null
    if($Action -eq 'Rollback'){
        if(-not (Test-Path -LiteralPath $previousPath)){throw 'No previous deployment record exists.'}
        $target=Get-Content -LiteralPath $previousPath -Raw|ConvertFrom-Json
        Verify-Record $target
        if($target.ContractSha256 -ne $current.ContractSha256){throw 'Rollback across different contract fingerprints requires the compatibility/migration runbook; no state was changed.'}
        $null=Native-Check $target.Binary @('--validate-config','--require-absolute-paths','--config-file',$target.Profile)
    }
    if(-not $PSCmdlet.ShouldProcess($serviceName,($Action+' owned service; preserve snapshots, sources, credentials and versions'))){return}
    if(-not ([Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)){throw 'Applying SCM changes requires an elevated Windows PowerShell5.1 session.'}
    $deploymentLock=Acquire-DeploymentLock
    $wasRunning=$service.State -eq 'Running';Stop-OwnedService
    if($Action -eq 'Remove'){
        $result=Invoke-CimMethod -InputObject (Owned-Service) -MethodName Delete
        if($result.ReturnValue -ne 0){throw ('SCM removal failed, code '+$result.ReturnValue)}
        [pscustomobject]@{Action='Remove';ServiceName=$serviceName;DataPreserved=$true;InstallRoot=$InstallRoot;StateRoot=$StateRoot}
        return
    }
    Write-Json $pendingPath @{Owner=$ownerTag;Action='Rollback';Previous=$current;Target=$target;WasRunning=[bool]$wasRunning}
    Change-Image $target.ImagePath
    if($wasRunning -or $StartNow){Start-OwnedService}
    Write-Json $currentPath $target;Write-Json $previousPath $current
    Remove-Item -LiteralPath $pendingPath -Force
    [pscustomobject]@{Action='Rollback';Applied=$true;BinarySha256=$target.BinarySha256;StatePreserved=$true}
    return
}
if(-not $SourceExecutable){$SourceExecutable=Join-Path $repo 'target/release/dcs-cache-service.exe'}
$SourceExecutable=[IO.Path]::GetFullPath($SourceExecutable)
if(-not $ConfigFile){throw 'Provide a nonsecret service profile using ConfigFile.'}
$ConfigFile=[IO.Path]::GetFullPath($ConfigFile)
$serviceProfile=Get-Content -LiteralPath $ConfigFile -Raw|ConvertFrom-Json
if(-not $serviceProfile.service_account -or [string]::IsNullOrWhiteSpace($serviceProfile.service_account)){throw 'The deployment profile must explicitly name the approved service_account.'}
if($serviceProfile.PSObject.Properties.Name -contains 'ignore_environment' -and -not $serviceProfile.ignore_environment){throw 'Managed service deployment requires ignore_environment=true.'}
$snapshotRoot=Join-Path $StateRoot 'snapshots';$dataRoot=Join-Path $StateRoot 'source'
$validated=Native-Check $SourceExecutable @('--validate-config','--require-absolute-paths','--config-file',$ConfigFile,'--snapshot-root',$snapshotRoot,'--data-dir',$dataRoot)
if(-not $validated.configuration_valid -or -not $validated.ignore_environment){throw 'Service profile failed isolated configuration validation.'}
$hash=(Get-FileHash -LiteralPath $SourceExecutable -Algorithm SHA256).Hash
$versionRoot=Join-Path (Join-Path $InstallRoot 'versions') $hash.ToLowerInvariant()
$targetBinary=Join-Path $versionRoot 'dcs-cache-service.exe'
if(-not $validated.sql_configured){
    foreach($dataset in $validated.datasets){
        if($dataset.name -notmatch '^[a-z][a-z0-9_]{0,63}$'){throw 'Invalid generated source filename.'}
        $source=if($SourceDataDirectory){Join-Path $SourceDataDirectory ($dataset.name+'.json')}else{Join-Path $dataRoot ($dataset.name+'.json')}
        if(-not (Test-Path -LiteralPath $source -PathType Leaf)){throw 'Standalone deployment needs all source files; provide SourceDataDirectory on first installation.'}
    }
}
$plan=[pscustomobject]@{Action=$(if($service){'Update'}else{'Install'});Applied=$false;ServiceName=$serviceName;ServiceAccount=$serviceProfile.service_account;InstallRoot=$InstallRoot;StateRoot=$StateRoot;SnapshotRoot=$snapshotRoot;BinarySha256=$hash;ContractSha256=$validated.contract_sha256;StartRequested=[bool]$StartNow;ValidationScope='offline current identity; target account/SCM not qualified'}
if($Action -eq 'Plan'){$plan;return}
if(-not $PSCmdlet.ShouldProcess($serviceName,($plan.Action+' content-addressed binary, protected profile/ACLs and bounded SCM recovery'))){$plan;return}
if(-not ([Security.Principal.WindowsPrincipal]::new([Security.Principal.WindowsIdentity]::GetCurrent())).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)){throw 'Applying SCM changes requires an elevated Windows PowerShell5.1 session.'}
if($service -and $service.StartName -ine $serviceProfile.service_account){throw 'Account changes are not an application upgrade; provision and qualify that identity separately.'}
$builtIn=$serviceProfile.service_account -in @('NT AUTHORITY\LocalService','NT AUTHORITY\NetworkService','LocalSystem')
if(-not $service -and -not $builtIn -and -not $Credential -and -not $serviceProfile.service_account.EndsWith('$')){throw 'Provide PSCredential locally for the selected service account; no password belongs in the profile.'}
if($Credential -and $Credential.UserName -ine $serviceProfile.service_account){throw 'Credential identity differs from service_account.'}
$serviceSid=Account-Sid $serviceProfile.service_account
$readers=@();if($serviceProfile.PSObject.Properties.Name -contains 'snapshot_readers'){foreach($reader in $serviceProfile.snapshot_readers){$readers+=Account-Sid $reader}}
$deploymentLock=Acquire-DeploymentLock $true
foreach($path in @($InstallRoot,$StateRoot,$snapshotRoot,$dataRoot,$versionRoot)){[void][IO.Directory]::CreateDirectory($path)}
Set-DirectoryAcl $InstallRoot $serviceSid $false
Set-DirectoryAcl $StateRoot $serviceSid $false
Set-DirectoryAcl $snapshotRoot $serviceSid $true $readers
Set-DirectoryAcl $dataRoot $serviceSid $false
Write-Json (Join-Path $InstallRoot '.dcs-install.json') @{Owner=$ownerTag;ServiceName=$serviceName}
Write-Json (Join-Path $StateRoot '.dcs-state.json') @{Owner=$ownerTag;ServiceName=$serviceName}
if(-not (Test-Path -LiteralPath $targetBinary)){Copy-Item -LiteralPath $SourceExecutable -Destination $targetBinary}
if((Get-FileHash -LiteralPath $targetBinary -Algorithm SHA256).Hash -ne $hash){throw 'Staged executable hash differs; service left unchanged.'}
if($SourceDataDirectory){
    foreach($dataset in $validated.datasets){Copy-Item -LiteralPath (Join-Path $SourceDataDirectory ($dataset.name+'.json')) -Destination (Join-Path $dataRoot ($dataset.name+'.json')) -Force}
}
$deploymentRoot=Join-Path (Join-Path $StateRoot 'deployments') ([guid]::NewGuid().ToString('N'))
[void][IO.Directory]::CreateDirectory($deploymentRoot)
$effective=@{};foreach($property in $serviceProfile.PSObject.Properties){$effective[$property.Name]=$property.Value}
$effective.snapshot_root=$snapshotRoot;$effective.data_dir=$dataRoot;$effective.ignore_environment=$true
$serviceProfilePath=Join-Path $deploymentRoot 'service.json';Write-Json $serviceProfilePath $effective
$image=(Quote-Argument $targetBinary)+' --windows-service --require-absolute-paths --config-file '+(Quote-Argument $serviceProfilePath)
$record=@{Owner=$ownerTag;ServiceName=$serviceName;Binary=$targetBinary;BinarySha256=$hash;Profile=$serviceProfilePath;ProfileSha256=(Get-FileHash -LiteralPath $serviceProfilePath -Algorithm SHA256).Hash;ImagePath=$image;ContractSha256=$validated.contract_sha256;ServiceAccount=$serviceProfile.service_account;InstalledUtc=[DateTime]::UtcNow.ToString('o')}
$null=Native-Check $targetBinary @('--validate-config','--require-absolute-paths','--config-file',$serviceProfilePath)
Write-Json $pendingPath @{Owner=$ownerTag;Action=$plan.Action;Previous=$current;Target=$record;WasRunning=[bool]($service -and $service.State -eq 'Running')}
$wasRunning=$service -and $service.State -eq 'Running'
if($service){Stop-OwnedService;Change-Image $image}
else{
    $create=@{Name=$serviceName;DisplayName='DCS Cache';PathName=$image;ServiceType=[byte]16;ErrorControl=[byte]1;StartMode='Automatic';DesktopInteract=$false;StartName=$serviceProfile.service_account}
    if($Credential){$create.StartPassword=$Credential.GetNetworkCredential().Password}
    try{$result=Invoke-CimMethod -ClassName Win32_Service -MethodName Create -Arguments $create}finally{$create.Remove('StartPassword')}
    if($result.ReturnValue -ne 0){throw ('SCM creation failed, code '+$result.ReturnValue)}
    & (Join-Path $env:SystemRoot 'System32/sc.exe') description $serviceName $ownerTag|Out-Null
    if($LASTEXITCODE -ne 0){throw 'Could not mark the newly created service; reconcile pending deployment.'}
}
& (Join-Path $env:SystemRoot 'System32/sc.exe') failure $serviceName 'reset=' '86400' 'actions=' 'restart/60000/restart/60000/restart/60000'|Out-Null
if($LASTEXITCODE -ne 0){throw 'SCM recovery configuration failed; pending evidence retained.'}
& (Join-Path $env:SystemRoot 'System32/sc.exe') failureflag $serviceName '1'|Out-Null
if($LASTEXITCODE -ne 0){throw 'SCM non-crash recovery configuration failed; pending evidence retained.'}
if($StartNow -or $wasRunning){Start-OwnedService}
if($current){Write-Json $previousPath $current}
Write-Json $currentPath $record
Remove-Item -LiteralPath $pendingPath -Force
$plan.Applied=$true;$plan
}finally{if($deploymentLock){$deploymentLock.Dispose()}}
