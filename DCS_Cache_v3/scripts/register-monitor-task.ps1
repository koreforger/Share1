#requires -Version 5.1
[CmdletBinding(SupportsShouldProcess=$true)]
param(
    [ValidatePattern('^[A-Za-z0-9_.-]{1,100}$')][string]$TaskName='DcsCacheMonitor',
    [uri]$Endpoint='http://127.0.0.1:7196/',
    [string]$ServiceName,
    [ValidateRange(0,2147483647)][int]$ProcessId=0,
    [string]$SnapshotRoot,
    [Parameter(Mandatory=$true)][string]$OutputDirectory,
    [string]$TokenFile,
    [string]$PolicyFile,
    [string]$LookupProbeFile,
    [ValidatePattern('^DcsCacheMonitor([_.-][A-Za-z0-9_.-]{1,64})?$')][string]$EventLogSource,
    [switch]$CreateEventLogSource,
    [ValidateRange(1,3600)][double]$IntervalSeconds=5,
    [ValidateRange(0,2147483647)][int]$MaxSamples=0,
    [PSCredential]$Credential,
    [switch]$InteractiveCurrentUser,
    [switch]$StartNow
)
$ErrorActionPreference='Stop'
Import-Module (Join-Path $PSScriptRoot 'monitor/Dcs.Monitor.psm1') -Force
if ($Credential -and $InteractiveCurrentUser) { throw 'Choose a credential or interactive current user, not both.' }
if (-not $Endpoint.IsAbsoluteUri -or $Endpoint.Scheme -notin @('http','https') -or $Endpoint.UserInfo -or $Endpoint.Query -or $Endpoint.Fragment) { throw 'Invalid endpoint.' }
if ($ProcessId -gt 0 -and $ServiceName) { throw 'Choose ProcessId or ServiceName.' }
if ($ProcessId -eq 0 -and -not $ServiceName) { $ServiceName='DcsCache' }
if ($ServiceName -and $ServiceName -notmatch '^[A-Za-z0-9_.-]+$') { throw 'Invalid service name.' }
$null=Get-DcsMonitorPolicy -Path $PolicyFile
$script=[IO.Path]::GetFullPath((Join-Path $PSScriptRoot 'monitor-cache.ps1'))
foreach ($path in @($TokenFile,$PolicyFile,$LookupProbeFile)) { if ($path -and -not (Test-Path -LiteralPath $path -PathType Leaf)) { throw 'A configured monitor input file is missing.' } }
function Quote-Argument([string]$Value) {
    if ($Value.Contains('"') -or $Value.Contains("`r") -or $Value.Contains("`n")) { throw 'Quotes or newlines are not permitted in scheduled arguments.' }
    $trailing=[regex]::Match($Value,'\\+$').Value
    return '"'+$Value+$trailing+'"'
}
$arguments=@('-NoProfile','-NonInteractive','-File',(Quote-Argument $script),'-Endpoint',(Quote-Argument $Endpoint.AbsoluteUri),'-OutputDirectory',(Quote-Argument ([IO.Path]::GetFullPath($OutputDirectory))),'-IntervalSeconds',$IntervalSeconds.ToString([Globalization.CultureInfo]::InvariantCulture),'-MaxSamples',[string]$MaxSamples)
if ($ProcessId -gt 0) { $arguments+=@('-ProcessId',[string]$ProcessId) } else { $arguments+=@('-ServiceName',(Quote-Argument $ServiceName)) }
foreach ($pair in @(@('SnapshotRoot',$SnapshotRoot),@('TokenFile',$TokenFile),@('PolicyFile',$PolicyFile),@('LookupProbeFile',$LookupProbeFile))) {
    if ($pair[1]) { $arguments+=@('-'+$pair[0],(Quote-Argument ([IO.Path]::GetFullPath($pair[1])))) }
}
$marker='DCS_CACHE_MONITOR_V1'
$existing=Get-ScheduledTask -TaskPath '\' -TaskName $TaskName -ErrorAction SilentlyContinue
if ($existing -and $existing.Description -notlike ($marker+'*')) { throw 'Existing task is not owned by this installer; left untouched.' }
if ($CreateEventLogSource -and -not $EventLogSource) { $EventLogSource='DcsCacheMonitor' }
if ($EventLogSource) {
    $arguments+=@('-EventLogSource',(Quote-Argument $EventLogSource))
    $source=[Microsoft.Win32.Registry]::LocalMachine.OpenSubKey('SYSTEM\CurrentControlSet\Services\EventLog\Application\'+$EventLogSource)
    if ($source) { $source.Dispose() }
    elseif ($CreateEventLogSource) { if ($PSCmdlet.ShouldProcess($EventLogSource,'Create DCS monitor Application event-log source')) { New-EventLog -LogName Application -Source $EventLogSource } }
    else { throw 'Event source is missing; provision it with CreateEventLogSource under an authorized administrator.' }
}
$engine=Join-Path $env:SystemRoot 'System32/WindowsPowerShell/v1.0/powershell.exe'
$action=New-ScheduledTaskAction -Execute $engine -Argument ($arguments -join ' ') -WorkingDirectory (Split-Path -Parent $script)
$settings=New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1) -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries
if ($InteractiveCurrentUser) {
    $user=[Security.Principal.WindowsIdentity]::GetCurrent().Name
    $principal=New-ScheduledTaskPrincipal -UserId $user -LogonType Interactive -RunLevel Limited
    $trigger=New-ScheduledTaskTrigger -AtLogOn -User $user
} elseif ($Credential) {
    $principal=New-ScheduledTaskPrincipal -UserId $Credential.UserName -LogonType Password -RunLevel Limited
    $trigger=New-ScheduledTaskTrigger -AtStartup
} else {
    $principal=New-ScheduledTaskPrincipal -UserId 'NT AUTHORITY\LOCAL SERVICE' -LogonType ServiceAccount -RunLevel Limited
    $trigger=New-ScheduledTaskTrigger -AtStartup
}
$definition=New-ScheduledTask -Action $action -Settings $settings -Principal $principal -Trigger $trigger -Description ($marker+'; read-only DCS cache monitoring. Provision token DPAPI/filesystem/process permissions for this identity. No automatic cache remediation.')
if ($PSCmdlet.ShouldProcess($TaskName,'Register/update DCS monitor scheduled task')) {
    if ($Credential) {
        $plain=$Credential.GetNetworkCredential().Password
        try { Register-ScheduledTask -TaskPath '\' -TaskName $TaskName -InputObject $definition -User $Credential.UserName -Password $plain -Force | Out-Null }
        finally { $plain=$null }
    } else { Register-ScheduledTask -TaskPath '\' -TaskName $TaskName -InputObject $definition -Force | Out-Null }
    if ($StartNow) { Start-ScheduledTask -TaskPath '\' -TaskName $TaskName }
}
[pscustomobject]@{TaskName=$TaskName;Account=$principal.UserId;InteractiveOnly=[bool]$InteractiveCurrentUser;PowerShell=$engine;ExecutionTimeLimit='unlimited';Recovery='3 restarts, 1 minute apart';Logs=[IO.Path]::GetFullPath($OutputDirectory);WhatIf=[bool]$WhatIfPreference}
