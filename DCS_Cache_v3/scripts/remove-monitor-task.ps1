#requires -Version 5.1
[CmdletBinding(SupportsShouldProcess=$true)]
param([ValidatePattern('^[A-Za-z0-9_.-]{1,100}$')][string]$TaskName='DcsCacheMonitor')
$ErrorActionPreference='Stop'
$task=Get-ScheduledTask -TaskPath '\' -TaskName $TaskName -ErrorAction SilentlyContinue
if (-not $task) { Write-Output 'Monitor task does not exist.';return }
if ($task.Description -notlike 'DCS_CACHE_MONITOR_V1*') { throw 'Task is not owned by the DCS monitor installer; left untouched.' }
if ($PSCmdlet.ShouldProcess($TaskName,'Stop and remove DCS monitor task; preserve logs and credentials')) {
    if ($task.State -eq 'Running') { Stop-ScheduledTask -TaskPath '\' -TaskName $TaskName }
    Unregister-ScheduledTask -TaskPath '\' -TaskName $TaskName -Confirm:$false
}
