#requires -Version 5.1
[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$Root,[ValidateRange(1,3600)][int]$MaxAgeSeconds=30)
$ErrorActionPreference='Stop'
try{
    $status=Get-Content -LiteralPath (Join-Path ([IO.Path]::GetFullPath($Root)) 'status.json') -Raw|ConvertFrom-Json
    $age=([DateTimeOffset]::UtcNow-[DateTimeOffset]::Parse([string]$status.utc,[Globalization.CultureInfo]::InvariantCulture)).TotalSeconds
    $ready=0;if($status.PSObject.Properties['ready_count']){$ready=[int]$status.ready_count}
    $healthy=$status.state -eq 'applied' -and $age -ge 0 -and $age -le $MaxAgeSeconds -and $ready -gt 0
    @{Healthy=$healthy;State=[string]$status.state;ReadyNodes=$ready;AgeSeconds=[Math]::Round($age,3)}|ConvertTo-Json
    if(-not $healthy){exit 2}
}catch{Write-Output '{"Healthy":false,"State":"unknown"}';exit 2}
