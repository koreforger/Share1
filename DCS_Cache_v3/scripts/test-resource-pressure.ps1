#requires -Version 5.1
param([Parameter(Mandatory=$true)][string]$ServerExecutable)
$ErrorActionPreference='Stop';$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/resource-pressure-'+[guid]::NewGuid().ToString('N'));[void][IO.Directory]::CreateDirectory($directory)
$old=$env:DCS_TEST_PRESSURE_SERVER;$oldOutput=$env:DCS_TEST_PRESSURE_OUTPUT;$passed=$false
try {
    $env:DCS_TEST_PRESSURE_SERVER=[IO.Path]::GetFullPath($ServerExecutable);$env:DCS_TEST_PRESSURE_OUTPUT=$directory
    Push-Location $root
    try {& cargo test --locked --test resource_pressure -- --ignored --nocapture;if($LASTEXITCODE -ne 0){throw 'Owned process pressure test failed.'};$passed=$true}finally{Pop-Location}
}finally {
    $env:DCS_TEST_PRESSURE_SERVER=$old;$env:DCS_TEST_PRESSURE_OUTPUT=$oldOutput
    if(-not $passed){@{Passed=$false;ProductionQualified=$false;Note='Incomplete pressure test; preserve child logs and state.'}|ConvertTo-Json|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8}
    Write-Output ('Evidence: '+$directory)
}
