#requires -Version 5.1
function Invoke-DcsVerificationStep {
    param([hashtable]$Context,[string]$Name,[string]$Command,[string[]]$Arguments,[string]$WorkingDirectory)
    if($Name -notmatch '^[a-z0-9-]+$'){throw 'Invalid verification step name.'}
    $log=Join-Path $Context.Directory ($Name+'.log');$clock=[Diagnostics.Stopwatch]::StartNew();$exitCode=-1
    Write-Output ('RUN '+$Name)
    $resolved=Get-Command $Command -ErrorAction Stop
    Push-Location $WorkingDirectory
    try{
        $oldPreference=$ErrorActionPreference
        try{$ErrorActionPreference='Continue';$global:LASTEXITCODE=-1; & $resolved.Source @Arguments *> $log;$exitCode=$LASTEXITCODE}
        finally{$ErrorActionPreference=$oldPreference}
    }finally{
        Pop-Location
        $Context.Steps.Add([pscustomobject]@{Name=$Name;Passed=($exitCode -eq 0);ExitCode=$exitCode;Seconds=$clock.Elapsed.TotalSeconds;Log=[IO.Path]::GetFileName($log)})
    }
    if($exitCode -ne 0){throw ('Verification failed: '+$Name+'. Inspect '+$log)}
    Write-Output ('PASS '+$Name)
}
function Get-DcsSourceInventory {
    param([string]$Root)
    Push-Location $Root
    try{
        $paths=@(& rg --files --hidden --no-ignore src codegen contracts sql scripts dotnet web tests deploy data -g '!**/node_modules/**' -g '!dotnet/**/bin/**' -g '!tests/**/bin/**' -g '!**/obj/**' -g '!**/artifacts/**' -g '!web/dist/**')
        if($LASTEXITCODE -ne 0){throw 'Cannot enumerate verification inputs.'}
        $paths+=@('Cargo.toml','Cargo.lock','build.rs','contracts.generated.rs')
        $paths+=@(Get-ChildItem -LiteralPath $Root -File -Filter '*.md'|Where-Object {$_.Name -notin @('WORK_LOG.md','ROADMAP.md')}|ForEach-Object {$_.Name})
        $paths=@($paths|Where-Object { [IO.Path]::GetExtension($_) -in @('.rs','.cs','.csproj','.props','.targets','.json','.ps1','.psm1','.js','.mjs','.sql','.vue','.css','.html','.toml','.lock','.md','.sh','.conf','.template','.hex','.bin') }|ForEach-Object {$_ -replace '\\','/'})
        [Array]::Sort($paths,[StringComparer]::Ordinal)
        return @($paths|ForEach-Object { [pscustomobject]@{Path=$_;Sha256=(Get-FileHash -LiteralPath (Join-Path $Root $_) -Algorithm SHA256).Hash.ToLowerInvariant()} })
    }finally{Pop-Location}
}
function Write-DcsVerificationReport {
    param([hashtable]$Context,[bool]$Passed,[string[]]$Skipped,[string]$SourceFingerprint)
    [ordered]@{FormatVersion=1;Passed=$Passed;ProductionQualified=$false;Utc=[DateTime]::UtcNow.ToString('o');PowerShellVersion=$PSVersionTable.PSVersion.ToString();SourceFingerprint=$SourceFingerprint;Steps=$Context.Steps.ToArray();Skipped=$Skipped}|ConvertTo-Json -Depth 7|Set-Content -LiteralPath (Join-Path $Context.Directory 'result.json') -Encoding UTF8
}
Export-ModuleMember -Function Invoke-DcsVerificationStep,Get-DcsSourceInventory,Write-DcsVerificationReport
