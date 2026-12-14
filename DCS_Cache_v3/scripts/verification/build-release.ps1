#requires -Version 5.1
[CmdletBinding()]
param([Parameter(Mandatory=$true)][string]$ResultFile,[string]$SourceFingerprint='unverified')
$ErrorActionPreference='Stop';$root=Split-Path -Parent (Split-Path -Parent $PSScriptRoot)
$run=[guid]::NewGuid().ToString('N');$directory=Join-Path $root ('.local/release-source-'+$run);[void](New-Item -ItemType Directory -Path $directory)
foreach($name in @('src','codegen','contracts')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $directory -Recurse}
foreach($name in @('Cargo.lock','build.rs')){Copy-Item -LiteralPath (Join-Path $root $name) -Destination $directory}
[void](New-Item -ItemType Directory -Path (Join-Path $directory 'web'));Copy-Item -LiteralPath (Join-Path $root 'web/dist') -Destination (Join-Path $directory 'web') -Recurse
$server='dcs-cache-release-'+$run.Substring(0,12);$generator='dcs-contract-gen-'+$run.Substring(0,12)
$manifest=[IO.File]::ReadAllText((Join-Path $root 'Cargo.toml')).Replace('default-run = "dcs-cache-service"',('default-run = "'+$server+'"'+[Environment]::NewLine+'autobins = false'))
$manifest+=[Environment]::NewLine+"[[bin]]`nname = `"$server`"`npath = `"src/main.rs`"`n[[bin]]`nname = `"$generator`"`npath = `"src/bin/contract-gen.rs`"`n"
[IO.File]::WriteAllText((Join-Path $directory 'Cargo.toml'),$manifest,[Text.UTF8Encoding]::new($false))
$old=$ErrorActionPreference
try{$ErrorActionPreference='Continue';& cargo build --locked --release --bins --manifest-path (Join-Path $directory 'Cargo.toml') --target-dir (Join-Path $root 'target');$code=$LASTEXITCODE}finally{$ErrorActionPreference=$old}
if($code -ne 0){throw 'Isolated release build failed.'}
$serverPath=Join-Path $root ('target/release/'+$server+'.exe');$generatorPath=Join-Path $root ('target/release/'+$generator+'.exe')
[ordered]@{Passed=$true;SourceFingerprint=$SourceFingerprint;ServerExecutable=$serverPath;ContractGenerator=$generatorPath;ServerSha256=(Get-FileHash -LiteralPath $serverPath -Algorithm SHA256).Hash.ToLowerInvariant();GeneratorSha256=(Get-FileHash -LiteralPath $generatorPath -Algorithm SHA256).Hash.ToLowerInvariant();SourceDirectory=$directory;Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json|Set-Content -LiteralPath $ResultFile -Encoding UTF8
