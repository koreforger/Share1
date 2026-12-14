$ErrorActionPreference = 'Stop'
Set-Location (Split-Path $PSScriptRoot -Parent)
$env:PATH = (Join-Path (Get-Location) '.tools/cmake-official/cmake-4.2.0-windows-x86_64/bin') + ';' + $env:PATH
$env:PATH = (Join-Path (Get-Location) '.tools/cmake/cmake/data/bin') + ';' + $env:PATH
& cargo build --locked
if ($LASTEXITCODE -ne 0) { throw 'Rust build failed' }
& docker compose up -d sql-init kafka-init
if ($LASTEXITCODE -ne 0) { throw 'Docker initialization failed' }
& ./target/debug/dcs-log-writer.exe serve
