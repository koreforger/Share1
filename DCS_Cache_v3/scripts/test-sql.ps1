$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
& (Join-Path $PSScriptRoot 'initialize-sql.ps1')
$secure=ConvertTo-SecureString ((Get-Content -LiteralPath (Join-Path $root '.local/sql-password.dpapi') -Raw).Trim())
$credential=[PSCredential]::new('sa',$secure)
$old=$env:DCS_TEST_SQL
try{
    $env:DCS_TEST_SQL="Server=tcp:127.0.0.1,11433;Database=DcsCache;User ID=sa;Password=$($credential.GetNetworkCredential().Password);Encrypt=true;TrustServerCertificate=true"
    Push-Location $root
    try{
        cargo test --test sql_authority -- --ignored --nocapture
        if($LASTEXITCODE -ne 0){throw 'SQL integration tests failed'}
        # Schema-lock deadline injection runs only in the isolated-database suite.
        cargo test --lib sql::tests:: -- --ignored --nocapture --skip source_deadline_cancels_schema_blocked_query_and_next_connection_works --skip source_resource_class_bounds_allocation_and_default_class_can_read_same_rows
        if($LASTEXITCODE -ne 0){throw 'SQL decoding tests failed'}
    }finally{Pop-Location}
}finally{$env:DCS_TEST_SQL=$old}
