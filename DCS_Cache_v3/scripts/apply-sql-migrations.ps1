#requires -Version 5.1
[CmdletBinding(SupportsShouldProcess=$true)]
param(
    [Parameter(Mandatory=$true)][Security.SecureString]$ConnectionString,
    [string]$MigrationDirectory=(Join-Path (Split-Path -Parent $PSScriptRoot) 'sql/migrations'),
    [ValidateRange(5,3600)][int]$CommandTimeoutSeconds=300
)
$ErrorActionPreference='Stop'
Add-Type -AssemblyName System.Data
$credential=[PSCredential]::new('migration-connection',$ConnectionString)
try{$builder=[System.Data.SqlClient.SqlConnectionStringBuilder]::new($credential.GetNetworkCredential().Password)}catch{throw 'Invalid migration connection configuration.'}
if([string]::IsNullOrWhiteSpace($builder.InitialCatalog) -or $builder.InitialCatalog -in @('master','tempdb','model','msdb')){throw 'An explicitly provisioned application database is required.'}
if(-not $builder.Encrypt -or $builder.TrustServerCertificate){throw 'Migrations require Encrypt=True and TrustServerCertificate=False; use the explicit development helper for the Docker fixture.'}
& (Join-Path $PSScriptRoot 'sql/Invoke-DcsMigration.ps1') -ConnectionBuilder $builder -MigrationDirectory $MigrationDirectory -CommandTimeoutSeconds $CommandTimeoutSeconds -Apply:($PSCmdlet.ShouldProcess('configured application database','Apply versioned cache migrations'))
