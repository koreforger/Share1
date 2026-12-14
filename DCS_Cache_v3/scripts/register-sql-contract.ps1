#requires -Version 5.1
[CmdletBinding(SupportsShouldProcess=$true)]
param(
    [Parameter(Mandatory=$true)][Security.SecureString]$ConnectionString,
    [Parameter(Mandatory=$true)][string]$RegistrationFile
)
$ErrorActionPreference='Stop'
Add-Type -AssemblyName System.Data
$credential=[PSCredential]::new('connection',$ConnectionString)
$builder=[System.Data.SqlClient.SqlConnectionStringBuilder]::new($credential.GetNetworkCredential().Password)
try{
    if(-not $builder.Encrypt -or $builder.TrustServerCertificate){throw 'Production registration requires encryption with validated certificate trust.'}
    $apply=$PSCmdlet.ShouldProcess($builder['Initial Catalog'],'Register reviewed contract and static mutation bindings; fence previous writers on change')
    & (Join-Path $PSScriptRoot 'sql/Invoke-DcsContractRegistration.ps1') -ConnectionBuilder $builder -RegistrationFile $RegistrationFile -Apply:$apply
}finally{$builder.Clear()}
