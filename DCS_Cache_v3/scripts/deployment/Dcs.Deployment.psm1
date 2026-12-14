# Windows PowerShell5.1. Pure recovery decisions; no filesystem/SCM mutations.
function Get-DcsRecoveryPlan{
    param(
        [Parameter(Mandatory=$true)]$Journal,
        [Parameter(Mandatory=$true)][string]$ServicePath,
        [Parameter(Mandatory=$true)][string]$ServiceAccount,
        [string]$ServiceDescription,
        [ValidateSet('Previous','Target')][string]$RecoveryTarget='Previous'
    )
    $tag='DCS_CACHE_SERVICE_V1'
    if($Journal.Owner -ne $tag -or -not $Journal.Target -or $Journal.Target.Owner -ne $tag -or $Journal.Target.ServiceName -ne 'DcsCache'){throw 'Invalid pending deployment ownership.'}
    $target=$Journal.Target;$previous=$Journal.Previous
    $paths=@($target.ImagePath)
    if($previous){
        if($previous.Owner -ne $tag -or $previous.ServiceName -ne 'DcsCache'){throw 'Invalid previous deployment ownership.'}
        $paths+=@($previous.ImagePath)
    }
    if($paths -cnotcontains $ServicePath){throw 'Current SCM path does not match either journaled deployment; service left untouched.'}
    $unmarkedInitial=[string]::IsNullOrEmpty($ServiceDescription) -and $Journal.Action -eq 'Install' -and $ServicePath -ceq $target.ImagePath
    if($ServiceDescription -ne $tag -and -not $unmarkedInitial){throw 'Service ownership marker differs; service left untouched.'}
    if($ServiceAccount -ine $target.ServiceAccount){throw 'Service account differs from the pending deployment.'}
    $wasRunning=$false
    if($Journal.PSObject.Properties.Name -contains 'WasRunning'){$wasRunning=[bool]$Journal.WasRunning}
    if($RecoveryTarget -eq 'Previous'){
        if(-not $previous){return [pscustomobject]@{Action='RemoveFailedInitial';Target=$null;Previous=$target;WasRunning=$false;NeedsOwnershipMarker=$unmarkedInitial;PreserveData=$true}}
        if($previous.ContractSha256 -ne $target.ContractSha256){throw 'Rollback across contract fingerprints requires a qualified compatibility/migration procedure.'}
        if($previous.ServiceAccount -ine $ServiceAccount){throw 'Recovery does not migrate service accounts.'}
        return [pscustomobject]@{Action='RestorePrevious';Target=$previous;Previous=$target;WasRunning=$wasRunning;NeedsOwnershipMarker=$unmarkedInitial;PreserveData=$true}
    }
    [pscustomobject]@{Action='ActivateTarget';Target=$target;Previous=$previous;WasRunning=$wasRunning;NeedsOwnershipMarker=$unmarkedInitial;PreserveData=$true}
}
Export-ModuleMember -Function Get-DcsRecoveryPlan
