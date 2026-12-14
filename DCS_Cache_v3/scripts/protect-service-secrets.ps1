#requires -Version 5.1
[CmdletBinding(SupportsShouldProcess=$true)]
param(
    [Parameter(Mandatory=$true)][string]$Path,
    [Parameter(Mandatory=$true)][hashtable]$Secrets,
    [Parameter(Mandatory=$true)][string]$ServiceIdentity,
    [switch]$Force
)
$ErrorActionPreference='Stop'
$target=[IO.Path]::GetFullPath($Path)
if($target -notmatch '^[A-Za-z]:\\' -or [IO.Path]::GetExtension($target) -ine '.dpapi'){throw 'Use an absolute local-disk .dpapi path.'}
$directory=[IO.Path]::GetDirectoryName($target)
$serviceSid=if($ServiceIdentity -match '^S-1-') {New-Object Security.Principal.SecurityIdentifier($ServiceIdentity)}else{(New-Object Security.Principal.NTAccount($ServiceIdentity)).Translate([Security.Principal.SecurityIdentifier])}
$operatorSid=[Security.Principal.WindowsIdentity]::GetCurrent().User
foreach($key in $Secrets.Keys){if(@('admin_token','reader_token','writer_token','replication_token','sql_connection') -cnotcontains [string]$key){throw 'Unsupported secret field.'}}
if($Secrets.Count -eq 0){throw 'Provide at least one credential.'}
$ancestor=$directory
while($ancestor){
    if(Test-Path -LiteralPath $ancestor){
        $item=Get-Item -LiteralPath $ancestor -Force
        if(($item.Attributes -band [IO.FileAttributes]::ReparsePoint) -ne 0){throw 'Secret paths must not traverse reparse points.'}
    }
    $next=[IO.Path]::GetDirectoryName($ancestor)
    if($next -eq $ancestor){break};$ancestor=$next
}
$marker=Join-Path $directory '.dcs-secrets-owner.json'
if(Test-Path -LiteralPath $directory){
    if(-not (Get-Item -LiteralPath $directory).PSIsContainer){throw 'Secret parent is not a directory.'}
    if(Test-Path -LiteralPath $marker){
        $owner=Get-Content -LiteralPath $marker -Raw|ConvertFrom-Json
        if($owner.FormatVersion -ne 1 -or ($owner.ServiceSid -ne $serviceSid.Value -and -not $Force)){throw 'Secret directory ownership does not match this operation.'}
    }elseif(@(Get-ChildItem -LiteralPath $directory -Force|Select-Object -First 1).Count -gt 0){throw 'Use a new/empty dedicated secret directory; existing unrelated directory ACLs are left untouched.'}
}
if((Test-Path -LiteralPath $target) -and -not $Force){throw 'Secret file already exists; use Force for an explicit rotation.'}
if(-not $PSCmdlet.ShouldProcess($target,'Protect service credentials and restrict dedicated directory/file ACLs')){return}

function Set-SecretAcl([string]$LiteralPath,[bool]$Directory){
    # Load/edit only access rights. Reapplying a new all-sections descriptor
    # through Set-Acl can request SACL privileges that provisioning does not need.
    if($Directory){$acl=[IO.Directory]::GetAccessControl($LiteralPath,[Security.AccessControl.AccessControlSections]::Access)}
    else{$acl=[IO.File]::GetAccessControl($LiteralPath,[Security.AccessControl.AccessControlSections]::Access)}
    foreach($rule in $acl.GetAccessRules($true,$false,[Security.Principal.SecurityIdentifier])){$acl.RemoveAccessRuleSpecific($rule)}
    $acl.SetAccessRuleProtection($true,$false);$acl.SetOwner($operatorSid)
    $inherit=[Security.AccessControl.InheritanceFlags]::None
    if($Directory){$inherit=[Security.AccessControl.InheritanceFlags]'ContainerInherit,ObjectInherit'}
    foreach($sid in @($operatorSid,(New-Object Security.Principal.SecurityIdentifier('S-1-5-18')),(New-Object Security.Principal.SecurityIdentifier('S-1-5-32-544')))){
        $acl.AddAccessRule((New-Object Security.AccessControl.FileSystemAccessRule($sid,[Security.AccessControl.FileSystemRights]::FullControl,$inherit,[Security.AccessControl.PropagationFlags]::None,[Security.AccessControl.AccessControlType]::Allow)))
    }
    if($serviceSid.Value -ne $operatorSid.Value){
        $acl.AddAccessRule((New-Object Security.AccessControl.FileSystemAccessRule($serviceSid,[Security.AccessControl.FileSystemRights]::ReadAndExecute,$inherit,[Security.AccessControl.PropagationFlags]::None,[Security.AccessControl.AccessControlType]::Allow)))
    }
    if($Directory){[IO.Directory]::SetAccessControl($LiteralPath,$acl)}else{[IO.File]::SetAccessControl($LiteralPath,$acl)}
}
[void][IO.Directory]::CreateDirectory($directory)
Set-SecretAcl $directory $true
@{FormatVersion=1;ServiceSid=$serviceSid.Value;ProvisionerSid=$operatorSid.Value}|ConvertTo-Json|Set-Content -LiteralPath $marker
$values=@{};$payload=$null;$plain=$null;$temporary=$null;$json=$null
try{
    $encoding=New-Object Text.UTF8Encoding($false,$true)
    foreach($key in $Secrets.Keys){
        $value=$Secrets[$key]
        if($null -eq $value){continue}
        if($value -is [Security.SecureString]){
            $pointer=[Runtime.InteropServices.Marshal]::SecureStringToBSTR($value)
            try{$text=[Runtime.InteropServices.Marshal]::PtrToStringBSTR($pointer)}finally{[Runtime.InteropServices.Marshal]::ZeroFreeBSTR($pointer)}
        }elseif($value -is [string]){$text=$value}else{throw 'Secret values must be strings or SecureString values.'}
        $length=$encoding.GetByteCount($text)
        if([string]::IsNullOrWhiteSpace($text) -or ($key -ne 'sql_connection' -and ($length -gt 4096 -or $text -match '[\x00-\x1F\x7F]')) -or $text.Contains([char]0)){throw 'Invalid credential length or control characters.'}
        $values[$key]=$text;$text=$null
    }
    if($values.Count -eq 0){throw 'No nonempty credentials were supplied.'}
    $json=$values|ConvertTo-Json -Compress
    $payload=$encoding.GetBytes($json)
    if($payload.Length -gt 16384){throw 'Secret document exceeds16KiB.'}
    $hash=[Security.Cryptography.SHA256]::Create()
    try{$digest=$hash.ComputeHash($payload)}finally{$hash.Dispose()}
    $magic=[Text.Encoding]::ASCII.GetBytes('DCSSEC1'+[char]0)
    $plain=New-Object byte[] (40+$payload.Length)
    [Array]::Copy($magic,0,$plain,0,8);[Array]::Copy($digest,0,$plain,8,32);[Array]::Copy($payload,0,$plain,40,$payload.Length)
    Add-Type -AssemblyName System.Security
    $encrypted=[Security.Cryptography.ProtectedData]::Protect($plain,[Text.Encoding]::ASCII.GetBytes('DCS_CACHE_SECRETS_V1'),[Security.Cryptography.DataProtectionScope]::LocalMachine)
    $output='DCS-DPAPI-1:'+([BitConverter]::ToString($encrypted).Replace('-',''))
    if($output.Length -gt 65536){throw 'Protected secret file exceeds64KiB.'}
    $temporary=Join-Path $directory ('.secret-'+[guid]::NewGuid().ToString('N')+'.tmp')
    $stream=[IO.File]::Open($temporary,[IO.FileMode]::CreateNew,[IO.FileAccess]::Write,[IO.FileShare]::None)
    try{$encoded=[Text.Encoding]::UTF8.GetBytes($output);$stream.Write($encoded,0,$encoded.Length);$stream.Flush($true)}finally{$stream.Dispose()}
    Set-SecretAcl $temporary $false
    if(Test-Path -LiteralPath $target){[IO.File]::Replace($temporary,$target,$null)}else{[IO.File]::Move($temporary,$target)}
    $temporary=$null;Set-SecretAcl $target $false
}finally{
    if($payload){[Array]::Clear($payload,0,$payload.Length)}
    if($plain){[Array]::Clear($plain,0,$plain.Length)}
    $values.Clear();$json=$null;$text=$null
    if($temporary -and (Test-Path -LiteralPath $temporary)){
        $resolved=[IO.Path]::GetFullPath($temporary)
        if(-not $resolved.StartsWith($directory+[IO.Path]::DirectorySeparatorChar,[StringComparison]::OrdinalIgnoreCase)){throw 'Invalid owned temporary cleanup path.'}
        Remove-Item -LiteralPath $resolved -Force
    }
}
[pscustomobject]@{Path=$target;Protection='DPAPI LocalMachine';ServiceSid=$serviceSid.Value;RestrictedAcl=$true;RestartRequired=$true}
