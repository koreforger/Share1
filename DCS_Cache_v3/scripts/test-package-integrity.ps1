#requires -Version 5.1
param([Parameter(Mandatory=$true)][string]$ArchivePath)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$directory=Join-Path $root ('.local/package-integrity-'+[guid]::NewGuid().ToString('N'))
[void](New-Item -ItemType Directory -Path $directory)
Add-Type -AssemblyName System.IO.Compression.FileSystem
Add-Type -AssemblyName System.IO.Compression
$results=New-Object 'System.Collections.Generic.List[object]';$passed=$false
function ReplaceEntry($Archive,[string]$Name,[string]$Text){
    $old=$Archive.GetEntry($Name);if(-not $old){$old=$Archive.GetEntry($Name.Replace('/','\'))};if($old){$old.Delete()}
    $entry=$Archive.CreateEntry($Name);$writer=New-Object IO.StreamWriter($entry.Open(),[Text.UTF8Encoding]::new($false))
    try{$writer.Write($Text)}finally{$writer.Dispose()}
}
try{
    foreach($case in @('corrupt-file','unlisted-file','missing-sdk')){
        $copy=Join-Path $directory ($case+'.zip');Copy-Item -LiteralPath $ArchivePath -Destination $copy
        $archive=[IO.Compression.ZipFile]::Open($copy,[IO.Compression.ZipArchiveMode]::Update)
        try{
            switch($case){
                'corrupt-file'{ReplaceEntry $archive 'web/dist/index.html' 'corrupted synthetic package asset';$reason='Package integrity failure'}
                'unlisted-file'{ReplaceEntry $archive 'unexpected.txt' 'unlisted synthetic package file';$reason='Unlisted package files'}
                'missing-sdk'{
                    $reader=New-Object IO.StreamReader($archive.GetEntry('bundle-manifest.json').Open())
                    try{$manifest=$reader.ReadToEnd()|ConvertFrom-Json}finally{$reader.Dispose()}
                    $name='packages/Dcs.MemLib.'+$manifest.Version+'.nupkg'
                    $entry=$archive.GetEntry($name);if(-not $entry){$entry=$archive.GetEntry($name.Replace('/','\'))};$entry.Delete()
                    $manifest.Files=@($manifest.Files|Where-Object Path -ne $name)
                    ReplaceEntry $archive 'bundle-manifest.json' ($manifest|ConvertTo-Json -Depth 7)
                    $reason='Required SDK NuGet package missing'
                }
            }
        }finally{$archive.Dispose()}
        $log=Join-Path $directory ($case+'.log');$oldPreference=$ErrorActionPreference
        try{$ErrorActionPreference='Continue';& powershell.exe -NoProfile -File (Join-Path $PSScriptRoot 'test-package.ps1') -ArchivePath $copy -Port 17239 *> $log;$code=$LASTEXITCODE}finally{$ErrorActionPreference=$oldPreference}
        if($code -eq 0 -or -not (Get-Content -LiteralPath $log -Raw).Contains($reason)){throw ('Package rejection check failed: '+$case)}
        $results.Add([pscustomobject]@{Case=$case;Passed=$true;ExpectedReason=$reason})
        Write-Output ('PASS rejected '+$case)
    }
    $passed=$true
}finally{
    @{Passed=$passed;Cases=$results.ToArray();Utc=[DateTime]::UtcNow.ToString('o')}|ConvertTo-Json -Depth 5|Set-Content -LiteralPath (Join-Path $directory 'result.json') -Encoding UTF8
    Write-Output ('Evidence: '+$directory)
}
