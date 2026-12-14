#requires -Version 5.1
param([switch]$AsJson)
$ErrorActionPreference='Stop'
$root=Split-Path -Parent $PSScriptRoot
$lines=[IO.File]::ReadAllLines((Join-Path $root 'ROADMAP.md'))
$items=@(); $seen=@{}
foreach ($line in $lines) {
    if ($line -match '^- \[(?<done>[ x])\] (?<id>[A-Z]+-\d+) \u2014 (?<text>.+)$') {
        if ($seen.ContainsKey($Matches.id)) { throw 'Duplicate roadmap ID.' }
        $seen[$Matches.id]=$true
        $items+= [pscustomobject]@{Id=$Matches.id;Done=$Matches.done -eq 'x';Description=$Matches.text}
    }
}
if ($items.Count -eq 0) { throw 'No roadmap items parsed.' }
$accepted=@($items|Where-Object Done)
$result=[pscustomobject][ordered]@{
    ProductionReady=$false
    TotalItems=$items.Count
    AcceptedItems=$accepted.Count
    OutstandingItems=$items.Count-$accepted.Count
    AcceptedIds=@($accepted.Id)
    Resume=@($lines|Where-Object { $_ -match '^\d+\. (Current work|Next):' })
    Items=$items
    Note='Counts are checklist items of unequal size, not a percent-complete estimate. Read WORK_LOG.md for acceptance evidence.'
}
if ($AsJson) { $result|ConvertTo-Json -Depth 5 } else { $result|Select-Object ProductionReady,TotalItems,AcceptedItems,OutstandingItems,AcceptedIds,Resume,Note|Format-List }
