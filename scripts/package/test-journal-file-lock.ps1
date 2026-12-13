$ErrorActionPreference='Stop'
. (Join-Path $PSScriptRoot '../../deploy/windows/Offline-Upgrade.ps1')
$dir=Join-Path ([IO.Path]::GetTempPath()) ('kafdeck-journal-'+[guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $dir | Out-Null
try {
    $path=Join-Path $dir 'state.json'
    Write-UpgradeJournal $path @{revision=1}
    $ready=Join-Path $dir 'ready'
    $job=Start-Job -ArgumentList $path,$ready -ScriptBlock {
        param($target,$signal)
        $stream=[IO.File]::Open($target,[IO.FileMode]::Open,[IO.FileAccess]::Read,[IO.FileShare]::Read)
        try { [IO.File]::WriteAllText($signal,'ready'); Start-Sleep -Seconds 2 } finally { $stream.Dispose() }
    }
    $deadline=[DateTime]::UtcNow.AddSeconds(15)
    while (!(Test-Path -LiteralPath $ready)) { if ([DateTime]::UtcNow -gt $deadline) { throw 'Lock fixture did not start.' }; Start-Sleep -Milliseconds 50 }
    Write-UpgradeJournal $path @{revision=2}
    if ((Get-Content -Raw -LiteralPath $path | ConvertFrom-Json).revision -ne 2) { throw 'Journal was not replaced.' }
    Wait-Job $job | Out-Null
    if ($job.State -ne 'Completed') { throw 'Lock fixture failed.' }
    'Journal replacement succeeded after the transient Windows file lock.'
} finally {
    if ($job) { Remove-Job $job -Force -ErrorAction SilentlyContinue }
    Remove-Item -LiteralPath $dir -Recurse -Force -ErrorAction SilentlyContinue
}
