#requires -Version 7.0
$ErrorActionPreference = 'Stop'
Set-StrictMode -Version Latest

$repoRoot = [IO.Path]::GetFullPath((Join-Path $PSScriptRoot '..'))
$pwsh = (@(Get-Command pwsh -CommandType Application -ErrorAction Stop))[0].Source
$runners = @(
    'scripts/client-smoke.ps1',
    'scripts/object-versioning-smoke.ps1',
    'scripts/lifecycle-expiration-smoke.ps1',
    'scripts/bucket-cors-smoke.ps1'
)

foreach ($runner in $runners) {
    $path = Join-Path $repoRoot $runner
    & $pwsh -NoLogo -NoProfile -File $path | Out-Null
    if ($LASTEXITCODE -ne 0) { throw "No-run validation failed: $runner" }
}

$corsRunner = Join-Path $repoRoot 'scripts/bucket-cors-smoke.ps1'
$parameters = (Get-Command $corsRunner).Parameters
foreach ($mode in 'Run', 'PostgresOnly') {
    if ($parameters[$mode].ParameterType -ne [switch]) { throw "Bucket CORS mode is not a switch: $mode" }
}
$conflict = @(& $pwsh -NoLogo -NoProfile -File $corsRunner -Run -PostgresOnly 2>&1)
# A run that reaches execution emits validation results on stdout even on failure.
if ($LASTEXITCODE -ne 1 -or $conflict.Count -eq 0 -or $conflict.Where({ $_ -isnot [System.Management.Automation.ErrorRecord] }).Count -ne 0) {
    throw 'Bucket CORS runner did not reject conflicting modes before execution'
}

Write-Host 'client smoke runner behavior: 5 passed; 0 failed'
