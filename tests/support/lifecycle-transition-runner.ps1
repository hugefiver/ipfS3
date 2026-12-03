function Protect-MachinePaths(
    [string]$Text,
    [string]$RepositoryRoot,
    [string]$UserProfile = [Environment]::GetFolderPath('UserProfile')
) {
    $roots = @(
        @{value=$RepositoryRoot; replacement='[REPO]'},
        @{value=$UserProfile; replacement='[USER_HOME]'}
    )
    foreach ($root in $roots) {
        if ([string]::IsNullOrWhiteSpace($root.value)) { continue }
        $normal = $root.value.TrimEnd('\', '/')
        $parts = @($normal -split '[\\/]' | ForEach-Object { [regex]::Escape($_) })
        $pattern = $parts -join '(?:\\{1,2}|/)'
        $Text = [regex]::Replace($Text, $pattern, $root.replacement, [Text.RegularExpressions.RegexOptions]::IgnoreCase)
    }
    $Text = [regex]::Replace($Text, '(?:\\{2,4}\?\\{1,2}|//\?/)(?=\[(?:REPO|USER_HOME)\])', '')
    return $Text
}

function Get-OwnedCleanupInventory([string]$Project) {
    $containers = @(docker ps -aq --filter "label=com.docker.compose.project=$Project" 2>&1)
    $containerExit = $LASTEXITCODE
    $volumes = @(docker volume ls -q --filter "label=com.docker.compose.project=$Project" 2>&1)
    $volumeExit = $LASTEXITCODE
    $networks = @(docker network ls -q --filter "label=com.docker.compose.project=$Project" 2>&1)
    $networkExit = $LASTEXITCODE
    return @(
        @{kind='containers'; command='docker ps -aq --filter <owned-project-label>'; output=($containers -join "`n"); exit_code=$containerExit},
        @{kind='volumes'; command='docker volume ls -q --filter <owned-project-label>'; output=($volumes -join "`n"); exit_code=$volumeExit},
        @{kind='networks'; command='docker network ls -q --filter <owned-project-label>'; output=($networks -join "`n"); exit_code=$networkExit}
    )
}

function Assert-OwnedCleanupInventory([Collections.IDictionary]$Receipt, [object[]]$Inventories) {
    $Receipt.cleanup_inventory = $Inventories
    $invalid = $Inventories.Count -ne 3
    foreach ($inventory in $Inventories) {
        if ($inventory.exit_code -ne 0 -or -not [string]::IsNullOrWhiteSpace($inventory.output)) { $invalid = $true }
    }
    if ($invalid) {
        $Receipt.status = 'FAIL'
        throw 'Owned cleanup inventory failed or resources remain'
    }
}
