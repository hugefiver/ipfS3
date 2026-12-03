function Protect-ClusterDiagnosticLine {
    param([AllowEmptyString()][string]$Line)
    $safe = $Line
    $safe = [regex]::Replace($safe, '(Swarm key fingerprint: )[0-9a-f]{32}(?=\s*$)', '$1[redacted]')
    $safe = [regex]::Replace($safe, '(?m)^/key/swarm/psk/1\.0\.0/\s*$', '[REDACTED_SWARM_KEY_HEADER]')
    $safe = [regex]::Replace($safe, '(?m)^/base16/\s*$', '[REDACTED_SWARM_KEY_HEADER]')
    $safe = [regex]::Replace($safe, '(?<![0-9A-Fa-f])[0-9A-Fa-f]{64}(?![0-9A-Fa-f])', '[REDACTED_HEX]')
    $safe = [regex]::Replace(
        $safe,
        '(?i)((?:"?)(?:PeerID|peer_id|peer-id)(?:"?)\s*[:=]\s*)(?:"[^"]*"|''[^'']*''|[^\s,;]+)',
        '$1[REDACTED_PEER_ID]'
    )
    $safe = [regex]::Replace(
        $safe,
        '(?i)(/p2p/)[1-9A-HJ-NP-Za-km-z]+',
        '$1[REDACTED_PEER_ID]'
    )
    $safe = [regex]::Replace(
        $safe,
        '(?<![1-9A-HJ-NP-Za-km-z])12D3Koo[1-9A-HJ-NP-Za-km-z]{20,}(?![1-9A-HJ-NP-Za-km-z])',
        '[REDACTED_PEER_ID]'
    )
    if ($safe -match '(?i)\b(?:peer(?:[_-]?id)?|peerid|identity|peerstore)\b') {
        $safe = [regex]::Replace(
            $safe,
            '(?<![1-9A-HJ-NP-Za-km-z])Qm[1-9A-HJ-NP-Za-km-z]{44}(?![1-9A-HJ-NP-Za-km-z])',
            '[REDACTED_PEER_ID]'
        )
    }
    $safe
}

function Write-SanitizedClusterDiagnostics {
    param(
        [Parameter(Mandatory)][string[]]$ComposeArgs,
        [Parameter(Mandatory)][string]$FailureMessage
    )
    $rawDiagnosticLines = @(
        docker compose @ComposeArgs logs --no-color postgres kubo-a kubo-b kubo-c swarm-bootstrap cluster-a cluster-b gateway 2>&1
    )
    $diagnosticExit = $LASTEXITCODE
    foreach ($rawLine in $rawDiagnosticLines) {
        [Console]::Out.WriteLine((Protect-ClusterDiagnosticLine -Line "$rawLine"))
    }
    if ($diagnosticExit -ne 0) { throw "$FailureMessage (exit=$diagnosticExit)" }
}
