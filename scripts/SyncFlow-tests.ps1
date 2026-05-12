param(
    [ValidateSet(1, 2, 4, 8)]
    [int]$Nodes = 2,

    [int]$PayloadSizeKb = 64,
    [int]$IntervalMs = 1000,
    [int]$TimeoutSec = 240,

    [string]$TitlePrefix = "syncflow",
    [string]$RawCsv = ".\artifacts\syncflow-node-samples.csv",
    [string]$ClusterCsv = ".\artifacts\syncflow-cluster-samples.csv",
    [string]$SummaryCsv = ".\artifacts\syncflow-summary.csv"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

function Parse-Percent {
    param([string]$Text)
    [double]::Parse($Text.Trim().TrimEnd('%'), [System.Globalization.CultureInfo]::InvariantCulture)
}

function Parse-SizeToBytes {
    param([string]$Text)

    $value = $Text.Trim()
    if ($value -match '^([0-9]+(?:[.,][0-9]+)?)\s*([KMGTPE]?i?B)$') {
        $number = [double]::Parse($Matches[1].Replace(',', '.'), [System.Globalization.CultureInfo]::InvariantCulture)
        $unit = $Matches[2]

        $factor = switch ($unit) {
            'B'   { 1 }
            'kB'  { 1e3 }
            'KB'  { 1e3 }
            'KiB' { 1024 }
            'MB'  { 1e6 }
            'MiB' { 1024 * 1024 }
            'GB'  { 1e9 }
            'GiB' { 1024 * 1024 * 1024 }
            'TB'  { 1e12 }
            'TiB' { 1024 * 1024 * 1024 * 1024 }
            default { 1 }
        }

        return [int64]($number * $factor)
    }

    return 0L
}

function Wait-Healthy {
    param(
        [string]$BaseUrl,
        [int]$TimeoutSec
    )

    $deadline = (Get-Date).AddSeconds($TimeoutSec)

    while ((Get-Date) -lt $deadline) {
        try {
            $health = Invoke-RestMethod -Method Get -Uri "$BaseUrl/health" -TimeoutSec 5
            if ($health.status -eq 'healthy') { return }
        } catch {}

        Start-Sleep -Seconds 2
    }

    throw "Timeout waiting for $BaseUrl/health"
}

function Register-Mesh {
    param([array]$Agents)

    foreach ($agent in $Agents) {
        $existing = @()
        try {
            $existing = @(Invoke-RestMethod -Method Get -Uri "$($agent.HostUrl)/api/sync/peers" -TimeoutSec 5)
        } catch {}

        $existing = @($existing | ForEach-Object { $_.ToString().TrimEnd('/') })

        foreach ($peer in $Agents) {
            if ($peer.Index -eq $agent.Index) { continue }

            $peerUrl = $peer.InternalPeerUrl.TrimEnd('/')
            if ($existing -contains $peerUrl) { continue }

            Invoke-RestMethod -Method Post -Uri "$($agent.HostUrl)/api/sync/peers" -ContentType 'application/json' -TimeoutSec 5 -Body (@{ peerUrl = $peerUrl } | ConvertTo-Json)
        }
    }
}

function Create-Note {
    param(
        [string]$BaseUrl,
        [string]$Title,
        [string]$Content
    )

    Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/notes" -ContentType 'application/json' -TimeoutSec 30 -Body (@{ title = $Title; content = $Content } | ConvertTo-Json -Depth 4)
}

function Test-NoteVisible {
    param(
        [string]$BaseUrl,
        [guid]$Id
    )

    try {
        $null = Invoke-RestMethod -Method Get -Uri "$BaseUrl/api/notes/$Id" -TimeoutSec 5
        return $true
    } catch {
        return $false
    }
}

function Get-DockerStats {
    param([string[]]$Containers)

    $format = "{{.Name}}|{{.CPUPerc}}|{{.MemPerc}}|{{.MemUsage}}|{{.NetIO}}"
    $lines = & docker stats --no-stream --format $format @Containers 2>$null

    foreach ($line in $lines) {
        if ([string]::IsNullOrWhiteSpace($line)) { continue }

        $parts = $line -split '\|', 5
        if ($parts.Count -lt 5) { continue }

        $memParts = $parts[3] -split '\s*/\s*'
        $netParts = $parts[4] -split '\s*/\s*'

        [pscustomobject]@{
            Container     = $parts[0].Trim().TrimStart('/')
            CpuPercent    = Parse-Percent $parts[1]
            MemPercent    = Parse-Percent $parts[2]
            MemUsedBytes   = Parse-SizeToBytes $memParts[0]
            MemLimitBytes  = if ($memParts.Count -gt 1) { Parse-SizeToBytes $memParts[1] } else { 0L }
            NetRxBytes    = Parse-SizeToBytes $netParts[0]
            NetTxBytes    = if ($netParts.Count -gt 1) { Parse-SizeToBytes $netParts[1] } else { 0L }
        }
    }
}

$runId = [guid]::NewGuid().ToString('N')
$startedAtUtc = [DateTime]::UtcNow
$logicalCores = [Environment]::ProcessorCount

$hostMemoryBytes = 0L
try {
    $hostMemoryBytes = [int64]((Get-CimInstance Win32_OperatingSystem).TotalVisibleMemorySize * 1KB)
} catch {}

$agents = for ($i = 1; $i -le $Nodes; $i++) {
    [pscustomobject]@{
        Index = $i
        HostUrl = "http://localhost:500$i"
        InternalPeerUrl = "http://agent$i:8080"
        Container = "notes-agent$i"
    }
}

foreach ($path in @($RawCsv, $ClusterCsv, $SummaryCsv)) {
    $dir = Split-Path -Path $path
    if ($dir) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
}

foreach ($agent in $agents) {
    Wait-Healthy -BaseUrl $agent.HostUrl -TimeoutSec $TimeoutSec
}

if ($Nodes -gt 1) {
    Register-Mesh -Agents $agents
}

$payloadBytes = [Math]::Max(1, $PayloadSizeKb) * 1024
$content = 'x' * $payloadBytes
$title = "$TitlePrefix-n$Nodes-p$PayloadSizeKb-$runId"

$created = Create-Note -BaseUrl $agents[0].HostUrl -Title $title -Content $content
$noteId = [guid]$created.id

$nodeSamples = [System.Collections.Generic.List[object]]::new()
$clusterSamples = [System.Collections.Generic.List[object]]::new()

$sw = [System.Diagnostics.Stopwatch]::StartNew()
$deadline = (Get-Date).AddSeconds($TimeoutSec)
$replicated = $false

while ((Get-Date) -lt $deadline) {
    $timestamp = [DateTime]::UtcNow
    $samples = @(Get-DockerStats -Containers ($agents.Container))

    foreach ($sample in $samples) {
        $nodeSamples.Add([pscustomobject]@{
            RunId          = $runId
            StartedAtUtc   = $startedAtUtc.ToString('o')
            ScenarioNodes  = $Nodes
            PayloadSizeKb  = $PayloadSizeKb
            TimestampUtc   = $timestamp.ToString('o')
            Container      = $sample.Container
            CpuPercent     = [math]::Round($sample.CpuPercent, 2)
            MemPercent     = [math]::Round($sample.MemPercent, 2)
            MemUsedBytes   = $sample.MemUsedBytes
            MemLimitBytes  = $sample.MemLimitBytes
            MemUsedMiB     = [math]::Round($sample.MemUsedBytes / 1MB, 2)
            MemLimitMiB    = [math]::Round($sample.MemLimitBytes / 1MB, 2)
            NetRxBytes     = $sample.NetRxBytes
            NetTxBytes     = $sample.NetTxBytes
            NetRxMiB       = [math]::Round($sample.NetRxBytes / 1MB, 2)
            NetTxMiB       = [math]::Round($sample.NetTxBytes / 1MB, 2)
            NoteId         = $noteId
        })
    }

    if ($samples.Count -gt 0) {
        $clusterSamples.Add([pscustomobject]@{
            RunId         = $runId
            StartedAtUtc  = $startedAtUtc.ToString('o')
            ScenarioNodes = $Nodes
            PayloadSizeKb = $PayloadSizeKb
            TimestampUtc  = $timestamp.ToString('o')
            CpuPercent    = [math]::Round((($samples | Measure-Object CpuPercent -Sum).Sum), 2)
            MemPercent    = [math]::Round((($samples | Measure-Object MemPercent -Sum).Sum), 2)
            MemUsedBytes  = [int64](($samples | Measure-Object MemUsedBytes -Sum).Sum)
            NetRxBytes    = [int64](($samples | Measure-Object NetRxBytes -Sum).Sum)
            NetTxBytes    = [int64](($samples | Measure-Object NetTxBytes -Sum).Sum)
            MemUsedMiB    = [math]::Round((($samples | Measure-Object MemUsedBytes -Sum).Sum) / 1MB, 2)
            NetRxMiB      = [math]::Round((($samples | Measure-Object NetRxBytes -Sum).Sum) / 1MB, 2)
            NetTxMiB      = [math]::Round((($samples | Measure-Object NetTxBytes -Sum).Sum) / 1MB, 2)
            NoteId        = $noteId
        })
    }

    $replicated = $true
    foreach ($agent in $agents) {
        if (-not (Test-NoteVisible -BaseUrl $agent.HostUrl -Id $noteId)) {
            $replicated = $false
            break
        }
    }

    if ($replicated) { break }
    Start-Sleep -Milliseconds $IntervalMs
}

$sw.Stop()

if ($nodeSamples.Count -eq 0 -or $clusterSamples.Count -eq 0) {
    throw "No samples collected. Check Docker, container names, and node count."
}

$nodeSamples | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $RawCsv
$clusterSamples | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $ClusterCsv

$scenarioAvgCpu = [math]::Round((($clusterSamples | Measure-Object CpuPercent -Average).Average), 2)
$scenarioPeakCpu = [math]::Round((($clusterSamples | Measure-Object CpuPercent -Maximum).Maximum), 2)

$scenarioAvgMemBytes = [int64]((($clusterSamples | Measure-Object MemUsedBytes -Average).Average))
$scenarioPeakMemBytes = [int64]((($clusterSamples | Measure-Object MemUsedBytes -Maximum).Maximum))
$scenarioAvgMemMiB = [math]::Round($scenarioAvgMemBytes / 1MB, 2)
$scenarioPeakMemMiB = [math]::Round($scenarioPeakMemBytes / 1MB, 2)

$scenarioNetRxDeltaBytes = [int64]($clusterSamples[-1].NetRxBytes - $clusterSamples[0].NetRxBytes)
$scenarioNetTxDeltaBytes = [int64]($clusterSamples[-1].NetTxBytes - $clusterSamples[0].NetTxBytes)
$scenarioNetDeltaBytes = [int64](($clusterSamples[-1].NetRxBytes + $clusterSamples[-1].NetTxBytes) - ($clusterSamples[0].NetRxBytes + $clusterSamples[0].NetTxBytes))

$hostCpuAvgPercentApprox = if ($logicalCores -gt 0) { [math]::Round($scenarioAvgCpu / $logicalCores, 2) } else { $null }
$hostCpuPeakPercentApprox = if ($logicalCores -gt 0) { [math]::Round($scenarioPeakCpu / $logicalCores, 2) } else { $null }
$hostMemPeakPercentApprox = if ($hostMemoryBytes -gt 0) { [math]::Round(($scenarioPeakMemBytes / $hostMemoryBytes) * 100, 2) } else { $null }

$nodeSummaries = foreach ($group in ($nodeSamples | Group-Object Container)) {
    $samples = @($group.Group | Sort-Object TimestampUtc)
    $first = $samples[0]
    $last = $samples[-1]

    $avgMemBytes = [int64]((($samples | Measure-Object MemUsedBytes -Average).Average))
    $peakMemBytes = [int64]((($samples | Measure-Object MemUsedBytes -Maximum).Maximum))
    $avgCpu = [math]::Round((($samples | Measure-Object CpuPercent -Average).Average), 2)
    $peakCpu = [math]::Round((($samples | Measure-Object CpuPercent -Maximum).Maximum), 2)

    [pscustomobject]@{
        RunId          = $runId
        StartedAtUtc   = $startedAtUtc.ToString('o')
        ScenarioNodes  = $Nodes
        PayloadSizeKb  = $PayloadSizeKb
        Container      = $group.Name
        Samples        = $samples.Count
        AvgCpuPercent  = $avgCpu
        PeakCpuPercent = $peakCpu
        AvgMemBytes    = $avgMemBytes
        PeakMemBytes   = $peakMemBytes
        AvgMemMiB      = [math]::Round($avgMemBytes / 1MB, 2)
        PeakMemMiB     = [math]::Round($peakMemBytes / 1MB, 2)
        NetRxDeltaBytes = [int64]($last.NetRxBytes - $first.NetRxBytes)
        NetTxDeltaBytes = [int64]($last.NetTxBytes - $first.NetTxBytes)
        NetDeltaBytes   = [int64](($last.NetRxBytes + $last.NetTxBytes) - ($first.NetRxBytes + $first.NetTxBytes))
        NetRxDeltaMiB   = [math]::Round(($last.NetRxBytes - $first.NetRxBytes) / 1MB, 2)
        NetTxDeltaMiB   = [math]::Round(($last.NetTxBytes - $first.NetTxBytes) / 1MB, 2)
        NetDeltaMiB     = [math]::Round((($last.NetRxBytes + $last.NetTxBytes) - ($first.NetRxBytes + $first.NetTxBytes)) / 1MB, 2)
        SyncElapsedMs   = $sw.ElapsedMilliseconds
        Replicated      = $replicated
        NoteId          = $noteId
    }
}

$scenarioSummary = [pscustomobject]@{
    RunId                    = $runId
    StartedAtUtc             = $startedAtUtc.ToString('o')
    ScenarioNodes            = $Nodes
    PayloadSizeKb            = $PayloadSizeKb
    Container                = '__scenario__'
    Samples                  = $clusterSamples.Count
    AvgCpuPercent            = $scenarioAvgCpu
    PeakCpuPercent           = $scenarioPeakCpu
    HostCpuAvgPercentApprox  = $hostCpuAvgPercentApprox
    HostCpuPeakPercentApprox = $hostCpuPeakPercentApprox
    LogicalCores             = $logicalCores
    HostMemoryMiB            = [math]::Round($hostMemoryBytes / 1MB, 2)
    AvgMemBytes              = $scenarioAvgMemBytes
    PeakMemBytes             = $scenarioPeakMemBytes
    AvgMemMiB                = $scenarioAvgMemMiB
    PeakMemMiB               = $scenarioPeakMemMiB
    HostMemPeakPercentApprox = $hostMemPeakPercentApprox
    NetRxDeltaBytes          = $scenarioNetRxDeltaBytes
    NetTxDeltaBytes          = $scenarioNetTxDeltaBytes
    NetDeltaBytes            = $scenarioNetDeltaBytes
    NetRxDeltaMiB            = [math]::Round($scenarioNetRxDeltaBytes / 1MB, 2)
    NetTxDeltaMiB            = [math]::Round($scenarioNetTxDeltaBytes / 1MB, 2)
    NetDeltaMiB              = [math]::Round($scenarioNetDeltaBytes / 1MB, 2)
    SyncElapsedMs            = $sw.ElapsedMilliseconds
    Replicated               = $replicated
    NoteId                   = $noteId
}

$summary = @($scenarioSummary) + @($nodeSummaries)
$summary | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $SummaryCsv

if (-not $replicated) {
    Write-Warning "Replication timeout after $TimeoutSec seconds."
}

Write-Host "RunId: $runId"
Write-Host "Sync time: $($sw.ElapsedMilliseconds) ms"
Write-Host "Note ID: $noteId"
Write-Host "Raw metrics: $RawCsv"
Write-Host "Cluster metrics: $ClusterCsv"
Write-Host "Summary: $SummaryCsv"
$summary | Format-Table -AutoSize