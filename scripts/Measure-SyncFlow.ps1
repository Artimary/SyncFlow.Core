param(
    [ValidateSet('Resident','Note')]
    [string]$Entity = 'Resident',

    [ValidateSet('baseline','sync')]
    [string]$Mode = 'sync',

    [ValidateSet(1,2,4,8)]
    [int]$Nodes = 2,

    [int]$Count = 10000,
    [int]$BatchSize = 1000,
    [int]$TimeoutSec = 5000,
    [string]$Out = $null

    
    # [int]$BulkLoadTimeoutSec = 300
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$ProgressPreference = 'SilentlyContinue'

$mainJob = $null
$warmup = $null
$mainResult = $null

$Count = [Math]::Max(1, $Count)
$BatchSize = [Math]::Max(1, $BatchSize)

if ($Mode -eq 'baseline' -and $Nodes -ne 1) {
    throw "Baseline mode requires -Nodes 1."
}

$scriptRoot = $PSScriptRoot
$repoRoot = Split-Path -Parent $scriptRoot
$composeFile = Join-Path $repoRoot 'docker-compose.yml'
$artifactsRoot = Join-Path $scriptRoot 'artifacts'
$runId = '{0:yyyyMMdd-HHmmss}-{1}' -f (Get-Date), ([guid]::NewGuid().ToString('N').Substring(0, 8))
$runDir = Join-Path $artifactsRoot $runId

if (-not (Test-Path $composeFile)) {
    throw "Compose file not found: $composeFile"
}

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw "Docker CLI not found."
}

New-Item -ItemType Directory -Force -Path $runDir | Out-Null

$nodeCsv = Join-Path $runDir 'node-samples.csv'
$clusterCsv = Join-Path $runDir 'cluster-samples.csv'
$summaryCsv = Join-Path $runDir 'summary.csv'
$agentSummaryCsv = Join-Path $runDir 'agent-summary.csv'

$warmupCount = [Math]::Min($Count, [Math]::Max(10, [Math]::Min(1000, [int][Math]::Ceiling($Count * 0.01))))

$env:SYNCFLOW_ENABLED = if ($Mode -eq 'sync') { 'true' } else { 'false' }
$env:SYNCFLOW_INTERVAL_SEC = '3'
$env:SYNCFLOW_MAX_RETRIES = '10'

$profile = switch ($Nodes) {
    1 { $null }
    2 { 'scale2' }
    4 { 'scale4' }
    8 { 'scale8' }
}

$env:BUILDKIT_PROGRESS = 'plain' 

function Invoke-DockerCompose {
    param([Parameter(Mandatory)][string[]]$Args)

    $cmd = @('compose', '-f', $composeFile) + $Args

    $oldEap = $script:ErrorActionPreference
    try {
        $script:ErrorActionPreference = 'Continue'
        $raw = & docker @cmd 2>&1
    }
    finally {
        $script:ErrorActionPreference = $oldEap
    }

    if ($LASTEXITCODE -ne 0) {
        throw "Docker compose failed with exit code $LASTEXITCODE"
    }

    $output = @($raw | ForEach-Object { $_.ToString() })
    $output | Out-Host
    return $output
}

function Wait-Healthy {
    param(
        [Parameter(Mandatory)][string]$BaseUrl
    )

    while ($true) {
        try {
            $health = Invoke-RestMethod -Method Get -Uri "$BaseUrl/health"
            if ($health.status -eq 'healthy') {
                return $health
            }
        } catch {
        }

        Start-Sleep -Seconds 2
    }
}

function Parse-Percent {
    param([string]$Text)

    if ([string]::IsNullOrWhiteSpace($Text)) {
        return 0.0
    }

    return [double]::Parse(
        $Text.Trim().TrimEnd('%').Replace(',', '.'),
        [System.Globalization.CultureInfo]::InvariantCulture
    )
}

function ConvertTo-Bytes {
    param([string]$Text)

    if ([string]::IsNullOrWhiteSpace($Text)) { return 0L }

    $value = $Text.Trim()

    if ($value -match '^(?<num>[0-9]+(?:[.,][0-9]+)?)\s*(?<unit>[KMGTPE]?i?B)$') {
        $number = [double]::Parse(
            $Matches['num'].Replace(',', '.'),
            [System.Globalization.CultureInfo]::InvariantCulture
        )
        $unit = $Matches['unit']

        $factor = switch ($unit) {
            'B'   { 1 }
            'KB'  { 1000 }
            'MB'  { 1000 * 1000 }
            'GB'  { 1000 * 1000 * 1000 }
            'TB'  { 1000 * 1000 * 1000 * 1000 }
            'PB'  { 1000 * 1000 * 1000 * 1000 * 1000 }
            'KiB' { 1024 }
            'MiB' { 1024 * 1024 }
            'GiB' { 1024 * 1024 * 1024 }
            'TiB' { 1024 * 1024 * 1024 * 1024 }
            'PiB' { 1024 * 1024 * 1024 * 1024 * 1024 }
            default { 1 }
        }

        return [int64]([math]::Round($number * [double]$factor))
    }

    if ($value -match '^(?<num>[0-9]+(?:[.,][0-9]+)?)$') {
        return [int64]([double]::Parse(
            $Matches['num'].Replace(',', '.'),
            [System.Globalization.CultureInfo]::InvariantCulture
        ))
    }

    return 0L
}

function Get-ContainerPlan {
    param([int]$Nodes)

    $plan = New-Object System.Collections.Generic.List[object]

    for ($i = 1; $i -le $Nodes; $i++) {
        $plan.Add([pscustomobject]@{
            NodeIndex       = $i
            Role            = 'agent'
            Name            = "notes-agent$i"
            Container       = "notes-agent$i"
            HostUrl         = "http://localhost:500$i"
            InternalUrl     = "http://agent$($i):8080"
            InternalPeerUrl = "http://agent$($i):8080"
        })

        $plan.Add([pscustomobject]@{
            NodeIndex = $i
            Role      = 'db'
            Name      = "notes-db$i"
            Container = "notes-db$i"
        })
    }

    return $plan
}

function Register-Mesh {
    param([Parameter(Mandatory)][object[]]$Agents)

    foreach ($agent in $Agents) {
        $existing = @()
        try {
            $existing = @(Invoke-RestMethod -Method Get -Uri "$($agent.HostUrl)/api/sync/peers" -TimeoutSec 1)
        } catch {
        }

        $existing = @($existing | ForEach-Object { $_.ToString().TrimEnd('/') })

        foreach ($peer in $Agents) {
            if ($peer.NodeIndex -eq $agent.NodeIndex) {
                continue
            }

            $peerUrl = $peer.InternalUrl.TrimEnd('/')
            if ($existing -contains $peerUrl) {
                continue
            }

            try {
                Invoke-RestMethod -Method Post -Uri "$($agent.HostUrl)/api/sync/peers" -ContentType 'application/json' -TimeoutSec 1 -Body (@{ peerUrl = $peerUrl } | ConvertTo-Json)
            } catch {
                $status = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
                if ($status -ne 409) {
                    throw
                }
            }
        }
    }
}

function Get-EntityPath {
    param(
        [Parameter(Mandatory)]
        [ValidateSet('Resident','Note')]
        [string]$Entity,

        [Parameter(Mandatory)]
        [guid]$Id
    )

    switch ($Entity) {
        'Resident' { return "/api/debug/residents/$Id" }
        'Note'     { return "/api/debug/notes/$Id" }
    }
}

function Test-EntityVisible {
    param(
        [Parameter(Mandatory)][object[]]$Agents,
        [Parameter(Mandatory)][string]$Entity,
        [Parameter(Mandatory)][guid]$Id
    )

    $path = Get-EntityPath -Entity $Entity -Id $Id
    $missing = New-Object System.Collections.Generic.List[string]

    foreach ($agent in $Agents) {
        $url = "$($agent.HostUrl)$path"
        try {
            $resp = Invoke-RestMethod -Method Get -Uri $url -ErrorAction Stop
            if ($null -eq $resp) {
                $missing.Add($agent.HostUrl)
            }
        } catch {
            $missing.Add($agent.HostUrl)
        }
    }

    if ($missing.Count -gt 0) {
        Write-Host "Not yet replicated to: $($missing -join ', ')" -ForegroundColor Yellow
        return $false
    }

    return $true
}

function Get-DockerStats {
    param(
        [Parameter(Mandatory)]
        [object[]]$ContainerPlan
    )

    $byName = @{}
    foreach ($item in $ContainerPlan) {
        $byName[$item.Container] = $item
    }

    $names = @($ContainerPlan | ForEach-Object { $_.Container })
    if ($names.Count -eq 0) { return @() }

    $format = "{{.Name}}|{{.CPUPerc}}|{{.MemPerc}}|{{.MemUsage}}|{{.NetIO}}"
    $lines = @(& docker stats --no-stream --format $format @names 2>$null)

    $result = foreach ($line in $lines) {
        if ([string]::IsNullOrWhiteSpace($line)) { continue }

        $parts = $line -split '\|', 5
        if ($parts.Count -lt 5) { continue }

        $name = $parts[0].Trim()
        $plan = $byName[$name]
        if ($null -eq $plan) { continue }

        $memParts = @($parts[3] -split '\s*/\s*')
        $netParts = @($parts[4] -split '\s*/\s*')

        [pscustomobject]@{
            NodeIndex     = $plan.NodeIndex
            Role          = $plan.Role
            Name          = $plan.Name
            Container     = $name
            CpuPercent    = Parse-Percent $parts[1]
            MemPercent    = Parse-Percent $parts[2]
            MemUsedBytes  = ConvertTo-Bytes $memParts[0]
            MemLimitBytes = ConvertTo-Bytes $memParts[1]
            NetRxBytes    = ConvertTo-Bytes $netParts[0]
            NetTxBytes    = ConvertTo-Bytes $netParts[1]
            TimestampUtc   = [DateTime]::UtcNow
        }
    }

    return @($result)
}

# Expected server contract:
# POST /api/debug/load
# Body:
# {
#   "entity": "Note" | "Resident",
#   "mode": "baseline" | "sync",
#   "count": 1000,
#   "batchSize": 1000,
#   "runId": "..."
#   "batchIndex": 1,
#   "batchCount": 10
# }
# Response:
# {
#   "markerId": "guid-of-the-last-created-entity",
#   "created": 1000,
#   "batchCount": 10
# }
$bulkLoadCore = {
    param(
        [string]$BaseUrl,
        [string]$Entity,
        [int]$Count,
        [int]$BatchSize,
        [string]$RunId
    )

    $batchCount = [Math]::Ceiling($Count / $BatchSize)
    $created = 0
    $lastId = $null

    for ($batch = 0; $batch -lt $batchCount; $batch++) {
        $currentSize = [Math]::Min($BatchSize, $Count - ($batch * $BatchSize))
        
        $body = @{
            entity = $Entity
            count = $currentSize
            batchSize = $currentSize
            fullNamePrefix = "$Entity-Batch$batch-$RunId"
            addressPrefix = "Region-$(Get-Random -Minimum 1 -Maximum 100)-$batch"
        }

        try {
            $entityPath = switch ($Entity) {
                'Resident' { 'residents' }
                'Note'     { 'notes' }
                default    { throw "Unknown entity: $Entity" }
            }

            $batchSw = [System.Diagnostics.Stopwatch]::StartNew()
            $resp = Invoke-RestMethod `
                -Method Post `
                -Uri "$BaseUrl/api/debug/$entityPath/bulk" `
                -ContentType 'application/json' `
                -Body ($body | ConvertTo-Json -Depth 4)
            $batchSw.Stop()

            $created += $resp.inserted
            $lastId = $resp.lastId

            Write-Host "  Batch $($batch+1)/${batchCount}: requested=$currentSize inserted=$($resp.inserted) (LastId: $lastId) ServerElapsedMs: $($resp.elapsedMs) ClientElapsedMs: $($batchSw.ElapsedMilliseconds) "
        }
        catch {
            Write-Warning "Batch $($batch+1) failed: $($_.Exception.Message)"
            throw
        }
    }

    return [pscustomobject]@{
        LastId = $lastId
        Created = $created
        BatchCount = $batchCount
    }
}

function Start-BulkLoadJob {
    param(
        [Parameter(Mandatory)][string]$BaseUrl,
        [Parameter(Mandatory)][string]$Entity,
        [Parameter(Mandatory)][int]$Count,
        [Parameter(Mandatory)][int]$BatchSize,
        [Parameter(Mandatory)][string]$RunId
    )

    Start-Job -ScriptBlock $bulkLoadCore -ArgumentList @(
        $BaseUrl,
        $Entity,
        $Count,
        $BatchSize,
        $RunId
    )
}

function Invoke-BulkLoad {
    param(
        [Parameter(Mandatory)][string]$BaseUrl,
        [Parameter(Mandatory)][string]$Entity,
        [Parameter(Mandatory)][int]$Count,
        [Parameter(Mandatory)][int]$BatchSize,
        [Parameter(Mandatory)][string]$RunId
    )

    return & $bulkLoadCore $BaseUrl $Entity $Count $BatchSize $RunId
}

$containerPlan = @(Get-ContainerPlan -Nodes $Nodes)
$agentPlan = @($containerPlan | Where-Object Role -eq 'agent')

Write-Host "RunId: $runId"
Write-Host "Mode: $Mode  Entity: $Entity  Nodes: $Nodes  Count: $Count  BatchSize: $BatchSize"
Write-Host "Artifacts: $runDir"

try {
    Write-Host "Resetting compose state..."
    # reset compose state (stop/remove previous containers & volumes)
    $downArgs = @('down', '-v', '--remove-orphans')
    if ($profile) { $downArgs = @('--profile', $profile) + $downArgs }
    Invoke-DockerCompose -Args $downArgs

    # start containers (force rebuild so local changes are picked up)
    $upArgs = @('up', '-d', '--build', '--force-recreate', '--remove-orphans')
    if ($profile) { $upArgs = @('--profile', $profile) + $upArgs }
    Write-Host "Starting containers..."
    Invoke-DockerCompose -Args $upArgs

    # Invoke-DockerCompose $upArgs | Out-Null

    foreach ($agent in $agentPlan) {
        Write-Host "Waiting for $($agent.HostUrl)/health ..."
        Wait-Healthy -BaseUrl $agent.HostUrl | Out-Null
    }

    if ($Mode -eq 'sync' -and $agentPlan.Count -gt 1) {
        Write-Host "Registering peers..."
        Register-Mesh -Agents $agentPlan
    }

    Write-Host "Warm-up: $warmupCount records..."
    $warmup = Invoke-BulkLoad -BaseUrl $agentPlan[0].HostUrl -Entity $Entity -Count $warmupCount -BatchSize ([Math]::Min($BatchSize, $warmupCount)) -RunId "$runId-warmup"

    # ✅ ИСПРАВЛЕНИЕ: используем LastId вместо MarkerId
    if ([guid]::TryParse($warmup.LastId, [ref]([guid]::Empty))) {
        $warmupMarker = [guid]$warmup.LastId
        Write-Host "Waiting for replication of warmup data (marker: $warmupMarker)..."
        while (-not (Test-EntityVisible -Agents $agentPlan -Entity $Entity -Id $warmupMarker)) {
            Start-Sleep -Seconds 1
        }
    }

    Start-Sleep -Seconds 2

    $nodeSamples = [System.Collections.Generic.List[object]]::new()
    $clusterSamples = [System.Collections.Generic.List[object]]::new()

    function Add-Snapshot {
        param([Parameter(Mandatory)][datetime]$TimestampUtc)

        $containerNames = @($containerPlan | ForEach-Object {
            if ($_.PSObject.Properties['Container']) { $_.Container }
            elseif ($_.PSObject.Properties['Name']) { $_.Name }
        })

        # $samples = @(Get-DockerStats -ContainerNames $containerNames)
        $samples = @(Get-DockerStats -ContainerPlan $containerPlan)

        foreach ($sample in $samples) {
            $nodeSamples.Add([pscustomobject]@{
                RunId        = $runId
                TimestampUtc = $TimestampUtc.ToString('o')
                Mode         = $Mode
                Entity       = $Entity
                Nodes        = $Nodes
                BatchSize    = $BatchSize
                Count        = $Count
                Container    = $sample.Name
                Role         = $sample.Role
                NodeIndex    = $sample.NodeIndex
                CpuPercent   = [math]::Round($sample.CpuPercent, 2)
                MemPercent   = [math]::Round($sample.MemPercent, 2)
                MemUsedBytes = $sample.MemUsedBytes
                MemLimitBytes = $sample.MemLimitBytes
                NetRxBytes   = $sample.NetRxBytes
                NetTxBytes   = $sample.NetTxBytes
            })
        }

        if ($samples.Count -gt 0) {
            # Фильтруем только контейнеры-агенты, исключая базы данных (PostgreSQL)
            $agentSamples = @($samples | Where-Object Role -eq 'agent')

            if ($agentSamples.Count -gt 0) {
                $agentCount = $agentSamples.Count
                
                $clusterSamples.Add([pscustomobject]@{
                    RunId         = $runId
                    TimestampUtc  = $TimestampUtc.ToString('o')
                    Mode          = $Mode
                    Entity        = $Entity
                    Nodes         = $Nodes
                    BatchSize     = $BatchSize
                    Count         = $Count
                    Container     = '__cluster__'
                    
                    # Делим Sum на $agentCount для получения среднего на 1 контейнер
                    CpuPercent    = [math]::Round((($agentSamples | Measure-Object CpuPercent -Sum).Sum / $agentCount), 2)
                    MemPercent    = [math]::Round((($agentSamples | Measure-Object MemPercent -Sum).Sum / $agentCount), 2)
                    MemUsedBytes  = [int64](($agentSamples | Measure-Object MemUsedBytes -Sum).Sum / $agentCount)
                    MemLimitBytes = [int64](($agentSamples | Measure-Object MemLimitBytes -Sum).Sum / $agentCount)
                    NetRxBytes    = [int64](($agentSamples | Measure-Object NetRxBytes -Sum).Sum / $agentCount)
                    NetTxBytes    = [int64](($agentSamples | Measure-Object NetTxBytes -Sum).Sum / $agentCount)
                })
            }
        }
    }

    function Get-LastIdFromResult {
        param($res)

        if ($null -eq $res) { return $null }

        $items = @($res)

        # Найти последний элемент с LastId или lastId
        $candidate = $items | Where-Object {
            $_ -and (
                $_.PSObject.Properties['LastId'] -ne $null -or
                $_.PSObject.Properties['lastId'] -ne $null
            )
        } | Select-Object -Last 1

        if ($candidate) {
            if ($candidate.PSObject.Properties['LastId']) { return $candidate.LastId }
            if ($candidate.PSObject.Properties['lastId']) { return $candidate.lastId }
        }

        # Если есть единственное значение, попытаться взять его как строку/Guid
        $lastItem = $items | Select-Object -Last 1
        if ($lastItem -is [string]) {
            return $lastItem
        }

        $s = $lastItem.ToString()
        if ([guid]::TryParse($s, [ref]([guid]::Empty))) { return $s }

        return $null
    }

    $startedAtUtc = [DateTime]::UtcNow
    Add-Snapshot -TimestampUtc $startedAtUtc

    Write-Host "Main load: $Count records..."

    $mainJob = Start-BulkLoadJob `
        -BaseUrl $agentPlan[0].HostUrl `
        -Entity $Entity `
        -Count $Count `
        -BatchSize $BatchSize `
        -RunId $runId
        # -BulkLoadTimeoutSec $BulkLoadTimeoutSec

    # Дождаться завершения
    # $waited = $mainJob | Wait-Job -Timeout $TimeoutSec

    # # Robusto получить состояние job'а: Wait-Job может вернуть $null при таймауте
    # if ($waited) {
    #     $jobState = ($waited | Select-Object -Last 1).State
    # } else {
    #     $jobState = $mainJob.State
    # }

    # if ($jobState -eq 'Failed') {
    #     Write-Host "ERROR: Bulk-load job failed!" -ForegroundColor Red
    #     $mainJob | Receive-Job -ErrorAction SilentlyContinue | ForEach-Object { Write-Host $_ }
    #     throw "Bulk-load job failed."
    # }

    # if ($jobState -eq 'Running') {
    #     Write-Host "ERROR: Bulk-load job timeout after $TimeoutSec seconds!" -ForegroundColor Red
    #     $mainJob | Stop-Job
    #     throw "Bulk-load job timeout."
    # }

    # # НЕ вызывать Receive-Job здесь — оставляем чтение результата один раз в ветке 'Completed'
    # $mainResult = $null
    # $idVal = $null
    # $markerId = [guid]::Empty

    # $sw = [System.Diagnostics.Stopwatch]::StartNew()
    # $deadline = (Get-Date).AddSeconds($TimeoutSec)
    # $loadCompleted = $false
    # $replicated = $false

    # while ((Get-Date) -lt $deadline) {
    #     Add-Snapshot -TimestampUtc ([DateTime]::UtcNow)

    #     if (-not $loadCompleted) {
    #         switch ($mainJob.State) {
    #             'Completed' {
    #                 # Прочитать вывод один раз и извлечь LastId
    #                 $mainResult = $mainJob | Receive-Job -ErrorAction SilentlyContinue
    #                 $idVal = Get-LastIdFromResult $mainResult
    #                 if (-not $idVal) { throw "Bulk-load job returned no LastId." }
    #                 $markerId = [guid]$idVal
    #                 $loadCompleted = $true
    #                 Write-Host "Load completed: created=$($mainResult.Created), batches=$($mainResult.BatchCount), marker=$markerId"
    #             }
    #             'Failed' {
    #                 throw "Bulk-load job failed."
    #             }
    #             'Stopped' {
    #                 throw "Bulk-load job stopped."
    #             }
    #         }
    #     }

    #     if ($loadCompleted -and $markerId -ne [guid]::Empty) {
    #         if (Test-EntityVisible -Agents $agentPlan -Entity $Entity -Id $markerId) {
    #             $replicated = $true
    #             break
    #         }
    #     }

    #     Start-Sleep -Milliseconds 1000
    # }

    # $sw.Stop()

    $mainResult = $null
    $idVal = $null
    $markerId = [guid]::Empty

    $sw = [System.Diagnostics.Stopwatch]::StartNew()
    $loadCompleted = $false
    $replicated = $false

    while ($true) {
        Add-Snapshot -TimestampUtc ([DateTime]::UtcNow)

        switch ($mainJob.State) {
            'Completed' {
                if (-not $loadCompleted) {
                    $mainResult = $mainJob | Receive-Job -ErrorAction SilentlyContinue
                    $idVal = Get-LastIdFromResult $mainResult
                    if (-not $idVal) { throw "Bulk-load job returned no LastId." }
                    $markerId = [guid]$idVal
                    $loadCompleted = $true
                    Write-Host "Load completed: created=$($mainResult.Created), batches=$($mainResult.BatchCount), marker=$markerId"
                }
            }
            'Failed' {
                Write-Host "ERROR: Bulk-load job failed!" -ForegroundColor Red
                $mainJob | Receive-Job -ErrorAction SilentlyContinue | ForEach-Object { Write-Host $_ }
                throw "Bulk-load job failed."
            }
            'Stopped' {
                Write-Host "ERROR: Bulk-load job stopped!" -ForegroundColor Red
                throw "Bulk-load job stopped."
            }
        }

        if ($loadCompleted -and $markerId -ne [guid]::Empty) {
            if (Test-EntityVisible -Agents $agentPlan -Entity $Entity -Id $markerId) {
                $replicated = $true
                break
            }
        }

        Start-Sleep -Milliseconds 1000
    }

    $sw.Stop()

    if ($null -ne $mainJob) {
        Remove-Job -Job $mainJob -Force -ErrorAction SilentlyContinue
    }

    if ($nodeSamples.Count -eq 0 -or $clusterSamples.Count -eq 0) {
        throw "No samples collected. Check Docker, container names, and node count."
    }

    $clusterSorted = @($clusterSamples | Sort-Object TimestampUtc)
    $clusterFirst = $clusterSorted[0]
    $clusterLast = $clusterSorted[-1]

    $clusterAvgCpu = [math]::Round((($clusterSamples | Measure-Object CpuPercent -Average).Average), 2)
    $clusterPeakCpu = [math]::Round((($clusterSamples | Measure-Object CpuPercent -Maximum).Maximum), 2)

    $clusterAvgMemBytes = [int64]((($clusterSamples | Measure-Object MemUsedBytes -Average).Average))
    $clusterPeakMemBytes = [int64]((($clusterSamples | Measure-Object MemUsedBytes -Maximum).Maximum))
    $clusterAvgMemMiB = [math]::Round($clusterAvgMemBytes / 1MB, 2)
    $clusterPeakMemMiB = [math]::Round($clusterPeakMemBytes / 1MB, 2)

    $clusterNetRxDeltaBytes = [int64]($clusterLast.NetRxBytes - $clusterFirst.NetRxBytes)
    $clusterNetTxDeltaBytes = [int64]($clusterLast.NetTxBytes - $clusterFirst.NetTxBytes)
    $clusterNetDeltaBytes = [int64](($clusterLast.NetRxBytes + $clusterLast.NetTxBytes) - ($clusterFirst.NetRxBytes + $clusterFirst.NetTxBytes))

    $agentSamples = @($nodeSamples | Where-Object Role -eq 'agent')
    $agentSummaries = foreach ($group in ($agentSamples | Group-Object Container)) {
        $samples = @($group.Group | Sort-Object TimestampUtc)
        if ($samples.Count -eq 0) { continue }

        $first = $samples[0]
        $last = $samples[-1]

        $avgCpu = [math]::Round((($samples | Measure-Object CpuPercent -Average).Average), 2)
        $peakCpu = [math]::Round((($samples | Measure-Object CpuPercent -Maximum).Maximum), 2)

        $avgMemBytes = [int64]((($samples | Measure-Object MemUsedBytes -Average).Average))
        $peakMemBytes = [int64]((($samples | Measure-Object MemUsedBytes -Maximum).Maximum))

        [pscustomobject]@{
            RunId          = $runId
            Container      = $group.Name
            NodeIndex      = $samples[0].NodeIndex
            AvgCpuPercent  = $avgCpu
            PeakCpuPercent = $peakCpu
            AvgMemMB      = [math]::Round($avgMemBytes / 1MB, 2)
            PeakMemMB     = [math]::Round($peakMemBytes / 1MB, 2)
            NetRxDeltaMB   = [math]::Round(($last.NetRxBytes - $first.NetRxBytes) / 1MB, 2)
            NetTxDeltaMB   = [math]::Round(($last.NetTxBytes - $first.NetTxBytes) / 1MB, 2)
            SampleCount    = $samples.Count
        }
    }

    $logicalCores = [Environment]::ProcessorCount
    $hostMemoryBytes = 0L
    try {
        $hostMemoryBytes = [int64]((Get-CimInstance Win32_OperatingSystem).TotalVisibleMemorySize * 1KB)
    } catch {
    }

    $hostCpuAvgPercentApprox = if ($logicalCores -gt 0) { [math]::Round($clusterAvgCpu / $logicalCores, 2) } else { $null }
    $hostCpuPeakPercentApprox = if ($logicalCores -gt 0) { [math]::Round($clusterPeakCpu / $logicalCores, 2) } else { $null }
    $hostMemPeakPercentApprox = if ($hostMemoryBytes -gt 0) { [math]::Round(($clusterPeakMemBytes / $hostMemoryBytes) * 100, 2) } else { $null }

    $summary = [pscustomobject]@{
        RunId                   = $runId
        StartedAtUtc            = $startedAtUtc.ToString('o')
        FinishedAtUtc           = [DateTime]::UtcNow.ToString('o')
        Mode                    = $Mode
        Entity                  = $Entity
        Nodes                   = $Nodes
        Count                   = $Count
        BatchSize               = $BatchSize
        WarmupCount             = $warmupCount
        LogicalCores            = $logicalCores
        HostMemoryMB           = [math]::Round($hostMemoryBytes / 1MB, 2)
        MarkerId                = $markerId.ToString()
        LoadCompleted           = $loadCompleted
        Replicated              = $replicated
        ElapsedMs               = $sw.ElapsedMilliseconds
        ClusterAvgCpuPercent    = $clusterAvgCpu
        ClusterPeakCpuPercent   = $clusterPeakCpu
        ClusterAvgMemMB        = $clusterAvgMemMiB
        ClusterPeakMemMB       = $clusterPeakMemMiB
        ClusterNetRxDeltaMB    = [math]::Round($clusterNetRxDeltaBytes / 1MB, 2)
        ClusterNetTxDeltaMB    = [math]::Round($clusterNetTxDeltaBytes / 1MB, 2)
        ClusterNetDeltaMB      = [math]::Round($clusterNetDeltaBytes / 1MB, 2)
        HostCpuAvgPercentApprox = $hostCpuAvgPercentApprox
        HostCpuPeakPercentApprox = $hostCpuPeakPercentApprox
        HostMemPeakPercentApprox = $hostMemPeakPercentApprox
        NodeSamplesCsv          = $nodeCsv
        ClusterSamplesCsv       = $clusterCsv
        SummaryCsv              = $summaryCsv
        AgentSummaryCsv         = $agentSummaryCsv
    }

    $nodeSamples | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $nodeCsv
    $clusterSamples | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $clusterCsv
    if ($agentSummaries) {
        $agentSummaries | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $agentSummaryCsv
    }
    $summary | Export-Csv -NoTypeInformation -Encoding UTF8 -Path $summaryCsv

    Write-Host ""
    $summary | Select-Object RunId, Mode, Entity, Nodes, Count, BatchSize, ElapsedMs, Replicated, LoadCompleted, ClusterAvgCpuPercent, ClusterPeakCpuPercent, ClusterPeakMemMB, ClusterNetDeltaMB, HostCpuPeakPercentApprox, HostMemPeakPercentApprox, MarkerId |
        Format-Table -AutoSize

    if ($agentSummaries) {
        Write-Host ""
        Write-Host "Agent summary:"
        $agentSummaries | Sort-Object NodeIndex, Container |
            Format-Table -AutoSize
    }

    if ($Out) {
        $clusterNetTxDeltaMB = [math]::Round($clusterNetTxDeltaBytes / 1MB, 2)
        $summaryOut = [pscustomobject]@{
            system       = if ($Mode -eq 'sync') { 'SyncFlow.Core' } else { 'Baseline' }
            batchSize    = $BatchSize
            runs         = 1
            avgElapsedMs = $sw.ElapsedMilliseconds
            avgCpuPct    = $clusterAvgCpu
            avgMemMb     = $clusterAvgMemMiB
            avgNetTxMb   = $clusterNetTxDeltaMB
            notes        = ""
        }
        $json = $summaryOut | ConvertTo-Json
        $utf8NoBom = New-Object System.Text.UTF8Encoding $false
        [System.IO.File]::WriteAllText($Out, $json, $utf8NoBom)
        Write-Host "Exported JSON summary to $Out"
    }

    Write-Host ""
    Write-Host "Saved:"
    Write-Host "  $nodeCsv"
    Write-Host "  $clusterCsv"
    Write-Host "  $summaryCsv"
    Write-Host "  $agentSummaryCsv"

    # if (-not $loadCompleted -or -not $replicated) {
    #     throw "Run finished with timeout. Inspect CSVs in $runDir"
    # }
}
finally {
    if ($null -ne $mainJob) {
        Remove-Job -Job $mainJob -Force -ErrorAction SilentlyContinue
    }
}