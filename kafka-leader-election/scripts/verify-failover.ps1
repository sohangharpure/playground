# Kills and freezes the current leader of each adapter, then checks for duplicates and gaps.
# Run from the kafka-leader-election folder after: docker compose up -d --build
$ErrorActionPreference = 'Continue'
$adapters = @(
    @{ Name = 'trades'; Ports = @{ 'trades-node1' = 8081; 'trades-node2' = 8082 } },
    @{ Name = 'prices'; Ports = @{ 'prices-node1' = 8083; 'prices-node2' = 8084 } }
)
$script:failed = $false

function Get-Leader($ports, $exclude) {
    $deadline = (Get-Date).AddSeconds(90)
    while ((Get-Date) -lt $deadline) {
        $leaders = @($ports.Keys | Where-Object { $_ -ne $exclude } | Where-Object {
            try { (Invoke-RestMethod "http://localhost:$($ports[$_])/leader" -TimeoutSec 2).leader } catch { $false }
        })
        if ($leaders.Count -eq 1) { return $leaders[0] }
        Start-Sleep -Seconds 1
    }
    throw "No single leader among $($ports.Keys -join ', ')"
}

function Read-Topic($topic) {
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:19092 --topic $topic --from-beginning --isolation-level read_committed --timeout-ms 8000 2>$null
}

foreach ($a in $adapters) {
    $leader = Get-Leader $a.Ports
    Write-Host "[$($a.Name)] leader is $leader - killing it"
    docker compose kill $leader 2>$null | Out-Null
    $next = Get-Leader $a.Ports $leader
    Write-Host "[$($a.Name)] $next took over"
    docker compose start $leader 2>$null | Out-Null
    Start-Sleep -Seconds 15

    $leader = Get-Leader $a.Ports
    Write-Host "[$($a.Name)] leader is $leader - freezing it"
    docker compose pause $leader 2>$null | Out-Null
    $next = Get-Leader $a.Ports $leader
    Write-Host "[$($a.Name)] $next took over"
    Start-Sleep -Seconds 15
    docker compose unpause $leader 2>$null | Out-Null
    Start-Sleep -Seconds 20
    $now = Get-Leader $a.Ports
    Write-Host "[$($a.Name)] after the frozen node woke up, the only leader is $now"
}

# Stop all writers before counting: the reader only finishes once a topic goes quiet.
docker compose stop price-feed 2>$null | Out-Null
Start-Sleep -Seconds 10   # let the price adapter catch up
docker compose stop trades-node1 trades-node2 prices-node1 prices-node2 2>$null | Out-Null

function Test-Sequence($label, $numbers) {
    $numbers = @($numbers)
    $unique = @($numbers | Sort-Object -Unique)
    $duplicates = $numbers.Count - $unique.Count
    $gaps = 0
    if ($unique.Count) { $gaps = $unique[-1] - $unique[0] + 1 - $unique.Count }
    $result = 'PASS'
    if ($unique.Count -eq 0 -or $duplicates -ne 0 -or $gaps -ne 0) { $result = 'FAIL'; $script:failed = $true }
    Write-Host "[$label] records=$($numbers.Count) duplicates=$duplicates gaps=$gaps $result"
}

Test-Sequence 'trades.out' (Read-Topic 'trades.out' | ForEach-Object { if ($_ -match '"sequence":(\d+)') { [long]$Matches[1] } })
Test-Sequence 'prices.out' (Read-Topic 'prices.out' | ForEach-Object { if ($_ -match '^tick-(\d+)\|') { [long]$Matches[1] } })

docker compose start trades-node1 trades-node2 prices-node1 prices-node2 price-feed 2>$null | Out-Null
if ($script:failed) { exit 1 }
