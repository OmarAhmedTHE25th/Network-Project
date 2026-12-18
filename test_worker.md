# Worker Integration Tests

Run these commands from the repository root in one PowerShell session. Python
must be on `PATH`. Each server writes to a file so verbose output cannot block
the server process. The helper functions put a timeout on each process and
stop the server before the next test.

```powershell
New-Item -ItemType Directory -Force logs, results | Out-Null

function Start-RjdapServer {
    param([string]$Name, [string[]]$Options)
    Start-Process -FilePath "python" `
        -ArgumentList (@("-u", "mock_server.py") + $Options) `
        -PassThru `
        -RedirectStandardOutput "logs\$Name-server.log" `
        -RedirectStandardError "logs\$Name-server.err"
}

function Wait-RjdapServer {
    param([System.Diagnostics.Process]$Server, [int]$TimeoutMs = 120000)
    if (-not $Server.WaitForExit($TimeoutMs)) {
        Stop-Process -Id $Server.Id
        throw "Mock server exceeded its timeout."
    }
}

function Invoke-RjdapWorker {
    param([string]$Name, [string[]]$Options, [int]$TimeoutMs = 30000)
    $worker = Start-Process -FilePath "python" `
        -ArgumentList (@("-u", "worker.py") + $Options) `
        -PassThru `
        -RedirectStandardOutput "logs\$Name-worker.log" `
        -RedirectStandardError "logs\$Name-worker.err"
    if (-not $worker.WaitForExit($TimeoutMs)) {
        Stop-Process -Id $worker.Id
        throw "$Name worker exceeded its timeout."
    }
    if (-not (Select-String -Path "logs\$Name-worker.log" `
            -Pattern "FINAL SUMMARY" -Quiet)) {
        Get-Content "logs\$Name-worker.log"
        Get-Content "logs\$Name-worker.err"
        throw "$Name worker did not finish normally."
    }
    Select-String -Path "logs\$Name-worker.log" -Pattern "FINAL SUMMARY"
}

function Assert-RjdapCompletion {
    param([string]$Name, [int]$Expected)
    if (-not (Select-String -Path "logs\$Name-server.log" `
            -Pattern "ALL TASKS COMPLETED unique=$Expected/$Expected" `
            -Quiet)) {
        Get-Content "logs\$Name-server.log" -Tail 30
        throw "$Name did not complete all $Expected unique tasks."
    }
    Select-String -Path "logs\$Name-server.log" `
        -Pattern "ALL TASKS COMPLETED"
}
```

## T1 — One worker, 1000 tasks, no loss

```powershell
$server = Start-RjdapServer "t1" @("--tasks", "1000")
try {
    Invoke-RjdapWorker "t1" @("1", "--idle-timeout", "15") 30000
    Wait-RjdapServer $server 30000
    Assert-RjdapCompletion "t1" 1000
    Import-Csv results\worker_1_summary.csv
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T2 — Four workers share 1000 tasks

```powershell
$server = Start-RjdapServer "t2" @("--tasks", "1000")
try {
    python -u run_workers.py --timeout 60
    if ($LASTEXITCODE -ne 0) { throw "run_workers.py failed." }
    Wait-RjdapServer $server 60000
    Assert-RjdapCompletion "t2" 1000
    1..4 | ForEach-Object { Import-Csv "results\worker_${_}_summary.csv" }
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T3 — 10% worker and server loss, fixed seed

```powershell
$server = Start-RjdapServer "t3" @("--tasks", "1000", "--drop-ack-prob", "0.10", "--seed", "1")
try {
    python -u run_workers.py --drop-prob 0.10 --seed 1 --timeout 120
    if ($LASTEXITCODE -ne 0) { throw "run_workers.py failed." }
    Wait-RjdapServer $server 120000
    Assert-RjdapCompletion "t3" 1000
    1..4 | ForEach-Object { Import-Csv "results\worker_${_}_summary.csv" }
    $t3Count = (1..4 | ForEach-Object {
        (Import-Csv "results\worker_${_}_summary.csv").total_retransmissions
    } | Measure-Object -Sum).Sum
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T4 — 150 ms delayed ACK

```powershell
$server = Start-RjdapServer "t4" @("--tasks", "20", "--ack-delay-ms", "150")
try {
    Invoke-RjdapWorker "t4" @("1", "--idle-timeout", "15") 30000
    Wait-RjdapServer $server 30000
    Assert-RjdapCompletion "t4" 20
    $metrics = Import-Csv results\worker_1_metrics.csv
    $metrics | Select-Object -First 3 task_id, attempts, rto_ms_at_send, rtt_ms
    if ($metrics[0].rto_ms_at_send -eq $metrics[1].rto_ms_at_send) {
        throw "RTO did not adapt after the first RTT sample."
    }
    $summary = Import-Csv results\worker_1_summary.csv
    $summary
    if ([int]$summary.total_retransmissions -ne 0) {
        throw "Delayed ACK caused a retransmission."
    }
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T5 — Worker 1 crashes after three tasks

```powershell
$server = Start-RjdapServer "t5" @("--tasks", "1000")
try {
    python -u run_workers.py --kill-worker 1 --kill-after 3 --timeout 120
    if ($LASTEXITCODE -ne 0) { throw "run_workers.py failed." }
    Wait-RjdapServer $server 120000
    Assert-RjdapCompletion "t5" 1000
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T6 — Server never ACKs

```powershell
$server = Start-RjdapServer "t6" @("--tasks", "3", "--never-ack")
try {
    Invoke-RjdapWorker "t6" @("1", "--max-retries", "5", "--idle-timeout", "15") 30000
    Wait-RjdapServer $server 30000
    Assert-RjdapCompletion "t6" 3
    $summary = Import-Csv results\worker_1_summary.csv
    $summary
    if ([int]$summary.gave_up_count -ne 3) {
        throw "Worker did not give up once per task."
    }
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T7 — Garbage packets and a wrong-task ACK

```powershell
$server = Start-RjdapServer "t7" @("--tasks", "20", "--send-garbage", "--wrong-ack-first")
try {
    Invoke-RjdapWorker "t7" @("1", "--idle-timeout", "15") 30000
    Wait-RjdapServer $server 30000
    Assert-RjdapCompletion "t7" 20
    if (-not (Select-String -Path logs\t7-worker.log `
            -Pattern "BAD PACKET" -Quiet)) {
        throw "Worker did not log and ignore the garbage packet."
    }
    if (-not (Select-String -Path logs\t7-worker.log `
            -Pattern "wrong-task ACK_RESULT" -Quiet)) {
        throw "Worker did not log and ignore the wrong-task ACK."
    }
    Select-String -Path logs\t7-worker.log -Pattern "BAD PACKET|wrong-task ACK_RESULT"
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```

## T8 — Repeat T3 with the same seed

Run T3's same server and worker options again using a different log name, then
compare the retransmission totals. Keep this PowerShell session open so
`$t3Count` from T3 remains set.

```powershell
$server = Start-RjdapServer "t8" @("--tasks", "1000", "--drop-ack-prob", "0.10", "--seed", "1")
try {
    python -u run_workers.py --drop-prob 0.10 --seed 1 --timeout 120
    if ($LASTEXITCODE -ne 0) { throw "run_workers.py failed." }
    Wait-RjdapServer $server 120000
    Assert-RjdapCompletion "t8" 1000
    $t8Count = (1..4 | ForEach-Object {
        (Import-Csv "results\worker_${_}_summary.csv").total_retransmissions
    } | Measure-Object -Sum).Sum
    "T3 retransmissions: $t3Count; T8 retransmissions: $t8Count"
    if ($t3Count -ne $t8Count) { throw "Seeded retransmission totals differ." }
} finally {
    if (-not $server.HasExited) { Stop-Process -Id $server.Id }
}
```
