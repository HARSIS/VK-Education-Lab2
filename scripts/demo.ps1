# Windows PowerShell 5.1 / PowerShell 7. Run from the repository root.
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
$OutputEncoding = New-Object System.Text.UTF8Encoding($false)

function Invoke-Compose {
    # Windows PowerShell can turn native stderr (including Java warnings) into
    # terminating errors with ErrorActionPreference=Stop. Check the exit code instead.
    $ErrorActionPreference = 'Continue'
    & docker compose @args
    $code = $LASTEXITCODE
    if ($code -ne 0) { throw "Docker Compose command failed (exit $code): $args" }
}

function Wait-Count($sql, [int[]]$expected) {
    $ErrorActionPreference = 'Continue'
    for ($i=0; $i -lt 120; $i++) {
        $answer = & docker compose exec -T trino trino --output-format TSV --execute $sql 2> evidence/trino-wait-stderr.txt
        $code = $LASTEXITCODE
        $value = ($answer | Out-String).Trim()
        if ($code -eq 0 -and $value -match '^\d+$' -and $expected -contains [int]$value) {
            return [int]$value
        }
        if ($i % 6 -eq 0) {
            Write-Host "Waiting for Iceberg history: expected $($expected -join ' or '); result='$value'; Trino exit=$code"
        }
        Start-Sleep -Seconds 5
    }
    throw 'Timed out waiting for Iceberg history. Check evidence/trino-wait-stderr.txt and docker compose logs --tail=100 spark trino connect.'
}

New-Item -ItemType Directory -Force evidence | Out-Null
Invoke-Compose up -d

# Allow a completed demo to be inspected again without replaying the source changes.
$count = Wait-Count 'SELECT count(*) FROM iceberg.silver.robot_history' @(2,6)
if ($count -eq 2) {
    Write-Host 'Initial history ready. Applying the PostgreSQL demo once.'
    $ErrorActionPreference = 'Continue'
    try {
        Get-Content -Raw -Encoding UTF8 postgres/demo.sql -ErrorAction Stop | docker compose exec -T postgres psql -U factory -d factory -v ON_ERROR_STOP=1
        $code = $LASTEXITCODE
        if ($code -ne 0) { throw "Postgres demo failed (exit $code)" }
    } finally { $ErrorActionPreference = 'Stop' }
} else {
    Write-Host 'Six history versions already present. Skipping source changes.'
}
$null = Wait-Count 'SELECT count(*) FROM iceberg.silver.robot_history' @(6)
Invoke-Compose ps -a | Tee-Object -FilePath evidence/compose-ps.txt
$ErrorActionPreference = 'Continue'
try {
    & docker ps | Tee-Object -FilePath evidence/docker-ps.txt
    $code = $LASTEXITCODE
    if ($code -ne 0) { throw "docker ps failed (exit $code)" }
} finally { $ErrorActionPreference = 'Stop' }
Invoke-Compose logs --no-color --tail 100 spark | Tee-Object -FilePath evidence/spark-log.txt
Invoke-Compose exec -T trino trino --execute (Get-Content -Raw -Encoding UTF8 sql/analytics.sql) | Tee-Object -FilePath evidence/analytics.txt
Invoke-Compose exec -T trino trino --execute (Get-Content -Raw -Encoding UTF8 sql/verify.sql) | Tee-Object -FilePath evidence/verify.txt
Write-Host 'Check that all six verification columns are true.'
