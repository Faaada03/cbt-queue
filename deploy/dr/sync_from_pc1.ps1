param(
    [Parameter(Mandatory = $true)]
    [string]$PrimaryIP,
    [int]$PrimaryPort = 15432,
    [int]$IntervalSeconds = 20
)

$ErrorActionPreference = 'Stop'
$database = 'cbt'
$dbUser = if ($env:PGUSER) { $env:PGUSER } else { 'cbt' }
$repoRoot = (Resolve-Path (Join-Path $PSScriptRoot '..\..')).Path
Push-Location $repoRoot
if (-not $env:PGPASSWORD) {
    $envLine = Get-Content (Join-Path $repoRoot '.env') | Where-Object { $_ -match '^PG_PASSWORD=' } | Select-Object -First 1
    if ($envLine) { $env:PGPASSWORD = $envLine.Substring('PG_PASSWORD='.Length) }
}
if (-not $env:PGPASSWORD) { throw 'Atur PGPASSWORD atau PG_PASSWORD di file .env.' }
$dbPassword = $env:PGPASSWORD

while ($true) {
    try {
        $dump = & pg_dump --host=$PrimaryIP --port=$PrimaryPort --username=$dbUser --dbname=$database --data-only --inserts --no-owner --no-privileges
        if ($LASTEXITCODE -ne 0) { throw "pg_dump keluar dengan kode $LASTEXITCODE" }
        $sql = ($dump -join "`n")
        # pg_dump 16.16 can emit psql restriction markers that are unknown to this project's psql 16.6.
        # This is a data-only INSERT dump; remove only its matching wrapper pair for compatibility.
        $restrict = [regex]::Match($sql, '(?m)^\\restrict ([A-Za-z0-9]+)\r?$')
        if ($restrict.Success) {
            $key = [regex]::Escape($restrict.Groups[1].Value)
            $restrictPattern = "(?m)^\\restrict $key\r?\n"
            $unrestrictPattern = "(?m)^\\unrestrict $key\r?\n?"
            if ([regex]::Matches($sql, $restrictPattern).Count -ne 1 -or [regex]::Matches($sql, $unrestrictPattern).Count -ne 1) {
                throw 'Pasangan penanda psql dari pg_dump tidak lengkap atau tidak cocok.'
            }
            $sql = [regex]::Replace($sql, $restrictPattern, '')
            $sql = [regex]::Replace($sql, $unrestrictPattern, '')
        }
        # pg_dump tidak memiliki --on-conflict-do-nothing; tambahkan konflik idempoten per INSERT.
        $sql = [regex]::Replace($sql, '(?s)(INSERT INTO .*?);', '$1 ON CONFLICT DO NOTHING;')
        $dumpPath = Join-Path $env:TEMP 'cbt-queue-dr-sync.sql'
        [System.IO.File]::WriteAllText($dumpPath, $sql, (New-Object System.Text.UTF8Encoding($false)))
        docker compose cp $dumpPath 'citus_coordinator:/tmp/dr-sync.sql'
        if ($LASTEXITCODE -ne 0) { throw "Penyalinan dump keluar dengan kode $LASTEXITCODE" }
        docker compose exec -T citus_coordinator psql -v ON_ERROR_STOP=1 -U $dbUser -d $database -f /tmp/dr-sync.sql
        if ($LASTEXITCODE -ne 0) { throw "Impor lokal keluar dengan kode $LASTEXITCODE" }
        Write-Host "[$(Get-Date -Format s)] Sinkronisasi berhasil dari $PrimaryIP" -ForegroundColor Green
    }
    catch {
        Write-Host "[$(Get-Date -Format s)] Sinkronisasi dari $PrimaryIP gagal: $_" -ForegroundColor Yellow
    }
    Start-Sleep -Seconds $IntervalSeconds
}
Pop-Location

