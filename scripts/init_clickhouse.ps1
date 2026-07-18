$ErrorActionPreference = "Stop"

$ClickHouseContainer = "ewallet_clickhouse"

# Đọc cấu hình từ .env
Get-Content .env |
    Where-Object {
        $_ -and
        -not $_.StartsWith("#") -and
        $_.Contains("=")
    } |
    ForEach-Object {
        $name, $value = $_ -split "=", 2
        Set-Item -Path "Env:$name" -Value $value.Trim()
    }

$ClickHouseUser = $env:CLICKHOUSE_USER
$ClickHousePassword = $env:CLICKHOUSE_PASSWORD
$ClickHouseDatabase = $env:CLICKHOUSE_DB

if (-not $ClickHouseDatabase) {
    throw "CLICKHOUSE_DB is not set."
}

Write-Host "Waiting for ClickHouse..."

do {
    Start-Sleep -Seconds 2
    $status = docker inspect `
        --format='{{.State.Health.Status}}' `
        $ClickHouseContainer 2>$null
} until ($status -eq "healthy")

Write-Host "Creating database..."

Get-Content .\sql\ddl\01_create_database.sql -Raw |
    docker exec -i $ClickHouseContainer `
        clickhouse-client `
        --user $ClickHouseUser `
        --password $ClickHousePassword `
        "--param_database=$ClickHouseDatabase" `
        --multiquery

$activeDdlFiles = @(
    ".\sql\ddl\03_create_fact_wallet_transaction.sql",
    ".\sql\ddl\07_create_rejected_wallet_transaction.sql"
)

foreach ($file in $activeDdlFiles) {
    Write-Host "Executing $file"

    Get-Content $file -Raw |
        docker exec -i $ClickHouseContainer `
            clickhouse-client `
            --user $ClickHouseUser `
            --password $ClickHousePassword `
            --database $ClickHouseDatabase `
            --multiquery
}

Write-Host "Creating analytical views..."

Get-Content .\sql\views\create_analytics_views.sql -Raw |
    docker exec -i $ClickHouseContainer `
        clickhouse-client `
        --user $ClickHouseUser `
        --password $ClickHousePassword `
        --database $ClickHouseDatabase `
        --multiquery

Write-Host "ClickHouse initialization completed."
