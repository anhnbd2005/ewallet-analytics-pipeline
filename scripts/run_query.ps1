param(
    [Parameter(Mandatory = $true)]
    [string]$QueryFile
)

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
$ClickHouseHttpPort = if ($env:CLICKHOUSE_HTTP_PORT) { $env:CLICKHOUSE_HTTP_PORT } else { "8123" }
$ClickHouseUrl = "http://localhost:$ClickHouseHttpPort"

if (-not $ClickHouseDatabase) {
    throw "CLICKHOUSE_DB is not set."
}

if (-not (Test-Path $QueryFile)) {
    Write-Error "Query file not found: $QueryFile"
    exit 1
}

$result = Invoke-WebRequest -UseBasicParsing `
    -Uri "$ClickHouseUrl/?user=$ClickHouseUser&password=$ClickHousePassword&database=$ClickHouseDatabase" `
    -Method Post `
    -InFile $QueryFile `
    -ContentType "text/plain"

$result.Content
