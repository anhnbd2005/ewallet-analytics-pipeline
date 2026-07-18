$ErrorActionPreference = "Stop"

$KafkaContainer = "ewallet_kafka"
$KafkaBootstrapServer = "localhost:9092"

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

$KafkaTopic = $env:KAFKA_TOPIC
$KafkaPartitions = if ($env:KAFKA_TOPIC_PARTITIONS) { $env:KAFKA_TOPIC_PARTITIONS } else { "3" }
$KafkaReplicationFactor = if ($env:KAFKA_TOPIC_REPLICATION_FACTOR) { $env:KAFKA_TOPIC_REPLICATION_FACTOR } else { "1" }

if (-not $KafkaTopic) {
    throw "KAFKA_TOPIC is not set."
}

Write-Host "Waiting for Kafka..."

do {
    Start-Sleep -Seconds 2
    $status = docker inspect `
        --format='{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' `
        $KafkaContainer 2>$null
} until ($status -eq "healthy" -or $status -eq "running")

Write-Host "Creating Kafka topic $KafkaTopic..."

docker exec $KafkaContainer `
    /opt/kafka/bin/kafka-topics.sh `
    --bootstrap-server $KafkaBootstrapServer `
    --create `
    --if-not-exists `
    --topic $KafkaTopic `
    --partitions $KafkaPartitions `
    --replication-factor $KafkaReplicationFactor

Write-Host "Kafka topic initialization completed."
