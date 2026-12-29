$ErrorActionPreference = "Stop"
Get-Content "$PSScriptRoot/../examples/synthetic-source-events.jsonl" -Raw | docker compose -f compose.yaml -f compose.streaming.yaml exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic feature-events
Write-Host "Published synthetic source events to Kafka topic feature-events."
