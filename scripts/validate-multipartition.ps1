param([int]$TimeoutSeconds = 120)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
$id=[guid]::NewGuid().ToString("N").Substring(0,12)
$project="femulti$id"
$topic="multi-$id"
$previousTopic=$env:VERIFY_TOPIC
$previousJob=$env:MATERIALIZATION_JOB_ID
$env:VERIFY_TOPIC=$topic
$test=@("compose","-p",$project,"-f","compose.verify.yaml")
$infra=@("compose","-f","compose.yaml","-f","compose.integration.yaml","-f","compose.streaming.yaml")
$entity="entity_$id"
$feature="count_$id"
function DockerRun($arguments) { & docker @arguments; if ($LASTEXITCODE -ne 0) {throw "Docker command failed"} }
function Api($path,$body=$null) {
    if ($null -eq $body) { return Invoke-RestMethod "$base$path" -TimeoutSec 8 }
    Invoke-RestMethod "$base$path" -TimeoutSec 30 -Method Post -ContentType "application/json" -Body (ConvertTo-Json -Depth 8 $body)
}
function Await($description,[scriptblock]$probe) {
    $deadline=[datetime]::UtcNow.AddSeconds($TimeoutSeconds)
    do {
        try { $value=& $probe; if ($value) {return $value} } catch {$last=$_.Exception.Message}
        Start-Sleep -Seconds 2
    } while ([datetime]::UtcNow -lt $deadline)
    throw "Timed out waiting for $description. $last"
}
function Checkpoint($total) {
    Await "partition offsets totalling $total" {
        $checkpoint=Api "/v1/materializations/$($job.id)/checkpoint"
        $offsets=($checkpoint.sourceOffset | ConvertFrom-Json).nextOffsets
        if ($null -ne $offsets."$($topic):0" -and $null -ne $offsets."$($topic):1" -and
            ($offsets."$($topic):0" + $offsets."$($topic):1") -eq $total) { $checkpoint }
    }
}
function Publish {
    $lines=1..2 | ForEach-Object {
        $key = if ($_ -eq 1) { "a" } else { "d" }
        $record = @{eventId="$id-$_";source=$topic;entity=$entity;entityId="customer-$id-$_";eventTimestamp="2026-01-15T10:00:00Z";values=@{order_id="order-$_"}} | ConvertTo-Json -Compress -Depth 5
        "$key|$record"
    }
    $lines | docker @infra exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $topic --property parse.key=true --property "key.separator=|"
    if ($LASTEXITCODE -ne 0) {throw "Kafka publish failed"}
}
try {
    foreach ($name in @($topic,"$topic-dlq")) {
        DockerRun ($infra + @("exec","-T","kafka","/opt/kafka/bin/kafka-topics.sh","--bootstrap-server","kafka:9092","--create","--topic",$name,"--partitions","2","--replication-factor","1"))
    }
    DockerRun ($test + @("up","-d","verify-engine"))
    $base="http://$(DockerRun ($test + @('port','verify-engine','8080')))"
    Await "engine" {(Api "/actuator/health").status -eq "UP"} | Out-Null
    Api "/v1/entities" @{name=$entity;joinKey="id"} | Out-Null
    Api "/v1/features" @{name=$feature;entity=$entity;valueType="long";expression="count(order_id) over 1h";sources=@($topic);dependencies=@();computeMode="STREAM";owner=$project} | Out-Null
    $job=Api "/v1/materializations" @{features=@($feature);start="2026-01-15T00:00:00Z";end="2026-01-16T00:00:00Z";backfill=$false}
    $env:MATERIALIZATION_JOB_ID=$job.id
    DockerRun ($test + @("up","-d","verify-flink","verify-worker"))
    Publish
    $before=Checkpoint 2
    foreach ($n in 1..2) { Await "customer $n value" { (Api "/v1/online/$entity/customer-$id-$n").values.$feature -eq 1 } | Out-Null }
    DockerRun ($test + @("stop","verify-worker"))
    DockerRun ($test + @("restart","verify-engine"))
    $base="http://$(DockerRun ($test + @('port','verify-engine','8080')))"
    Await "engine restart" {(Api "/actuator/health").status -eq "UP"} | Out-Null
    Checkpoint 2 | Out-Null
    DockerRun ($test + @("start","verify-worker"))
    Publish
    $after=Checkpoint 4
    foreach ($n in 1..2) {
        if ((Api "/v1/online/$entity/customer-$id-$n").values.$feature -ne 1) {throw "Duplicate changed customer $n"}
    }
    Write-Host "PASS two partitions and worker/engine restart. Before: $($before.sourceOffset). After replay: $($after.sourceOffset)."
} catch {
    & docker @test logs --tail=20 verify-flink verify-worker | Out-Host
    throw
} finally {
    & docker @test down
    $env:VERIFY_TOPIC=$previousTopic
    $env:MATERIALIZATION_JOB_ID=$previousJob
}
