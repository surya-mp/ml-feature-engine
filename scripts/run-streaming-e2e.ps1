param([int]$TimeoutSeconds = 180)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
$run = [guid]::NewGuid().ToString("N").Substring(0,12)
$project = "feverify$run"
$infra = @("compose","-f","compose.yaml","-f","compose.integration.yaml","-f","compose.streaming.yaml")
$test = @("compose","-p",$project,"-f","compose.verify.yaml")
$originalJob = $env:MATERIALIZATION_JOB_ID
$originalTopic = $env:VERIFY_TOPIC
$env:VERIFY_TOPIC = "orders-$run"
$topic = $env:VERIFY_TOPIC
$customer = "customer-$run"
$entity = "test_$run"
$stream = "stream_count_$run"
$batch = "batch_count_$run"
$inputFile = Join-Path ([IO.Path]::GetTempPath()) "orders-$run.jsonl"
function DockerRun($arguments) {
    & docker @arguments
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed ($LASTEXITCODE): $arguments" }
}
function Api($path, $body=$null) {
    if ($null -eq $body) { return Invoke-RestMethod "$base$path" -TimeoutSec 8 }
    return Invoke-RestMethod "$base$path" -TimeoutSec 30 -Method Post -ContentType application/json -Body (ConvertTo-Json -Depth 12 -InputObject $body)
}
function Await($description,[scriptblock]$probe) {
    $until=[DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    do {
        try { $result=& $probe; if ($result) { return $result } } catch { $last=$_.Exception.Message }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $until)
    throw "Timed out waiting for $description. $last"
}
function Order($number,$time) {
    @{eventId="$run-$number";entity=$entity;entityId=$customer;source=$topic;eventTimestamp="2026-01-15T10:$($time):00Z";values=@{order_id="o-$number";amount=(20.25*$number)}}
}
function Publish($orders) {
    $lines = $orders | ForEach-Object { ConvertTo-Json -Compress -Depth 5 $_ }
    $lines | docker @infra exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic $topic
    if ($LASTEXITCODE -ne 0) { throw "Producer failed" }
}
function Submit($feature,$backfill) {
    Api "/v1/materializations" @{features=@($feature); start="2026-01-15T00:00:00Z";end="2026-01-16T00:00:00Z";backfill=$backfill}
}
function Checkpoint($offset) {
    Await "checkpoint covering offset $offset" {
        $c=Api "/v1/materializations/$($job.id)/checkpoint"
        $progress=$c.sourceOffset | ConvertFrom-Json
        if ($c.jobId -eq $job.id -and $progress.nextOffsets."$($topic):0" -eq $offset -and $c.watermark -and
            ([DateTimeOffset]$c.watermark).UtcDateTime -ge [datetime]"2026-01-15T10:00:29Z") { $c }
    }
}
function Counts($feature) {
    $events=@("10:00:30","10:01:30","10:02:30") | ForEach-Object { @{entityId=$customer;eventTimestamp="2026-01-15T$($_)Z"} }
    $dataset=Api "/v1/datasets/execute" @{entity=$entity;features=@($feature);events=$events;missingValuePolicy="KEEP_NULLS"}
    ($dataset.rows | ForEach-Object {$_.features.$feature}) -join ","
}
function CountOnline { (Api "/v1/online/$entity/$customer").values.$stream }
try {
    DockerRun ($infra + @("up","-d","postgres","cassandra","iceberg-rest","localstack","kafka"))
    Await "Cassandra" { & docker @infra exec -T cassandra cqlsh -e 'describe cluster' 2>$null | Out-Null; $LASTEXITCODE -eq 0 } | Out-Null
    foreach ($name in @($topic,"$topic-dlq")) {
        DockerRun ($infra + @("exec","-T","kafka","/opt/kafka/bin/kafka-topics.sh","--bootstrap-server","kafka:9092","--create","--topic",$name,"--partitions","1","--replication-factor","1"))
    }
    DockerRun ($test + @("build","verify-engine","verify-flink"))
    DockerRun ($test + @("up","-d","verify-engine"))
    $address=DockerRun ($test + @("port","verify-engine","8080"))
    $base="http://$address"
    Await "engine" { (Api "/actuator/health").status -eq "UP" } | Out-Null
    Api "/v1/entities" @{name=$entity;joinKey="customer_id"} | Out-Null
    foreach ($f in @($stream,$batch)) {
        $mode=if ($f -eq $stream) {"STREAM"} else {"BATCH"}
        Api "/v1/features" @{name=$f;entity=$entity;valueType="long";expression="count(order_id) over 1h";sources=@($topic);dependencies=@();computeMode=$mode;owner=$project} | Out-Null
    }
    $job=Submit $stream $false
    $env:MATERIALIZATION_JOB_ID=$job.id
    DockerRun ($test + @("up","-d","verify-flink","verify-worker"))
    $orders=@((Order 1 "00"),(Order 2 "01"),(Order 3 "02"))
    Publish $orders[0..1]
    Await "two orders in Cassandra" { (CountOnline) -eq 2 } | Out-Null
    $ck=Checkpoint 2
    Write-Host "Before restart: job=$($job.id) progress=$($ck.sourceOffset) watermark=$($ck.watermark)"
    DockerRun ($test + @("stop","verify-worker"))
    DockerRun ($test + @("restart","verify-engine"))
    $base="http://$(DockerRun ($test + @('port','verify-engine','8080')))"
    Await "restarted engine" { (Api "/actuator/health").status -eq "UP" } | Out-Null
    $restored=Checkpoint 2
    if ((CountOnline) -ne 2) { throw "Online state lost on restart" }
    DockerRun ($test + @("start","verify-worker"))
    Publish @($orders[1])
    $replay=Checkpoint 3
    if ((CountOnline) -ne 2) { throw "Replay double counted" }
    Publish @($orders[2])
    Await "restored rolling aggregate" { (CountOnline) -eq 3 } | Out-Null
    $final=Checkpoint 4
    # Kafka commits and the API callback are separate checkpoint-completion listeners.
    Await "committed Kafka offset 4 and zero lag" {
        $group=DockerRun ($infra + @("exec","-T","kafka","/opt/kafka/bin/kafka-consumer-groups.sh","--bootstrap-server","kafka:9092","--describe","--group",$topic))
        ($group -join " ") -match "$topic\s+$topic\s+0\s+4\s+4\s+0"
    } | Out-Null
    $streamCounts=Counts $stream
    if ($streamCounts -ne "1,2,3") {throw "Incorrect Iceberg history: $streamCounts"}
    DockerRun ($test + @("stop","verify-flink","verify-worker"))
    $sparkJob=Submit $batch $true
    $json=$orders + @($orders[1]) | ForEach-Object { ConvertTo-Json $_ -Compress -Depth 5 }
    [IO.File]::WriteAllLines($inputFile,[string[]]$json,(New-Object Text.UTF8Encoding($false)))
    DockerRun ($test + @("run","--rm","-T","-v","$($inputFile):/input.jsonl:ro","verify-spark","/opt/spark/bin/spark-submit","--master","local[2]","--driver-memory","512m","--conf","spark.sql.shuffle.partitions=2","/jobs/backfill.py","http://$project-verify-engine-1:8080",$sparkJob.id,"/input.jsonl"))
    $batchCounts=Counts $batch
    if ($batchCounts -ne $streamCounts -or (Api "/v1/materializations/$($sparkJob.id)").status -ne "SUCCEEDED") {throw "Spark backfill parity failed: $batchCounts"}
    Add-Type -AssemblyName System.Net.Http
    $client=New-Object Net.Http.HttpClient
    $samples=New-Object 'Collections.Generic.List[double]'
    $total=[Diagnostics.Stopwatch]::StartNew()
    try {
        for ($i=0;$i -lt 25;$i++) {
            $requests=1..8 | ForEach-Object { @{clock=[Diagnostics.Stopwatch]::StartNew(); task=$client.GetStringAsync("$base/v1/online/$entity/$customer")} }
            foreach ($request in $requests) {
                $response=$request.task.GetAwaiter().GetResult()
                $samples.Add($request.clock.Elapsed.TotalMilliseconds)
                if (($response | ConvertFrom-Json).values.$stream -ne 3) {throw "Incorrect load-test response"}
            }
        }
    } finally { $client.Dispose() }
    $total.Stop()
    $sorted=$samples | Sort-Object
    Write-Host ("PASS recovery, Kafka offset 4, Iceberg and Spark counts $batchCounts. Cassandra-backed REST: 200 reads, concurrency 8, {0:N1} req/s, observed p50 {1:N1} ms, p95 {2:N1} ms" -f (200/$total.Elapsed.TotalSeconds),$sorted[99],$sorted[189])
} catch {
    & docker @test logs --tail=40 verify-engine verify-flink verify-worker | Out-Host
    throw
} finally {
    & docker @test down
    if (Test-Path -LiteralPath $inputFile) {Remove-Item -LiteralPath $inputFile}
    $env:MATERIALIZATION_JOB_ID=$originalJob
    $env:VERIFY_TOPIC=$originalTopic
}
