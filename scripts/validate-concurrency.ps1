param([int]$Pairs = 20)
$ErrorActionPreference = "Stop"
Set-Location (Join-Path $PSScriptRoot "..")
$id = [guid]::NewGuid().ToString("N").Substring(0,12)
$project = "feconcurrency$id"
$compose = @("compose","-p",$project,"-f","compose.verify.yaml")
$entity = "race_$id"
$a = "race_a_$id"
$b = "race_b_$id"
function DockerRun($arguments) {
    & docker @arguments
    if ($LASTEXITCODE -ne 0) { throw "Docker command failed" }
}
function Post($path,$body) {
    Invoke-RestMethod "$base$path" -Method Post -ContentType application/json -Body (ConvertTo-Json -Depth 10 $body)
}
try {
    DockerRun ($compose + @("up","-d","--build","--scale","verify-engine=2","verify-engine"))
    $port = DockerRun ($compose + @("port","--index","1","verify-engine","8080"))
    $port2 = DockerRun ($compose + @("port","--index","2","verify-engine","8080"))
    $base = "http://$port"
    $base2 = "http://$port2"
    $deadline = [datetime]::UtcNow.AddSeconds(90)
    do {
        try { $ready = (Invoke-RestMethod "$base/actuator/health" -TimeoutSec 3).status -eq "UP" } catch { $ready=$false }
        if (!$ready) { Start-Sleep -Seconds 2 }
    } until ($ready -or [datetime]::UtcNow -gt $deadline)
    if (!$ready) { throw "Engine did not start" }
    do {
        try { $ready = (Invoke-RestMethod "$base2/actuator/health" -TimeoutSec 3).status -eq "UP" } catch { $ready=$false }
        if (!$ready) { Start-Sleep -Seconds 2 }
    } until ($ready -or [datetime]::UtcNow -gt $deadline)
    if (!$ready) { throw "Second engine did not start" }
    Post "/v1/entities" @{name=$entity;joinKey="id"} | Out-Null
    foreach ($feature in @($a,$b)) {
        Post "/v1/features" @{name=$feature;entity=$entity;valueType="long";expression="count(order_id) over 1h";sources=@("synthetic");dependencies=@();computeMode="STREAM";owner=$project} | Out-Null
    }
    $job = Post "/v1/materializations" @{features=@($a,$b);start="2026-01-01T00:00:00Z";end="2027-01-01T00:00:00Z";backfill=$false}
    Add-Type -AssemblyName System.Net.Http
    $client = New-Object Net.Http.HttpClient
    $missing = 0
    try {
        for ($i=0;$i -lt $Pairs;$i++) {
            $customer = "customer-$id-$i"
            $requests = @(0,1) | ForEach-Object {
                $feature = @($a,$b)[$_]
                $url = @($base,$base2)[$_]
                $body = @{feature=$feature;version=1;entityId=$customer;eventTimestamp="2026-06-01T00:00:00Z";value=1} | ConvertTo-Json -Compress
                $content = New-Object Net.Http.StringContent($body,[Text.Encoding]::UTF8,"application/json")
                $client.PostAsync("$url/v1/materializations/$($job.id)/results",$content)
            }
            foreach ($request in $requests) {
                $response=$request.GetAwaiter().GetResult()
                if (!$response.IsSuccessStatusCode) { throw "Write failed $($response.StatusCode)" }
            }
            $vector=Invoke-RestMethod "$base/v1/online/$entity/$customer"
            if ($null -eq $vector.values.$a -or $null -eq $vector.values.$b) { $missing++ }
        }
    } finally { $client.Dispose() }
    Write-Host "Cassandra concurrent write test: $missing of $Pairs vectors lost a feature"
    if ($missing -gt 0) { exit 2 }
} finally {
    & docker @compose down
}
