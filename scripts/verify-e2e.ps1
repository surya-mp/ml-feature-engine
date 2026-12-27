param([string]$BaseUrl = "http://localhost:8080")

$ErrorActionPreference = "Stop"
function Assert-That($Condition, [string]$Message) { if (-not $Condition) { throw "Verification failed: $Message" } }
function Post-Json($Path, $Body) {
    Invoke-RestMethod -Method Post -Uri "$BaseUrl$Path" -ContentType "application/json" -Body ($Body | ConvertTo-Json -Depth 8)
}

$health = Invoke-RestMethod "$BaseUrl/actuator/health"
Assert-That ($health.status -eq "UP") "health endpoint should be UP"

$features = Invoke-RestMethod "$BaseUrl/v1/features"
Assert-That (($features.name -contains "customer_30d_spend") -and ($features.name -contains "customer_order_count") -and ($features.name -contains "customer_7d_sessions") -and ($features.name -contains "customer_last_order_channel")) "all definitions should be registered"

$plan = Post-Json "/v1/plans" @("customer_30d_spend", "customer_order_count")
Assert-That (($plan.runner -eq "flink") -and ($plan.strategy -eq "split-by-mode")) "mixed batch/stream features should be split by planner"

$job = Post-Json "/v1/materializations" @{ features = @("customer_30d_spend"); start = "2026-01-01T00:00:00Z"; end = "2026-01-31T00:00:00Z"; backfill = $true }
Assert-That (($job.status -eq "SUBMITTED") -and $job.backfill) "backfill should be accepted"

$dataset = Post-Json "/v1/datasets" @{ entity = "customer"; entitySource = "warehouse.customer_events"; eventTimestampColumn = "event_timestamp"; label = "will_churn"; features = @("customer_30d_spend"); start = "2026-01-01T00:00:00Z"; end = "2026-01-31T00:00:00Z" }
Assert-That ($dataset.pointInTimeSql -match "event_timestamp <= e.event_timestamp") "dataset plan must use an as-of join"

$vector = Invoke-RestMethod "$BaseUrl/v1/online/customer/customer-001?features=customer_30d_spend"
Assert-That (($vector.values.customer_30d_spend -eq 128.5) -and ($vector.values.PSObject.Properties.Name.Count -eq 1)) "filtered online vector should contain the expected value only"

$fullVector = Invoke-RestMethod "$BaseUrl/v1/online/customer/customer-001"
Assert-That (($fullVector.featureTimestamps.customer_30d_spend -ne $fullVector.featureTimestamps.customer_7d_sessions) -and ($fullVector.values.customer_last_order_channel -eq "mobile")) "feature updates should preserve independent event timestamps"

$quality = Invoke-RestMethod "$BaseUrl/v1/quality/customer_30d_spend"
Assert-That ($quality.status -eq "STALE") "historical fixture should fail its freshness SLA deterministically"
Write-Host "E2E verification passed: registry, planner, materialization, point-in-time dataset planning, serving, and freshness."
