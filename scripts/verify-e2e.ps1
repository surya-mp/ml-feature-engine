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

$logicalPlan = Post-Json "/v1/plans/logical" @("customer_30d_spend", "customer_order_count")
Assert-That ($logicalPlan.nodes.Count -eq 2) "logical plan should include validated shared expressions"

$job = Post-Json "/v1/materializations" @{ features = @("customer_30d_spend"); start = "2026-01-01T00:00:00Z"; end = "2026-01-31T00:00:00Z"; backfill = $true }
Assert-That (($job.status -eq "SUBMITTED") -and $job.backfill) "backfill should be accepted"

$dataset = Post-Json "/v1/datasets" @{ entity = "customer"; entitySource = "warehouse.customer_events"; eventTimestampColumn = "event_timestamp"; label = "will_churn"; features = @("customer_30d_spend"); start = "2026-01-01T00:00:00Z"; end = "2026-01-31T00:00:00Z" }
Assert-That ($dataset.pointInTimeSql -match "event_timestamp <= e.event_timestamp") "dataset plan must use an as-of join"

$trainingDataset = Post-Json "/v1/datasets/execute" @{ entity = "customer"; features = @("customer_30d_spend", "customer_7d_sessions"); missingValuePolicy = "KEEP_NULLS"; events = @(@{ entityId = "customer-001"; eventTimestamp = "2026-01-15T10:00:00Z"; label = 0; labelTimestamp = "2026-01-20T00:00:00Z" }) }
Assert-That (($trainingDataset.rows.Count -eq 1) -and ($trainingDataset.rows[0].features.customer_30d_spend -eq 128.5)) "executed dataset should perform an as-of feature lookup"

$vector = Invoke-RestMethod "$BaseUrl/v1/online/customer/customer-001?features=customer_30d_spend"
Assert-That (($vector.values.customer_30d_spend -eq 128.5) -and ($vector.values.PSObject.Properties.Name.Count -eq 1)) "filtered online vector should contain the expected value only"

$fullVector = Invoke-RestMethod "$BaseUrl/v1/online/customer/customer-001"
Assert-That (($fullVector.featureTimestamps.customer_30d_spend -ne $fullVector.featureTimestamps.customer_7d_sessions) -and ($fullVector.values.customer_last_order_channel -eq "mobile")) "feature updates should preserve independent event timestamps"

$batch = Post-Json "/v1/online/batch" @{ entity = "customer"; entityIds = @("customer-001", "customer-002"); features = @("customer_30d_spend") }
Assert-That ($batch.Count -eq 2) "batch serving should return each requested entity"

$consistency = Post-Json "/v1/consistency/check" @{ entity = "customer"; entityId = "customer-001"; features = @("customer_30d_spend", "customer_7d_sessions"); asOf = "2026-01-15T10:00:00Z"; numericTolerance = 0.0 }
Assert-That ($consistency.status -eq "CONSISTENT") "online values should match materialized offline values"

$quality = Invoke-RestMethod "$BaseUrl/v1/quality/customer_30d_spend"
Assert-That ($quality.status -eq "STALE") "historical fixture should fail its freshness SLA deterministically"
Write-Host "E2E verification passed: registry, logical planning, materialization, executable point-in-time datasets, batch serving, consistency, and freshness."
