param([string]$BaseUrl = "http://localhost:8080")

$ErrorActionPreference = "Stop"
$headers = @{ "Content-Type" = "application/json" }
function Send-Json($Method, $Path, $Body) {
    Invoke-RestMethod -Method $Method -Uri "$BaseUrl$Path" -Headers $headers -Body ($Body | ConvertTo-Json -Depth 8)
}

Send-Json POST "/v1/entities" @{ name = "customer"; joinKey = "customer_id"; description = "Synthetic retail customer" } | Out-Null
Send-Json POST "/v1/labels" @{ name = "will_churn"; entity = "customer"; expression = "churned_within_30d"; source = "warehouse.customer_outcomes"; owner = "retention" } | Out-Null
foreach ($feature in @(
    @{ name = "customer_30d_spend"; entity = "customer"; valueType = "double"; expression = "sum(amount) over 30d"; sources = @("warehouse.orders"); dependencies = @(); computeMode = "BATCH"; owner = "growth"; freshnessSla = "PT24H"; tags = @{ domain = "commerce" } },
    @{ name = "customer_order_count"; entity = "customer"; valueType = "int"; expression = "count(order_id) over 30d"; sources = @("events.orders"); dependencies = @(); computeMode = "STREAM"; owner = "growth"; freshnessSla = "PT15M"; tags = @{ domain = "commerce" } },
    @{ name = "customer_7d_sessions"; entity = "customer"; valueType = "int"; expression = "count_distinct(session_id) over 7d"; sources = @("events.sessions"); dependencies = @(); computeMode = "STREAM"; owner = "growth"; freshnessSla = "PT15M"; tags = @{ domain = "engagement" } },
    @{ name = "customer_last_order_channel"; entity = "customer"; valueType = "string"; expression = "last_value(channel) by event_timestamp"; sources = @("events.orders"); dependencies = @(); computeMode = "STREAM"; owner = "growth"; freshnessSla = "PT15M"; tags = @{ domain = "commerce" } }
)) { Send-Json POST "/v1/features" $feature | Out-Null }

$events = Get-Content "$PSScriptRoot/../examples/synthetic-feature-events.json" -Raw | ConvertFrom-Json
foreach ($event in $events) {
    Send-Json PUT "/v1/online/$($event.entity)/$($event.entityId)" $event | Out-Null
}
Write-Host "Seeded 3 customers, 4 versioned feature definitions, and 11 time-staggered feature updates."
