# ML Feature Engine

ML Feature Engine is a domain-independent control and serving plane for reusable machine-learning features. It gives practitioners one declarative interface to register features and labels, plan batch/streaming computation, trigger materialization/backfills, build point-in-time-correct training datasets, and retrieve latest feature vectors at low latency.

It is deliberately not a replacement for Kafka, Spark, Flink, Iceberg, Cassandra, a workflow scheduler, a metadata catalog, or training/inference runtimes. Instead, it owns feature semantics and lifecycle while delegating execution and storage to those systems through adapter contracts.

## Why it exists

Feature logic too often lives separately in notebooks, batch jobs, streaming jobs, and inference services. That causes duplicated transformations, data leakage in training sets, unclear ownership, and training/serving skew. The engine provides a versioned feature contract as the shared source of truth, routes it to the right compute backend, and keeps materialization and serving observable.

## Architecture

![System architecture](Architecture.png)

The current repository is a local, testable beta:

| Area | Included now | Production integration boundary |
| --- | --- | --- |
| Registry | Versioned entities, features, labels, dependencies, owners, freshness SLAs | Approval and authorization integration |
| Planning | Declarative batch/stream routing, shared logical plan | Wider expression and dependency coverage |
| Materialization | Job submission, checkpoint storage, retries and cancellation records | Automated execution, cancellation and distributed recovery |
| Offline/training | Iceberg historical writes, reads and local point-in-time retrieval | Distributed training dataset execution and temporal correctness coverage |
| Online serving | In-memory and Cassandra stores, REST and optional gRPC | Production-scale latency and concurrency validation |
| Developer experience | REST API, Python SDK, deterministic synthetic data | Broader SDK and notebook coverage |

The default adapters are intentionally local and in-memory. They make a fresh clone testable without cloud credentials, brokers, or databases. External connection details must be supplied at deployment time through environment variables or a secret manager; no secrets belong in this repository.

## Quick start

Prerequisites: JDK 21+, Maven 3.9+, Docker (optional). The service itself has no required external dependency.

```powershell
mvn test
mvn spring-boot:run
```

In a second PowerShell window, load deterministic synthetic data:

```powershell
./scripts/seed-synthetic-data.ps1
Invoke-RestMethod http://localhost:8080/v1/online/customer/customer-001
```

Expected response includes `customer_30d_spend: 128.5`, `customer_order_count: 3`, `customer_7d_sessions: 8`, and `customer_last_order_channel: "mobile"`. Each feature is written on its own event timeline, so `featureTimestamps` reflects realistic, independent update times rather than a single vector timestamp. The source fixture is committed at `examples/synthetic-feature-events.json`; running the seed script is repeatable. Restarting the local service clears its in-memory store, which makes each demonstration clean and deterministic.

To run the identical service in a container:

```powershell
Copy-Item .env.example .env
docker compose up --build
./scripts/seed-synthetic-data.ps1
```

On a network where pulling the Maven builder image is slow, package locally and use the fast runtime-image override (the runtime is identical):

```powershell
mvn package
docker compose -f compose.yaml -f compose.runtime.yaml up --build -d
./scripts/seed-synthetic-data.ps1
./scripts/verify-e2e.ps1
```

Do not add `.env` to Git. It is ignored by default. Use your deployment platform's secret manager for Cassandra, PostgreSQL, Kafka, and object-store credentials.

## Example workflow

1. Register an entity.
2. Register feature definitions. A new submission of the same name creates a new immutable version.
3. Request a plan or materialization interval. The local adapter records submissions; the acceptance test explicitly launches its Spark and Flink jobs.
4. The configured offline store writes historical values to Iceberg. The supplied jobs execute the shared feature contract for the tested synthetic workflow.
5. Execute a dataset request to read feature values at or before each entity event time.
6. The online endpoint or Python client retrieves the latest values for inference.

```powershell
$definition = @{
  name = "customer_30d_spend"; entity = "customer"; valueType = "double"
  expression = "sum(amount) over 30d"; sources = @("warehouse.orders")
  dependencies = @(); computeMode = "BATCH"; owner = "growth"; freshnessSla = "PT24H"
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8080/v1/features -ContentType application/json -Body $definition
```

## API surface

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `POST` | `/v1/entities` | Register a joinable entity |
| `POST` | `/v1/labels` | Register a training label |
| `POST`, `GET` | `/v1/features` | Version/list declarative features |
| `POST` | `/v1/plans` | Compile a compute plan for feature names |
| `POST`, `GET` | `/v1/materializations` | Submit/list/inspect an incremental run or backfill |
| `POST` | `/v1/materializations/{id}/retry`, `/cancel` | Retry a failed submission or cancel an active job |
| `POST` | `/v1/datasets` | Produce an auditable point-in-time training SQL plan |
| `PUT`, `GET` | `/v1/online/{entity}/{entityId}` | Write/read latest online feature values |
| `GET` | `/v1/quality/{feature}` | Check online freshness against the feature SLA |

Health and Prometheus-compatible endpoints are available at `/actuator/health` and `/actuator/prometheus`.

## Python SDK

The SDK is intentionally tiny while the API is changing. From `python/` install it in a virtual environment and use it in notebooks:

```powershell
python -m venv .venv
./.venv/Scripts/Activate.ps1
python -m pip install -e ./python
```

```python
from ml_feature_engine import FeatureEngineClient

client = FeatureEngineClient()
features = client.get_online_features("customer", "customer-001")
print(features["values"]["customer_30d_spend"])
```

## Reproducibility and verification

`mvn test` verifies application startup and feature versioning. The seed fixture exercises the public HTTP API and can be replayed after every local start. `scripts/verify-e2e.ps1` asserts the full runnable MVP flow: health, feature registry, mixed batch/stream planning, materialization/backfill submission, point-in-time dataset planning, filtered online serving, and freshness evaluation. The committed GitHub Actions workflow runs both `mvn verify` and this containerized end-to-end flow for every push and pull request.

The default Maven suite runs without external services. Docker tests cover Iceberg REST with LocalStack and the native Spark and Flink acceptance flow below.

The streaming overlay supports raw JSON ingestion. With a materialization ID, Flink fetches the logical plan, computes event-time aggregates in keyed state, and writes results through the engine. A completed checkpoint records the Kafka next offset by partition and the Flink input watermark observed at the checkpoint barrier.

From the repository root with PowerShell and Docker Compose, run the local acceptance test. It starts Kafka, PostgreSQL, Cassandra, Iceberg REST and LocalStack, then creates a disposable verification deployment and a fresh customer. It verifies rolling order counts across a worker and engine restart, reads three as-of values, and compares those values against a local Spark backfill. It prints timings for 200 concurrent-batch REST reads backed by Cassandra. It leaves the shared services and run-specific synthetic data available for inspection.

```powershell
./scripts/run-streaming-e2e.ps1
```

The acceptance test covers a one-hour `count(order_id)` feature with one Kafka partition and one Flink worker. It restarts that worker and the engine, checks replay deduplication and Kafka's committed offset, and compares the Iceberg as-of values with a Spark backfill. It is a local integration and throughput smoke test, not a production-scale benchmark. Flink retains events until the watermark passes the largest configured window or 24 hours, whichever is longer, and compacts older last-value events. Stalled watermarks or a high event rate can still grow state, so storage sizing and further load testing remain necessary. Spark's local backfill sends result rows through the driver, so distributed sink throughput remains unverified.

Additional local checks can be run after the services in the integration and streaming overlays are running:

```powershell
./scripts/validate-multipartition.ps1
./scripts/validate-concurrency.ps1
```

The partition test sends one event to each of two Kafka partitions, restarts the engine and worker, replays the events, and verifies the partition offsets and counts. It uses one source subtask. The concurrency check sends pairs of feature writes through two engine instances and checks the resulting Cassandra vectors.

The verified streaming and batch parity flow uses a count feature. Other aggregations, late events, parallel source subtasks and retention-boundary behavior need wider testing. The local execution adapter accepts job submissions but does not start a computation runtime, and cancellation records do not terminate external jobs. Feature definitions can be registered as labels, but general label computation is not implemented. These limits matter when assessing the beta.

Iceberg mode requires PostgreSQL connection settings (`SPRING_DATASOURCE_URL`, `SPRING_DATASOURCE_USERNAME`, and `SPRING_DATASOURCE_PASSWORD`). Engine instances using the same Iceberg table must share the same PostgreSQL database. A PostgreSQL advisory lock and durable commit ledger coordinate duplicate commits between engine instances and protect engine-managed snapshot expiry. External writers and external snapshot maintenance must honor the same coordination protocol. Ledger entries are retained to preserve commit idempotency after snapshots expire.

### Optional gRPC serving

Set `FEATURE_ENGINE_GRPC_ENABLED=true` (and optionally `FEATURE_ENGINE_GRPC_PORT=9090`) to expose the protobuf contract in [`src/main/proto/feature_service.proto`](src/main/proto/feature_service.proto). It supports single and batched, filtered online-vector retrieval. `GrpcFeatureServingIntegrationTests` starts a real server and verifies a protobuf client request; it runs with the normal Maven suite.

## External adapters

The core adapters are now provided and disabled by default. [examples/integrations.example.yml](examples/integrations.example.yml) is the non-secret configuration template.

| Integration | Adapter | Activation |
| --- | --- | --- |
| PostgreSQL | `PostgresRegistryStore`; creates registry tables and stores immutable JSONB feature versions | `FEATURE_ENGINE_REGISTRY_STORE=postgres` plus `SPRING_DATASOURCE_*` |
| Cassandra | `CassandraOnlineStore`; maintains latest vectors and per-feature freshness | `FEATURE_ENGINE_ONLINE_STORE=cassandra` plus `FEATURE_ENGINE_CASSANDRA_*` |
| Spark | `SparkLivyExecutionAdapter`; posts batch jobs to Livy | `FEATURE_ENGINE_EXECUTION_ADAPTER=livy` plus Livy URL and job JAR |
| Flink | `FlinkRestExecutionAdapter`; runs a pre-uploaded job through JobManager REST | `FEATURE_ENGINE_EXECUTION_ADAPTER=flink` plus REST URL and JAR ID |
| Kafka | `KafkaSourceAdapter`; validates a declared topic with Kafka Admin | set `FEATURE_ENGINE_KAFKA_BOOTSTRAP_SERVERS` |
| Iceberg | `IcebergOfflineStore`; versioned Parquet writes, snapshot commits, historical scans and as-of retrieval through an Iceberg REST catalog | `FEATURE_ENGINE_OFFLINE_STORE=iceberg` plus catalog/S3 settings |
| Embeddings / inference | HTTP bridges for `/embeddings` and `/infer` | set the respective endpoint URL |

For a Livy backfill, deploy `spark-job/backfill.py` to a URI accessible to Livy. Set the execution adapter to `livy` and configure `feature-engine.execution.job-jar` with that URI, `engine-url` with the driver-accessible API address, and `source-path` with the JSONL input path. The local acceptance test uses spark-submit in the pinned Spark container. It runs a bounded historical workload using two local Spark threads.

## Core engine semantics

The local engine now enforces a backend-neutral DSL (`sum`, `count`, `count_distinct`, `avg`, `min`, `max` with a time window, plus `last_value` by timestamp), validates compatible result types, and produces dependency-ordered logical plans. Its local offline store is append-only, versioned, event-time aware, and idempotent by materialization commit. `POST /v1/datasets/execute` executes real as-of lookups against that store; `POST /v1/consistency/check` compares those offline values against online values and timestamps. These semantics form the contract that the Iceberg, Spark, Flink, and Cassandra deployments must preserve.

For real integrations, add implementations of `ExecutionAdapter` and `OnlineStore`; keep credentials out of code and inject only secret references/configuration. The Iceberg offline-store adapter and PostgreSQL-backed registry preserve the existing domain contracts so client code stays unchanged.

### Local Iceberg contract test

The integration overlay is entirely local: an Iceberg REST catalog stores table metadata and LocalStack emulates S3. The committed startup hook creates a non-sensitive `warehouse` bucket with test credentials. It writes no external cloud data.

```powershell
docker compose -f compose.yaml -f compose.integration.yaml up --build -d
mvn test '-Diceberg.integration=true' '-Dtest=IcebergDockerIntegrationTests'
```

When `FEATURE_ENGINE_OFFLINE_STORE=iceberg`, `POST /v1/offline/maintenance` runs transactional snapshot expiry (`expireSnapshotsBefore`) and metadata-manifest compaction (`compactMetadata`). Data-file rewrite policy is intentionally left to the operator because it changes storage cost and cluster load.

The test writes synthetic values across two `day(event_timestamp)` partitions, confirms a snapshot, reads historical values and an as-of value, and repeats the same commit ID to prove idempotency. Stop the stack with `docker compose -f compose.yaml -f compose.integration.yaml down` when finished.

## Repository layout

```text
src/main/java/.../domain     feature and lifecycle contracts
src/main/java/.../service    registry, planning, datasets, materialization, serving
src/main/java/.../adapter    replaceable compute and online-store integrations
src/test                     application verification
python/                      notebook-friendly Python client
examples/                    committed deterministic data fixture
scripts/                     repeatable local setup actions
```
