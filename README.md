# ML Feature Engine

ML Feature Engine is a domain-independent control and serving plane for reusable machine-learning features. It gives practitioners one declarative interface to register features and labels, plan batch/streaming computation, trigger materialization/backfills, build point-in-time-correct training datasets, and retrieve latest feature vectors at low latency.

It is deliberately not a replacement for Kafka, Spark, Flink, Iceberg, Cassandra, a workflow scheduler, a metadata catalog, or training/inference runtimes. Instead, it owns feature semantics and lifecycle while delegating execution and storage to those systems through adapter contracts.

## Why it exists

Feature logic too often lives separately in notebooks, batch jobs, streaming jobs, and inference services. That causes duplicated transformations, data leakage in training sets, unclear ownership, and training/serving skew. The engine provides a versioned feature contract as the shared source of truth, routes it to the right compute backend, and keeps materialization and serving observable.

## Architecture

![System architecture](Architecture.png)

The current repository is a runnable vertical slice, designed to make the platform shape testable before infrastructure is provisioned:

| Area | Included now | Production integration boundary |
| --- | --- | --- |
| Registry | Versioned entities, features, labels, dependencies, owners, freshness SLAs | PostgreSQL repository |
| Planning | Declarative batch/stream routing and storage targets | Spark/Flink plan compilers |
| Materialization | Validated, idempotency-ready job submissions and backfill windows | Spark/Flink submitters and checkpoint store |
| Offline/training | Auditable point-in-time/as-of SQL plan | Iceberg writer and Spark executor |
| Online serving | REST feature vectors and freshness checks | Cassandra `OnlineStore` adapter, REST/gRPC edge |
| Developer experience | REST API, small Python SDK, deterministic seed data | Published Python package and notebooks |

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
3. Request a plan or materialization interval. Batch definitions route to Spark; stream definitions route to Flink.
4. Your Spark/Flink adapter calculates values and writes historical values to Iceberg and latest values to Cassandra.
5. Ask for a dataset plan. Its as-of joins constrain each feature event to be at or before the entity event time, preventing leakage.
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
| `POST`, `GET` | `/v1/materializations` | Submit/inspect an incremental run or backfill |
| `POST` | `/v1/datasets` | Produce an auditable point-in-time training SQL plan |
| `PUT`, `GET` | `/v1/online/{entity}/{entityId}` | Write/read latest online feature values |
| `GET` | `/v1/quality/{feature}` | Check online freshness against the feature SLA |

Health and Prometheus-compatible endpoints are available at `/actuator/health` and `/actuator/prometheus`.

## Python SDK

The SDK is intentionally tiny while the API is changing. From `python/` install it in a virtual environment and use it in notebooks:

```python
from ml_feature_engine import FeatureEngineClient

client = FeatureEngineClient()
features = client.get_online_features("customer", "customer-001")
print(features["values"]["customer_30d_spend"])
```

## Reproducibility and verification

`mvn test` verifies application startup and feature versioning. The seed fixture exercises the public HTTP API and can be replayed after every local start. `scripts/verify-e2e.ps1` asserts the full runnable MVP flow: health, feature registry, mixed batch/stream planning, materialization/backfill submission, point-in-time dataset planning, filtered online serving, and freshness evaluation. The committed GitHub Actions workflow runs both `mvn verify` and this containerized end-to-end flow for every push and pull request.

The external adapters below are real opt-in integrations, but the local test suite does not provision remote Spark/Flink, Iceberg, Cassandra, PostgreSQL, Kafka, embedding, or inference services. Treat each as production-ready only after running its connectivity and behavior tests against your provisioned environment.

## External adapters

The core adapters are now provided and disabled by default. [examples/integrations.example.yml](examples/integrations.example.yml) is the non-secret configuration template.

| Integration | Adapter | Activation |
| --- | --- | --- |
| PostgreSQL | `PostgresRegistryStore`; creates registry tables and stores immutable JSONB feature versions | `FEATURE_ENGINE_REGISTRY_STORE=postgres` plus `SPRING_DATASOURCE_*` |
| Cassandra | `CassandraOnlineStore`; maintains latest vectors and per-feature freshness | `FEATURE_ENGINE_ONLINE_STORE=cassandra` plus `FEATURE_ENGINE_CASSANDRA_*` |
| Spark | `SparkLivyExecutionAdapter`; posts batch jobs to Livy | `FEATURE_ENGINE_EXECUTION_ADAPTER=livy` plus Livy URL and job JAR |
| Flink | `FlinkRestExecutionAdapter`; runs a pre-uploaded job through JobManager REST | `FEATURE_ENGINE_EXECUTION_ADAPTER=flink` plus REST URL and JAR ID |
| Kafka | `KafkaSourceAdapter`; validates a declared topic with Kafka Admin | set `FEATURE_ENGINE_KAFKA_BOOTSTRAP_SERVERS` |
| Iceberg | `IcebergCatalogAdapter`; checks an Iceberg REST catalog; Spark/Flink job code owns writes | set `FEATURE_ENGINE_ENDPOINTS_ICEBERG_CATALOG_URL` |
| Embeddings / inference | HTTP bridges for `/embeddings` and `/infer` | set the respective endpoint URL |

Use an external execution setting only when its job artifact implements the engine’s materialization arguments. A Spark/Flink feature job remains your computation code; the engine submits and tracks it, rather than reimplementing either distributed runtime. The HTTP embedding/inference bridges are deliberately optional, preserving the project boundary around training and inference runtimes.

## Core engine semantics

The local engine now enforces a backend-neutral DSL (`sum`, `count`, `count_distinct`, `avg`, `min`, `max` with a time window, plus `last_value` by timestamp), validates compatible result types, and produces dependency-ordered logical plans. Its local offline store is append-only, versioned, event-time aware, and idempotent by materialization commit. `POST /v1/datasets/execute` executes real as-of lookups against that store; `POST /v1/consistency/check` compares those offline values against online values and timestamps. These semantics form the contract that the Iceberg, Spark, Flink, and Cassandra deployments must preserve.

For real integrations, add implementations of `ExecutionAdapter` and `OnlineStore`; keep credentials out of code and inject only secret references/configuration. An Iceberg offline-store adapter and a PostgreSQL-backed registry should preserve the existing domain contracts so client code stays unchanged.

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
