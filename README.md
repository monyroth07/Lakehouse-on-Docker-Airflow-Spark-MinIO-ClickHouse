# Lakehouse on Docker — Airflow · Spark · MinIO · ClickHouse

One Compose project, one network (`lakehouse`), four integrated platforms.

```
                       ┌──────────────── lakehouse network ────────────────┐
  Airflow (LocalExecutor)                                                  │
  api-server · scheduler · dag-processor · triggerer · postgres            │
     │  spark-submit (client mode, driver runs in the scheduler)           │
     ▼                                                                     │
  Spark master ──► worker-1 (1 executor, 2 cores)                          │
               └─► worker-2 (1 executor, 2 cores)       Spark History      │
     │  s3a:// as spark-svc                               ▲                │
     ▼                                                    │                │
  MinIO  buckets: lakehouse · spark-logs · airflow-logs ──┘                │
     ▲  s3() as clickhouse-svc (read-only, via named collection)           │
  ClickHouse ◄── Airflow (clickhouse-connect, user "airflow")              │
                       └────────────────────────────────────────────────────┘
```

## Identities ("ServiceAccounts")

Every component has its own MinIO identity with a scoped policy, the same idea as a K8s ServiceAccount bound to a Role. Nobody but `minio-init` uses the root key.

| Identity | Used by | Access |
|---|---|---|
| `spark-svc` | Spark master, workers, history server, and `spark-submit` launched by Airflow | read/write `lakehouse`, `spark-logs` |
| `clickhouse-svc` | ClickHouse named collection `minio_lakehouse` | read-only `lakehouse` |
| `airflow-svc` | Airflow remote task logs, `minio_airflow` connection | read/write `airflow-logs`, read `lakehouse` |
| ClickHouse `admin` | you (DBeaver, clickhouse-client) | full, incl. user management |
| ClickHouse `airflow` | Airflow connection `clickhouse_default` | queries, DDL, no user management |

Keys live only in `.env`. ClickHouse users never see the MinIO key: they reference the collection by name (`s3(minio_lakehouse, ...)`), and secrets are hidden from `SHOW NAMED COLLECTIONS`.

Spark reads its key from `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`, which `spark-env.sh` derives from `SPARK_S3_*`. In Airflow those variables exist only inside the `spark-submit` process, so Airflow's own boto3 calls keep using `airflow-svc`.

## Files

```
.env                                   versions, ports, credentials
docker-compose.yml                     all services
build/fetch_s3a_jars.py                adds hadoop-aws + matching AWS SDK jars at build time
build/requirements-python.txt          python libs shared by driver and executors
spark/Dockerfile                       spark 4.1.0 on python:3.12 (same python as airflow)
spark/conf/spark-defaults.conf         shared by cluster AND the airflow driver
spark/conf/spark-env.sh                maps spark-svc key to AWS_* env
airflow/Dockerfile                     airflow + java 21 + pyspark 4.1.0 + spark provider
airflow/spark-conf/spark-env.sh        same, plus advertises the driver IP to executors
minio/init.sh                          buckets, policies, identities (idempotent)
minio/policies/*.json                  per-identity policies
clickhouse/config.d/minio-lakehouse.xml named collection → MinIO
clickhouse/users.d/lakehouse-users.xml  admin + airflow users
dags/lakehouse_sales_pipeline.py       Spark → MinIO → ClickHouse demo DAG
jobs/generate_sales.py                 PySpark job used by the DAG
```

## Prerequisites

- Docker Desktop (or Docker Engine) with Compose v2.20+.
- **At least 10 GB RAM for Docker**, 12 GB recommended: 2 workers × 2 GB + Airflow + ClickHouse + MinIO.
- Build-time internet access to Docker Hub, `cgr.dev`, PyPI and Maven Central. Behind the bank proxy or a Nexus mirror, set `MAVEN_REPO` in `.env` to your mirror URL. Docker passes `HTTP_PROXY`/`HTTPS_PROXY` into builds automatically.

## Step by step

### 1. Free the ports used by your current stacks

Your existing `spark` and `data-lakehouse` projects already publish 7077, 9000 and 8123. This stack replaces them:

```bash
docker compose -p spark down
docker compose -p data-lakehouse down
```

Oracle (`xe21`, port 1521) can keep running. To run both side by side instead, change the `*_PORT` values in `.env`.

### 2. Unpack and review `.env`

```bash
cd lakehouse-docker
```

- The passwords are randomly generated. Change them if you want, but keep them free of quotes and `$`.
- **Linux hosts only:** set `AIRFLOW_UID` to the output of `id -u`. On Docker Desktop for Windows or Mac, leave it at 50000.
- On Windows, keep the files LF-only (`.gitattributes` enforces this through git). A CRLF `init.sh` fails with `sh: not found`.

### 3. Build the images

```bash
docker compose build
```

Two images are built:
- `lakehouse/spark`
- `lakehouse/airflow`

Both build steps print lines like `spark bundles hadoop 3.4.2` → `added hadoop-aws-3.4.2.jar`, `added bundle-2.x.jar`. The S3A jars are resolved from the exact Hadoop version inside Spark, so they always match.

### 4. Start everything

```bash
docker compose up -d
docker compose ps
```

Startup order is enforced:
1. `minio`
2. `minio-init` (exits 0)
3. `postgres` and `clickhouse`, which run in parallel with Spark
4. `airflow-init` (exits 0)
5. The Airflow services

The first start takes 1–2 minutes. Check that `minio-init` and `airflow-init` show `Exited (0)` and everything else shows `healthy` or `running`. To see what each init step did:

```bash
docker compose logs minio-init airflow-init
```

### 5. Open the UIs

| UI | URL | Login |
|---|---|---|
| Airflow | http://localhost:8080 | `admin` / `admin` (from `.env`) |
| Spark master | http://localhost:8090 | — |
| Spark worker 1 / 2 | http://localhost:8091, http://localhost:8092 | — |
| Spark history | http://localhost:18080 | — |
| MinIO console | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` |
| ClickHouse HTTP | http://localhost:8123/play | `admin` / `CLICKHOUSE_ADMIN_PASSWORD` |

The Spark master UI should list **2 ALIVE workers, 4 cores, 4 GiB**.

### 6. Verify each integration

**a. Spark → MinIO, submitted by hand from the master container:**

```bash
docker compose exec spark-master spark-submit /opt/spark/jobs/generate_sales.py --run-date 2026-12-01 --rows 1000
```

Expected last line: `wrote 1000 rows to s3a://lakehouse/raw/sales/sale_date=2026-12-01 using 2 executors`.

**b. ClickHouse → MinIO, without loading anything:**

```bash
docker compose exec clickhouse clickhouse-client --user admin --password "<CLICKHOUSE_ADMIN_PASSWORD>" --query "
SELECT count(), round(sum(amount), 2)
FROM s3(minio_lakehouse, filename = 'raw/sales/**/*.parquet', format = 'Parquet')"
```

**c. Identity isolation.** Log in to the MinIO console as `clickhouse-svc` with its key. It sees only `lakehouse` and cannot upload. As `spark-svc`, `airflow-logs` is invisible.

**d. Airflow → Spark → MinIO → ClickHouse, end to end:**

1. In Airflow, open the DAG `lakehouse_sales_pipeline`, unpause it and click **Trigger**. Optionally set `run_date` and `rows`.
2. The tasks run in this order:
   1. `spark_generate_sales` runs `spark-submit` against `spark://spark-master:7077`. The driver runs in the scheduler, and the executors run on both workers.
   2. `clickhouse_query_minio` has ClickHouse read the new partition straight from MinIO.
   3. `clickhouse_load_partition` loads it into `lakehouse.sales`, a MergeTree table. It replaces the partition idempotently and checks that the row counts match.
3. Query the result:
   ```sql
   SELECT sale_date, count(), sum(amount) FROM lakehouse.sales GROUP BY sale_date;
   ```

### 7. Where to read logs

| What | Where |
|---|---|
| Spark driver output (stdout, progress, errors) | Airflow task log of `spark_generate_sales`, streamed live |
| Running app UI (stages, executors) | Spark master UI → *Running Applications* → app link (reverse-proxied) |
| Executor stdout/stderr | Spark master UI → worker → executor *stdout/stderr*, or app UI → *Executors* tab |
| Finished applications | Spark History Server :18080 (event logs in `s3a://spark-logs/events`) |
| Airflow task logs | Airflow UI; also archived to MinIO `airflow-logs/tasks/` (remote logging) |
| Container logs | `docker compose logs -f spark-worker-1` etc. |

## Writing your own jobs

- Put PySpark files in `./jobs`. They are mounted at `/opt/airflow/jobs` (Airflow) and `/opt/spark/jobs` (Spark).
- Put DAGs in `./dags`.
- Use `s3a://lakehouse/...` paths. Credentials and endpoint come from `spark-defaults.conf`, so jobs never contain keys.
- Per-job resources: pass `conf={"spark.executor.memory": "1g", "spark.cores.max": "2"}` to `SparkSubmitOperator`.
- In ClickHouse, query any prefix with `s3(minio_lakehouse, filename='<prefix>/*.parquet', format='Parquet')`.

### Ingesting multiple CSV tables into bronze

The `source_csv_to_bronze` DAG creates one independently retryable Spark task per table, with at most two Spark applications running at once. Table schemas are maintained in `jobs/bronze_tables.json`; the shared `jobs/csv_to_bronze.py` reads the selected CSV and writes typed Parquet to `s3a://lakehouse/bronze/<table>/`, partitioned by `ingest_date`.

The sample configuration covers the CSV files in `data/inbox`. Trigger the DAG with an optional `ingest_date` parameter in `YYYY-MM-DD` format; if omitted, Airflow uses the run's logical date. Re-running a table for the same date replaces that date's partition while preserving other dates. For a changing table inventory, the fixed task loop can later be replaced with Airflow dynamic task mapping.

## CI/CD for a lab laptop

The GitHub Actions workflow in `.github/workflows/ci.yml` runs Python compilation, bronze-manifest tests, Compose validation, and Spark/Airflow image builds for pull requests and pushes to `master`. It uses `.env.example`, which contains non-production placeholders; never use it for the running stack.

The manual workflow in `.github/workflows/deploy-lab.yml` deploys from `master` to a self-hosted GitHub Actions runner labelled `lakehouse-server`. Install and run that runner on the laptop that hosts Docker Compose. In the repository's **Settings → Secrets and variables → Actions → Variables**, set `LAKEHOUSE_ENV_FILE` to the absolute path of that laptop's private Compose env file. Keep the actual env file outside the runner checkout and do not add its values to GitHub variables or workflow logs.

Run **Actions → Deploy lab stack → Run workflow** on `master` to deploy. The runner needs Docker Compose access and permission to read the env file. Deployment updates containers with `docker compose up` and preserves the named data volumes; do not add `down -v` to deployment steps. This runner can execute repository code on the server, so the deploy workflow is manual-only and must not be changed to run for pull requests from untrusted contributors.

## Tuning

- **Worker size:** `SPARK_WORKER_CORES` / `SPARK_WORKER_MEMORY` in `.env`. Keep `spark.executor.cores` equal to the worker cores and `spark.executor.memory` below the worker memory (`spark/conf/spark-defaults.conf`). That way each worker hosts exactly one executor.
- **A third worker:** copy the `spark-worker-2` block, rename it, give it a new UI port, and raise `spark.cores.max` to 6.
- **Versions:** `SPARK_VERSION` (the pyspark client in Airflow) must equal the Spark version in `SPARK_BASE_IMAGE`. `PYTHON_VERSION` drives both images, which keeps the driver and executor Python identical. PySpark refuses to run when the minor versions differ.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `Bind for 0.0.0.0:9000 failed: port is already allocated` | Step 1, or change the port in `.env` |
| `minio-init` loops on `waiting for minio` | `docker compose logs minio`. Usually a MinIO root password under 8 characters |
| `pull access denied for minio/minio` in old setups | Expected: MinIO removed its Docker Hub images. Use `MINIO_IMAGE` from `.env` |
| `ClassNotFoundException: org.apache.hadoop.fs.s3a.S3AFileSystem` | The image was built without the jars. Re-run `docker compose build --no-cache` and check for `added hadoop-aws` |
| `Python in worker has different version` | `PYTHON_VERSION` was changed for only one image. Rebuild both |
| Spark task hangs at `Initial job has not accepted any resources` | Workers lack memory or cores for `spark.executor.*`. Lower them or raise worker resources |
| `403 AccessDenied` from S3A | Path outside the identity's policy (e.g. writing to `airflow-logs` from Spark) |
| Airflow logs folder permission denied (Linux) | Set `AIRFLOW_UID=$(id -u)` in `.env`, then `docker compose up airflow-init` |

## Stop and clean up

```bash
docker compose down
docker compose down -v
```

`down` keeps the data volumes. `down -v` **also deletes** the MinIO, ClickHouse and Postgres data.
