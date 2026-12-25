# ETL Stack — Deployment Guide

This guide walks you through deploying the full ETL stack on your Kubernetes cluster.

---

## What you are deploying

One source database feeding three parallel pipelines, plus a query layer:

- **PostgreSQL** — source (transactions) and destination (batch analytics warehouse)
- **Kafka (Strimzi) + Debezium** — real-time change data capture (CDC)
- **ClickHouse** — columnar real-time mirror fed from the CDC stream
- **SeaweedFS** — S3-compatible object storage (bronze + silver layers). It
  replaced MinIO, which withdrew its images from public registries; see
  `k8s/seaweedfs/statefulset.yaml` for the detail.
- **Apache Spark + Iceberg** — large-scale lakehouse transformation
- **Trino** — SQL query engine over the Iceberg lakehouse (official Helm chart)
- **Apache Airflow** — pipeline orchestration (official Helm chart)
- **AI Dashboard** — natural-language assistant over all three stores
- **Prometheus + Grafana + Alertmanager** — monitoring, dashboards, alerting

---

## Prerequisites

Install these tools on your machine before starting.

### 1. kubectl

```bash
# Mac
brew install kubectl

# Windows (run in PowerShell as Admin)
choco install kubernetes-cli

# Linux
curl -LO "https://dl.k8s.io/release/$(curl -s https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
chmod +x kubectl && sudo mv kubectl /usr/local/bin/
```

Verify: `kubectl version --client`

### 2. Helm

```bash
# Mac
brew install helm

# Windows
choco install kubernetes-helm

# Linux
curl https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash
```

Verify: `helm version`

### 3. Docker

Download and install from: **<https://docs.docker.com/get-docker/>**

Verify: `docker --version`

### 4. Docker Hub account (free)

Needed to push the custom Airflow and dashboard images. Sign up at **<https://hub.docker.com>**, then:

```bash
docker login
```

### 5. Kubernetes cluster access

```bash
kubectl cluster-info
```

You should see your cluster URL, not an error. If this fails, ask whoever manages your cluster for the kubeconfig file.

---

## Deployment Steps

### Step 1 — Clone the repository

```bash
git clone https://github.com/kalluripradeep/modern-etl-stack.git
cd modern-etl-stack
```

### Step 2 — Generate credentials (recommended)

```bash
bash k8s/generate-secrets.sh
```

This writes `k8s/01-secrets.generated.yaml` (gitignored) with random passwords, and the deploy script picks it up automatically. **Save the printed passwords** — you need them for the dashboards in Step 6. Skipping this deploys well-known default credentials, acceptable only for a throwaway cluster.

**Optional — enable the real AI assistant:** the AI dashboard runs in demo mode unless it has an Anthropic API key. To have it enabled from the first deploy, add one line to the file just generated, before running Step 3:

```yaml
# k8s/01-secrets.generated.yaml, under stringData:
  ANTHROPIC_API_KEY: sk-ant-...
```

That file is gitignored and `chmod 600`, so the key stays out of the repository and out of your shell history. To add the key to a cluster that is already running, see Step 6 — the `kubectl` route cannot work yet, because the `etl` namespace and the `etl-secrets` secret are both created by Step 3.

### Step 3 — Run the deploy script

```bash
bash k8s/deploy.sh
```

The script asks three questions:

1. **Registry** — type your Docker Hub username, e.g. `docker.io/yourname` (or press Enter to skip image builds — DAGs and dashboard will be missing).
2. **StorageClass** — the script auto-detects your cluster's default and suggests it; press Enter to accept. No manual file editing needed.
3. **Seed sample data?** — type `y` to load sample e-commerce data into the source database.

It then deploys everything: databases, Strimzi Kafka + Debezium connector, ClickHouse, SeaweedFS (with bronze/silver buckets), Spark, Trino (Helm), Airflow (Helm), the AI dashboard, and the monitoring stack. First run takes about **10–15 minutes** (Kafka cluster startup is the slow part).

### Step 4 — Wait for all pods to be Running

```bash
kubectl get pods -n etl -w
```

Wait until every pod shows `Running`/`Completed`, then Ctrl+C. Expect roughly:

```text
NAME                                READY   STATUS
airflow-api-server-xxx              1/1     Running
airflow-scheduler-xxx               1/1     Running
airflow-dag-processor-xxx           1/1     Running
alertmanager-xxx                    1/1     Running
clickhouse-0                        1/1     Running
data-dashboard-xxx                  1/1     Running
etl-kafka-dual-role-0               1/1     Running
grafana-xxx                         1/1     Running
kafka-connect-0                     1/1     Running
kafka-exporter-xxx                  1/1     Running
kafka-ui-xxx                        1/1     Running
seaweedfs-0                             1/1     Running
postgres-source-0                   1/1     Running
postgres-dest-0                     1/1     Running
prometheus-xxx                      1/1     Running
spark-master-0                      1/1     Running
spark-worker-xxx                    1/1     Running
strimzi-cluster-operator-xxx        1/1     Running
trino-coordinator-xxx               1/1     Running
trino-worker-xxx (x2)               1/1     Running
```

### Step 5 — Run the end-to-end test

```bash
bash scripts/test_e2e.sh
```

This port-forwards the services, seeds 200 orders, **triggers
`ingest_source_to_bronze` and waits**, fires live transactions (updates,
cancellations, hard deletes), verifies the ClickHouse mirror caught every
change, **triggers `spark_transform_silver` and waits**, then reads the Iceberg
lakehouse through Trino and checks the dbt marts — one assertion per pipeline.

Both DAGs are triggered rather than re-implemented. The test used to extract and
write its own Bronze parquet, which put a second writer in the DAG's own prefix:
files named without a run stamp, so each run overwrote the last, and a different
type inference to the DAG's, so Spark refused the whole prefix with
`SchemaColumnConvertNotSupportedException: column: [order_id]`. One writer avoids
the class.

The Spark trigger matters. Without it the lakehouse check asserted a result
nothing in the test causes: the silver DAG runs on its own hourly schedule, so
on any cluster where `iceberg.lake.orders` did not already exist the check
failed however healthy Pipe 2 was — reporting a broken pipeline when the truth
was an unfinished one. Waiting can take a few minutes; `SILVER_DAG_TIMEOUT`
(default 900s) bounds it.

If runs are already queued or running, the step waits for those instead of
triggering another. The DAG is `max_active_runs=1`, so a new run joins the back
of the queue and the step would then block on the whole backlog — which is how
a healthy cluster reported `did not finish within 900s (last state: queued)`.
A pending run picks up the Bronze just written anyway, since the Spark jobs read
every retained partition. If the queue is deep, raise `SILVER_DAG_TIMEOUT` or
clear old runs in the Airflow UI.

```text
  ✓  Seeded 200 orders into postgres-source
  ✓  Validation passed
  ✓  Uploaded 4 parquet file(s) to SeaweedFS
  ✓  Loaded 200 rows into raw.orders_source via COPY (staging upsert)
  ✓  Transactions applied to source
  ✓  Row count matches
  ✓  All 5 deleted orders are gone from the mirror
  ✓  All 10 cancellations reflected in the mirror
  ✓  spark_transform_silver completed
  ✓  Iceberg tables present
  ✓  Lakehouse is readable and populated
  ✓  dbt marts present
  ✓  dbt marts populated

  Total: 13 passed, 0 failed, 0 skipped

  All checks passed — all three pipelines verified end to end:
    Pipe 1  warehouse: dbt int/gold marts built and populated
    Pipe 2  lakehouse: iceberg.lake.orders readable through Trino
    Pipe 3  mirror:    counts, deletes and cancellations in ClickHouse
```

A **skipped** check is not a passing one. If Trino is unreachable, or Airflow
cannot be reached to trigger the silver DAG, those steps report `~` and the
summary says the pipeline behind them is UNVERIFIED rather than counting them
green — which is what it used to do, for as long as it never read the lakehouse
at all (#149).

The mart check reads what the ingest DAG produced, so it still needs one
successful run of `ingest_source_to_bronze` behind it. On a cluster deployed
minutes ago it fails honestly rather than passing vacuously.

### Step 5b — Benchmark the three pipelines against each other

The e2e suite proves the pipelines are *correct*. This measures what each one
costs, on the same rows at the same moment — the one comparison this
architecture is placed to make, since almost nobody runs all three side by
side.

```bash
bash scripts/with_cluster.sh python3 scripts/benchmark.py
```

`with_cluster.sh` opens the port-forwards, reads the deployed credentials out
of `etl-secrets`, runs the command you give it, and closes the forwards again.
Running the two as separate commands does not work and the failure is
misleading: `test_e2e.sh` tears its forwards down through a trap on exit, and
its exports cannot reach another process anyway, so the next command finds
nothing listening and reports `connection refused` as though the cluster were
broken. Anything that talks to the deployment goes through this wrapper —
`simulate_live_traffic.py`, `test_lakehouse_interop.py`, or `bash` for a shell
with the whole environment already set.

Reports p50/p95 for five queries against all three stores, and bytes on disk
per pipeline normalised per source row. Percentiles are nearest-rank, so
every figure is an observation rather than an interpolation. A pipeline that
is down is reported as failed, never as a zero.

#### How many runs, and what p95 means at that count

Seven timed runs per cell by default, after one discarded warmup. Nearest-rank
on seven samples puts p95 on the seventh value, so the p95 column is **the
slowest of the seven runs** rather than an estimated tail, and p50 is the
fourth — a real median. That is enough to see whether a cell is stable: divide
p95 by p50, and anything under about 1.5 means no throttling or noisy
neighbour landed mid-measurement.

It is not enough to characterise a tail. For that, raise the count:

```bash
BENCHMARK_REPEATS=50 bash scripts/with_cluster.sh python3 scripts/benchmark.py
```

`BENCHMARK_REPEATS` and `BENCHMARK_WARMUP` are environment variables, not
flags — passing `BENCHMARK_REPEATS=50` after the script name makes argparse
reject it as an unrecognised argument. The assignment goes before the command,
where `with_cluster.sh` passes it through to the Python process. Fifty runs of
fifteen cells takes a while; `--skip-storage` drops B3 if you only want B2.

#### Scaling the source first

`--scale N` reseeds `postgres-source` with **N orders** — not N rows. Each
order carries its own line items, so the source ends up at several times N,
and the seeder scales the dimensions with the facts (customers to N/100,
products to N/1000) so the joins do not degenerate into a handful of groups.
`--scale 10000000` is ten million orders and lands somewhere near forty
million rows.

It is destructive, so point it only at a sandbox. It also refuses to run while
the warehouse still holds an earlier rung, because reseeding on top of one
breaks the customers upsert on its unique email constraint and would otherwise
mix two rungs into one measurement. Clear the destinations first, or pass
`--force` for a source-only measurement.

```bash
bash scripts/with_cluster.sh python3 scripts/benchmark.py --scale 1000000
```

The script stops after seeding, because the pipelines have not seen the new
rows yet. Run both DAGs, wait for them to finish, then re-run without
`--scale`:

```bash
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags trigger ingest_source_to_bronze
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags trigger spark_transform_silver
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags list-runs -d ingest_source_to_bronze --state running
```

Pipe 3 needs no trigger — Debezium streams the new rows as they land.

Check that the pipelines actually caught up before believing the numbers. B3
prints the rows each store holds, and if those three counts have not moved
since the reseed, the latency table is describing the previous dataset.

End-to-end freshness is not measured here. It has to be sampled while the
pipelines run rather than once from a laptop, so the ingestion DAG emits it
as `etl_pipe_freshness_lag_seconds{pipe,table}`. One Grafana query over that
metric draws all three pipelines on one axis:

```promql
etl_pipe_freshness_lag_seconds
```

Read it during traffic. With an idle source all three climb together, which
is correct and uninteresting.

`simulate_live_traffic.py` writes each tick in one transaction, so above a few
thousand rows per tick the source is idle between commits and freshness draws
that climb mid-run — it is measuring how long the tick's transaction stayed
open, not pipeline lag. For a continuous stream use the pgbench workload, which
commits per order:

```bash
docker cp scripts/bench/orders.sql postgres-source:/tmp/orders.sql
docker exec -e PGPASSWORD=sourcepass postgres-source pgbench -h 127.0.0.1 -U sourceuser -d sourcedb -f /tmp/orders.sql -c 16 -j 4 -T 100 -P 10 --no-vacuum
```

Same event mix, so the throughput numbers stay comparable. The file header has
the Kubernetes form and the fixed-rate flag.

To sweep it rather than run one arm, `scripts/bench/ladder.sh` steps through
client counts and records what the source sustained against what the pipeline
did about it:

```bash
bash scripts/bench/ladder.sh
DURATION=120 CLIENTS="8 16 32" bash scripts/bench/ladder.sh
```

It targets Compose if `postgres-source` is running there and the `etl`
namespace otherwise. Read the output as two separate ceilings: `tps` flattening
is Postgres saturating, while `fresh_med_s` growing arm over arm is the
pipeline falling behind. They are rarely the same arm, and measuring only the
first is how a pipeline gets called fast while its mirror quietly drifts.

[`docs/BENCHMARKING.md`](docs/BENCHMARKING.md) covers the rest: what each
column means, which of the three pipelines a ladder run actually exercises
(only Pipe 3), and the three measurements that tell you what a ceiling is made
of — cgroup throttling counters, `pg_stat_activity` wait events, and
`pg_test_fsync`.

### Step 6 — Open the dashboards

Get your node IP:

```bash
kubectl get nodes -o wide   # EXTERNAL-IP column; use INTERNAL-IP if blank
```

| Dashboard | URL | Credentials |
|---|---|---|
| Airflow (pipeline runs) | `http://NODE_IP:30880` | admin / admin |
| AI Dashboard (ask questions in English) | `http://NODE_IP:30333` | `DASHBOARD_AUTH_*` from secrets |
| Kafka UI (topic monitoring) | `http://NODE_IP:30801` | `KAFKA_UI_*` from secrets |
| Grafana (metrics) | `http://NODE_IP:30300` | `AIRFLOW_ADMIN_*` from secrets — see note |
| Object storage (data files) | `http://NODE_IP:30901` | `SEAWEEDFS_ROOT_*` from secrets |
| Spark UI (job progress) | `http://NODE_IP:30808` | — |

Credentials come from `k8s/01-secrets.generated.yaml` if you ran Step 2, otherwise from the defaults in `k8s/01-secrets.yaml`. Read any of them with:

```bash
kubectl get secret etl-secrets -n etl -o jsonpath='{.data.SEAWEEDFS_ROOT_PASSWORD}' | base64 -d
```

> **Grafana uses the `AIRFLOW_ADMIN_*` keys, not a Grafana-specific pair.** The deployment maps `AIRFLOW_ADMIN_USER`/`AIRFLOW_ADMIN_PASSWORD` onto `GF_SECURITY_ADMIN_USER`/`GF_SECURITY_ADMIN_PASSWORD`, so the two services share one admin credential. It is not `admin/admin123`, and it is not the `DASHBOARD_AUTH_*` pair — those belong to the AI dashboard:
>
> ```bash
> kubectl get secret etl-secrets -n etl -o jsonpath='{.data.AIRFLOW_ADMIN_USER}' | base64 -d; echo
> kubectl get secret etl-secrets -n etl -o jsonpath='{.data.AIRFLOW_ADMIN_PASSWORD}' | base64 -d; echo
> ```

**Optional — enable the real AI assistant** on a cluster that is already running. Without a key the dashboard answers from canned demo responses rather than your data:

```bash
read -rsp 'Anthropic API key: ' AI_KEY; echo
kubectl -n etl patch secret etl-secrets -p "{\"stringData\":{\"ANTHROPIC_API_KEY\":\"$AI_KEY\"}}"
unset AI_KEY
kubectl -n etl rollout restart deployment/data-dashboard
```

`read -rs` keeps the key off the screen and out of shell history, which putting it directly in the `patch` argument would not. The rollout restart is required: the key reaches the dashboard as an environment variable, and those are only read when a pod starts.

**Trino** (no NodePort — port-forward to query the lakehouse):

```bash
kubectl port-forward svc/trino 8080:8080 -n etl
# then http://localhost:8080 (any username), e.g.:
#   SELECT status, count(*) FROM iceberg.lake.orders GROUP BY status;
```

**ClickHouse** (query the real-time mirror):

```bash
kubectl exec -n etl clickhouse-0 -- clickhouse-client --user <CLICKHOUSE_USER> --password <CLICKHOUSE_PASSWORD> \
  -q "SELECT status, count() FROM mirror.orders_current GROUP BY status"
```

### Step 7 — Grafana dashboards

A **Data Platform Health** dashboard (pipeline runs, CDC lag, source freshness, revenue anomaly) is provisioned automatically. For deeper infrastructure views, import these community dashboards (**Dashboards → Import**, enter the ID, pick the Prometheus datasource):

| ID | Dashboard |
|---|---|
| 1860 | Node Exporter Full (CPU, memory, disk, network) |
| 9628 | PostgreSQL Databases (works with postgres_exporter; 9948 needs TimescaleDB — don't use it) |
| 315 | Kubernetes cluster monitoring |
| 13502 | SeaweedFS |

To deliver alerts (DAG failures, CDC lag, stale data, revenue anomalies), add a Slack/email receiver in the `alertmanager-config` ConfigMap.

### Step 8 — Watch live data flow through all three pipelines

Step 5 proves the pipelines work once. To watch a continuous stream of new records land in all three destinations, generate live traffic against the source.

**Generate traffic.** Port-forward the source and run the generator — it only ever appends and updates, so CDC, the mirror and the batch high-water mark all stay valid while it runs:

```bash
kubectl port-forward svc/postgres-source 5432:5432 -n etl
# in another terminal, from the repo root:
python3 -m pip install psycopg2-binary
python3 scripts/simulate_live_traffic.py --rate 5 --interval 3
```

**Watch the mirror keep up.** In a third terminal, ask ClickHouse how stale its newest CDC event is:

```bash
CH_USER=$(kubectl get secret etl-secrets -n etl -o jsonpath='{.data.CLICKHOUSE_USER}' | base64 -d)
CH_PASS=$(kubectl get secret etl-secrets -n etl -o jsonpath='{.data.CLICKHOUSE_PASSWORD}' | base64 -d)

for _ in $(seq 1 20); do
  src=$(kubectl exec -n etl postgres-source-0 -- \
          bash -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT count(*) FROM orders"')
  lag=$(kubectl exec -n etl clickhouse-0 -- clickhouse-client \
          --user "$CH_USER" --password "$CH_PASS" \
          -q "SELECT if(count() = 0, NULL, now() - toDateTime(max(ver) / 1000))
              FROM mirror.orders")
  echo "$(date +%T)  source: ${src// /} orders   flush interval: ${lag}s"
  sleep 5
done
```

`ver` is the timestamp Debezium stamped on the event, so what this measures is
how stale the newest change the mirror has seen actually is.

It is labelled `flush interval` because at ordinary rates that is what it
reads. The Kafka engine batches before flushing to the MergeTree and
`stream_flush_interval_ms` is left at ClickHouse's default of 7.5 seconds, so
with nothing else contributing the number simply reports where in that cycle
you sampled. Single-digit seconds is the design, not something to tune away,
and a reading below the floor means something other than staleness is being
measured.

The name describes the common case rather than the metric. Once the consumer
cannot keep up the number leaves the flush cycle behind and climbs: a run at
roughly 365 messages a second on `cdc.public.orders` built a backlog of 11,000
messages, against 765 at a tenth of that rate (#182). So read the shape rather
than the label — a value oscillating inside the flush window means the mirror
is keeping pace, and one whose floor keeps rising means it is not. An empty
result means the mirror holds no events at all.

This used to compare row counts and print `behind: source - mirror`, which was
wrong in two ways that both flattered the result:

- **It could not see updates at all.** An UPDATE replaces a row rather than
  adding one, so the count is identical before and after. `behind` reads a
  perfect zero while every update is arbitrarily stale, and updates are most
  of what a CDC stream carries.
- **It was meaningless after a reseed.** `make seed` drops and recreates the
  source tables, which drops their sequences, so `order_id` restarts at 1
  while the mirror still holds ids from the previous dataset. New orders then
  land on ids the mirror already has; `mirror.orders` is a ReplacingMergeTree
  keyed on `order_id`, so they replace rather than append and the count does
  not move. It produced `behind: -9469` on a healthy pipeline and read as a
  stalled one (#182).

Counting also cost more than it looks. `mirror.orders_current` is
`SELECT * ... FINAL`, so a `count()` through it materialises every version of
every row; the lag query above reads one column and no `FINAL`, at roughly a
tenth the memory.

**Reset both sides before a timed run.** The lag figure is honest with stale
rows present, but any count you compare by hand is not, so start from the same
point on both sides:

```bash
kubectl exec -n etl clickhouse-0 -- clickhouse-client \
  --user "$CH_USER" --password "$CH_PASS" -q "TRUNCATE TABLE mirror.orders"
make seed   # or bash k8s/deploy.sh and answer y
```

Leave it running and watch each destination:

| Pipeline | Where to look | When it moves |
|---|---|---|
| **3 · Real-time mirror** | `mirror.orders_current` in ClickHouse for the data; the lag loop above for whether it is keeping up | seconds |
| **1 · Warehouse** | `raw.orders_source`, then `int`/`gold` after dbt runs | on the hourly run |
| **2 · Lakehouse** | `iceberg.lake.orders` via Trino | on the hourly run, after the silver DAG follows ingestion |

The source count and the ClickHouse count should track each other continuously. The warehouse and lakehouse catch up in steps, one batch per run — that difference **is** the architecture, and watching the three side by side is the clearest demonstration of it.

The batch DAGs run hourly, so leave the generator going and check back. To see a batch cycle immediately instead of waiting, trigger `ingest_source_to_bronze` from the Airflow UI (`http://NODE_IP:30880`) — it runs on demand and the silver DAG follows it.

> Do not use `make seed` / `generate_ecommerce.py` for this: that script drops and recreates the source tables, which breaks the replication slot mid-test and leaves stale rows in the mirror. `simulate_live_traffic.py` is the non-destructive one.

---

## Troubleshooting

### docker push fails

```bash
docker login   # then retry
```

### kubectl cluster-info fails

```bash
export KUBECONFIG=/path/to/your/kubeconfig
kubectl cluster-info
```

### Pods stuck in Pending

Read the `Events` line of `kubectl describe pod <pod> -n etl` and note *which* reason it gives — they need opposite fixes and look identical at a glance.

`Insufficient cpu` or `Insufficient memory` is a capacity problem: something requested more than the node has left.

A **taint** is not. This is the one to recognise:

```text
0/2 nodes are available:
  1 node(s) had untolerated taint {node-role.kubernetes.io/control-plane: }
  1 node(s) had untolerated taint {node.kubernetes.io/disk-pressure: }
```

The control-plane taint is normal and permanent. `node.kubernetes.io/disk-pressure` is the kubelet reporting that the node's root filesystem has crossed its eviction threshold (10–15% free depending on distribution). It taints the node `NoSchedule` and starts evicting pods, so *nothing* new schedules regardless of what it requests. Adjusting resource requests will not help.

Check the node itself — and mind that these commands are node-local, so run them on the node that is actually complaining, not the control-plane:

```bash
kubectl describe node <node> | grep -A8 Conditions
ssh <node> df -h /
ssh <node> "sudo du -xh --max-depth=1 / 2>/dev/null | sort -h | tail -12"
```

The alerts in `NodeDiskFillingUp` / `NodeDiskNearEvictionThreshold` are meant to catch this days earlier. If they never fired, confirm node-exporter is reading the host filesystem rather than its own container — it needs `--path.rootfs=/host` and a read-only `/` mount, both of which the manifests set.

### PVC sizes are not limits on a local StorageClass

`local-path` (and `hostPath`) hand out a plain directory on the node. The `storage:` figure in a PVC is a label with no mechanism behind it: no quota, no device, no separate filesystem. A pod can write past its request until the **node's** disk is full, and every byte counts against the same filesystem the kubelet watches for eviction.

The default manifests claim roughly 300Gi in total. On a single 100G node every claim still binds and the cluster reports itself healthy — right up until one workload grows into the space and takes the node down with it. On one cluster ClickHouse reached 34G against a 20Gi claim and evicted the Airflow control plane.

If your nodes are smaller than the sum of the claims, either point the StorageClass at real volumes, or lower the requests **before first deploy**. Lowering them afterwards is not a live change: `volumeClaimTemplates` are immutable, so `kubectl apply` and `helm upgrade` both reject it. Changing one means deleting the StatefulSet with `--cascade=orphan`, editing, and re-applying — plan it, do not discover it mid-incident.

Watch the actual consumption rather than the claims:

```bash
ssh <node> "sudo du -xh --max-depth=2 /opt/local-path-provisioner | sort -h | tail"
```

### A pod OOMKills on a loop but `kubectl top` shows headroom

Read the last log line before it died. If it is mid-startup — Prometheus
replaying its WAL, a JVM loading a heap dump — the limit is sized for steady
state but not for recovery, and the pod will never come up on its own because
every restart repeats the same work. Raise the limit; the steady-state number
is not the peak.

### Pods Evicted, or the node reports DiskPressure

```bash
kubectl describe node | grep DiskPressure
```

If that says `True`, the node is out of disk and the kubelet is **rejecting** new pods — so you will see dozens of Evicted pods appear within seconds of each other. They were never running; they were turned away on arrival. Nothing schedules until space is freed.

**The evicted pods are not the pods using the disk.** The kubelet ranks
candidates by how far each exceeds its `ephemeral-storage` *request*, and
nothing in this stack sets one — so every pod's request is 0 and every pod is
over it. Smaller, more disposable pods get killed first:

```text
Container trino-worker was using 2156Ki, request is 0, has larger
consumption of ephemeral-storage.
```

2 MB. Trino and kafka-ui are the ones you will see in the Evicted list, while
Kafka, SeaweedFS and Postgres — holding tens of gigabytes between them — carry
on untouched, because their data is in PersistentVolumes rather than ephemeral
storage. Chasing the evicted pods leads nowhere.

Start instead with how much room the kubelet thinks it needs. The threshold is
in the eviction message:

```bash
kubectl describe node kangra | grep -A5 "Conditions:"
df -h /
```

The default threshold is `nodefs.available<10%`, so a message asking for 15.7GB
free is describing a ~157GB filesystem. Compare that against what the PVs
actually hold before assuming the pipeline is responsible — if the claims add
up to 43GB on a 157GB disk, the other 114GB is the thing to find, and it is not
in this stack.

The usual culprit there is an image store, not the pipeline. `deploy.sh` rebuilds a 5GB+ Airflow image on every run, and the previous layers plus the BuildKit cache stay behind. The script now prunes what it orphans, but a machine with a backlog from earlier deploys needs one manual pass:

```bash
docker system prune -a --volumes    # Docker's store: build layers and cache
sudo crictl rmi --prune             # containerd's store: images Kubernetes runs from
sudo journalctl --vacuum-size=500M  # systemd journal, often several GB
```

Those are two separate stores, and **on a worker node the Docker one is usually
the smaller of the two**. Kubernetes runs images out of containerd; Docker's
store only has whatever was built on that machine. Running `docker system prune`
alone and reclaiming a gigabyte or two does not mean the disk is not full of
images — it means you pruned the wrong store. Run all three.

`crictl` will not touch Docker's store, and pruning Docker cannot disturb
anything running on the cluster.

Find what is actually holding the space before guessing:

```bash
df -h /
sudo du -xh --max-depth=1 / | sort -h | tail -10
```

If that points at a PersistentVolume rather than a Docker or containerd store,
the workload inside it is the thing to look at. For ClickHouse — the largest
claim in this stack, and the one that took a node down in #144 — see
[Which ClickHouse table is using the space](#which-clickhouse-table-is-using-the-space).

On a cluster that has been benchmarked, look at Kafka before ClickHouse. The
local-path provisioner puts every claim under one directory, so one command
ranks them:

```bash
sudo du -xh --max-depth=2 /opt/local-path-provisioner | sort -h | tail
```

A `kafka-log0` entry in the tens of gigabytes is CDC traffic that has not aged
out. `scripts/bench/orders.sql` writes two messages per transaction to
`cdc.public.orders` — the INSERT and the UPDATE — so a few ladder runs at
several thousand tps leave millions of Debezium envelopes behind, and Kafka
keeps them for `log.retention.hours` whether or not anything consumed them.

That is bounded in `k8s/kafka/kafka-cluster.yaml` now (24 hours, 4 GiB per
partition). A cluster deployed before that carries the old seven-day default
until it is redeployed:

```bash
git pull
bash k8s/deploy.sh kafka
```

**Check what that prints.** `deploy.sh` applies the manifests in *your
checkout*, so a fix that has not been pulled is applied as the version you
already have:

```text
kafka.kafka.strimzi.io/etl-kafka unchanged
```

`unchanged` means nothing reached the cluster. A retention change that landed
reports `configured`.

Retention is applied by a background thread, not at startup, so space comes
back over the next few minutes rather than at once. Check progress with the
`du` above.

Be careful tightening those numbers by hand. Retention deletes unconsumed
messages exactly as readily as consumed ones, and a bound below the
consumer's peak lag silently removes rows the mirror never read — the
pipeline reports no error, the mirror is simply missing data. ClickHouse
peaked 3.17M messages behind during the #188 ladder, about 2.1 GiB.

SeaweedFS is the other large claim, and it has its own story: the Iceberg
maintenance task expires snapshots daily, so growth there usually means the
`spark_transform_silver` DAG has not run rather than that retention is
missing.

Once `DiskPressure` returns to `False`, the rejected pods schedule on their own. This just tidies the list:

```bash
kubectl delete pod -n etl --field-selector status.phase=Failed
```

### A config file change did not take effect

Editing a file under `docker/clickhouse/config.d/` and restarting the pod does nothing on Kubernetes. Under Compose the file is bind-mounted, so an edit plus a restart is genuinely the whole story — that difference is what makes this easy to get wrong.

On Kubernetes the file reaches the container through three links, and every one of them has to be updated:

1. **The ConfigMap.** `deploy.sh` builds `clickhouse-config` from the whole directory *at deploy time* (`k8s/deploy.sh:256`). Your checkout is not mounted into the cluster; a `git pull` alone changes nothing the pod can see.
2. **The mount.** Each file gets its own `subPath` entry in `k8s/clickhouse/statefulset.yaml`. Mounting the directory whole would replace the image's `docker_related_config.xml`, which sets `listen_host` — without it the server binds loopback only and every probe gets connection refused. So **a new file needs a new mount**, and a mount only exists in the cluster once the manifest has been applied.
3. **The pod.** `config.d` is read at startup, so the pod must restart.

`kubectl rollout restart` on its own only does the third. It restarts pods against the StatefulSet spec **already in the cluster**, so a mount added in the repo but never applied does not exist as far as the restart is concerned.

Re-running the deploy does all three:

```bash
SEED=n bash k8s/deploy.sh
```

Verify by looking in the container rather than trusting the output:

```bash
kubectl exec -n etl clickhouse-0 -- ls /etc/clickhouse-server/config.d/
```

Every file you expect should be listed. If one is missing, its `subPath` mount is missing — no amount of restarting will change that.

Do **not** apply the raw manifest by hand:

```bash
kubectl apply -f k8s/clickhouse/statefulset.yaml   # will be rejected
```

The file carries `storageClassName: standard` and `deploy.sh` rewrites that to your actual StorageClass (`k8s/deploy.sh:128`). Since `volumeClaimTemplates` is immutable, the apply fails with a `Forbidden: updates to statefulset spec for fields other than...` error that names the storage class rather than whatever you were trying to change. To skip a full deploy, redeploy the one component — it renders the manifests the same way and picks up the StorageClass already in the cluster:

```bash
bash k8s/deploy.sh clickhouse
```

See *A manifest change does not reach the cluster* below for why a `kubectl patch` is the wrong tool here.

### Which ClickHouse table is using the space

The node-level `du` above tells you the ClickHouse volume is large. It cannot
tell you which table filled it, and the answer is rarely the one people expect.
Ask the server:

```sql
SELECT database, table,
       formatReadableSize(sum(bytes_on_disk)) AS size,
       sum(rows) AS rows, count() AS parts,
       min(min_date) AS oldest, max(max_date) AS newest
FROM system.parts
WHERE active
GROUP BY database, table
ORDER BY sum(bytes_on_disk) DESC
LIMIT 20;
```

Expect `system` to dominate and `mirror` to be small. On one cluster the four
mirror tables came to under 600 KiB between them while `system.trace_log` alone
held 750 MiB. That is the normal shape rather than a fault: the mirror stores
one row per source row, and the profiler stores a sampled stack trace per
running query per second — and every Kafka Engine table polls without pause, so
the server always looks busy to it.

`oldest` and `newest` read `1970-01-01` for the `mirror` tables. Those two
columns are only populated for a `Date`-derived partition key, and the mirror
partitions on a `DateTime64` (`PARTITION BY toYYYYMM(created_at)`), so they stay
at the epoch. It says nothing about the data — read `system.parts.partition`
instead.

To look at the mirror on its own:

```sql
SELECT table, formatReadableSize(sum(bytes_on_disk)) AS size,
       sum(rows) AS rows, count() AS parts
FROM system.parts WHERE database = 'mirror' AND active
GROUP BY table ORDER BY sum(bytes_on_disk) DESC;
```

If a large table under `system` has a name ending in a number, the retention
config has been applied and the old unbounded copy is still on disk — which is
the next section.

### ClickHouse system tables keep their old settings after a config change

`02_system_log_retention.xml` sets a partition key and TTL on ClickHouse's internal log tables. ClickHouse will not rewrite an existing table to match: at startup it renames the old one aside — `text_log` becomes `text_log_0`, then `text_log_1` — and creates a fresh empty table with the new definition.

New writes are bounded immediately, but **the old data stays on disk under the renamed table** and no TTL applies to it. Applying the retention config therefore reclaims nothing by itself. List them and drop them:

```sql
SHOW TABLES FROM system LIKE '%log%';
DROP TABLE system.text_log_0;   -- repeat for each numeric suffix
```

The same renaming happens on a ClickHouse version upgrade, so a long-lived cluster accumulates these whether or not anyone edits the config.

### A DAG run stays queued and its tasks show "No Status"

The DAG is paused. A paused DAG still accepts a trigger — the run is created,
stays `queued`, and every task instance sits at `No Status` with try number 0.
Nothing fails, so there is no error to find, and it reads as a broken scheduler.

```bash
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags list
```

The `is_paused` column is the answer. To start them:

```bash
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags unpause ingest_source_to_bronze
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags unpause spark_transform_silver
```

Deployments from this repo set `AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=False`,
so newly registered DAGs start unpaused. A cluster deployed before that, or a DAG
paused by hand, still needs the commands above.

### A silver transform fails with CANNOT_SAFELY_CAST

```text
[INCOMPATIBLE_DATA_FOR_TABLE.CANNOT_SAFELY_CAST] Cannot write incompatible data
for the table ``: Cannot safely cast `address` "STRING" to "INT".
```

The Iceberg table was created from a 0-row Bronze file. Every column in one of
those is null-typed, Spark reads null as `INT`, and `writeTo(...).create()`
recorded that as the table's schema — so `address`, `email` and the rest are
`INT` in a table that should hold strings. Correct data can never be written to
it again.

Ingestion no longer writes 0-row files and `prune_bronze` removes any that
remain, so this cannot recur. It does not repair a table already created that
way: the schema is what it is, and Iceberg will not widen `INT` to `STRING`.

Check what the lakehouse actually holds:

```bash
kubectl exec -n etl deploy/trino-coordinator --   trino --execute "DESCRIBE iceberg.lake.customers"
```

Any text column showing `integer` is a table created from an empty file. Drop
it and let the next silver run rebuild it from real Bronze:

```bash
kubectl exec -n etl deploy/trino-coordinator --   trino --execute "DROP TABLE iceberg.lake.customers"
```

Nothing is lost that Bronze cannot replace — the transforms read every retained
partition, so the next run repopulates the table from scratch. Check all four
(`customers`, `products`, `orders`, `order_items`): whichever were first created
during the period when empty files were present will each carry the same
damage.

### A manifest change does not reach the cluster, and applying it by hand is Forbidden

`git pull` changes the file. It does not change the running object — nothing in
your checkout is mounted into the cluster.

Applying the file yourself does not work either:

```bash
kubectl apply -f k8s/postgres-source/statefulset.yaml   # will be rejected
```

```text
Forbidden: updates to statefulset spec for fields other than 'replicas',
'ordinals', 'template', 'updateStrategy', 'revisionHistoryLimit',
'persistentVolumeClaimRetentionPolicy' and 'minReadySeconds' are forbidden
```

The error names `volumeClaimTemplates`, which is probably not what you were
editing. Every committed manifest carries `storageClassName: standard`, and
`deploy.sh` rewrites that into a temp copy before applying
(`k8s/deploy.sh:128`). So on a cluster that `deploy.sh` built, the committed
file never matches the live object, `volumeClaimTemplates` is immutable, and
the apply is rejected over the one field you did not touch.

Redeploy the single component instead — it renders the same way the full
deploy does and detects the StorageClass already in the cluster:

```bash
bash k8s/deploy.sh postgres-source
```

Prefer this to `kubectl patch`. A patch sets the one field you name and leaves
every other field at whatever the live object already had, so a manifest change
beside it is silently not applied — and on a StatefulSet it rolls the pod,
which takes the Debezium task down with it (see below).

`kubectl rollout restart` is the same trap wearing a friendlier name. It
recreates the pods from the spec the API server already holds, so a manifest
you have only pulled is not in it: the pod comes back healthy, identical, and
still missing your change. It looks like the change did not work rather than
like it was never applied. The pulled file reaches the cluster through
`deploy.sh` or not at all.

### Starting over: clearing the destinations

`benchmark.py --scale` refuses to reseed while the warehouse still holds rows,
because ingest is upsert-only. There is no `DELETE` against `raw.*` anywhere in
the DAG, so a smaller reseed leaves every destination holding its high-water
mark from the largest run it has ever seen. A cluster reported 26,872,844 rows
against a source of 29,994 and the per-row storage figures looked perfectly
reasonable throughout (#258).

Re-running the DAGs does not fix it. They only add and update.

**The three destinations have to be cleared together.** The Iceberg catalog is
the JDBC catalog and its backing store is `postgres-dest`, so wiping SeaweedFS
alone leaves a catalog whose metadata points at data files that no longer
exist — and wiping `postgres-dest` alone leaves data files no catalog knows
about.

```bash
kubectl -n etl delete sts postgres-dest clickhouse seaweedfs
```

```bash
kubectl -n etl delete pvc postgres-dest-data-postgres-dest-0 clickhouse-data-clickhouse-0 seaweedfs-data-seaweedfs-0
```

```bash
bash k8s/deploy.sh
```

Deleting the StatefulSet does not delete its PVC — that is the point of a
`volumeClaimTemplate`, and it is why a redeploy on its own gives you the same
data back. The claim names follow `<template>-<statefulset>-0`.

Then restart the Debezium task, or Pipe 3 stays empty: its snapshot already
ran, and the offset in Kafka says there is nothing to do.

```bash
kubectl exec -n etl kafka-connect-0 -- curl -s -X POST localhost:8083/connectors/orders-cdc-connector/tasks/0/restart
```

On Docker Compose the whole of the above is `docker compose down -v`, which is
why the message in `benchmark.py` used to say only that. It does nothing on a
cluster: no error, no effect, and the reseed that follows mixes two datasets.

### Restarting postgres-dest makes the next lakehouse query fail

```text
Cannot check and eventually update SQL schema
```

Pipe 2 is not independent of Pipe 1's database. The Iceberg catalog is the
JDBC catalog, and its backing store is `postgres-dest` itself, in the
`iceberg_catalog` schema (`k8s/trino/helm-values.yaml:20-26`). Table metadata
lives there; only the data files are in SeaweedFS.

So bouncing `postgres-dest` — a redeploy, a rollout, an OOMKill — leaves Trino
holding pooled connections to a server that has gone. The first query after
fails while the catalog cannot validate its schema tables, and the pool
reopens behind it, so the second query usually succeeds. In a benchmark run
that surfaces as exactly one failed lakehouse cell, whichever query happened
to run first, which reads like a problem with that query.

Nothing to fix. Re-run, and if it persists check `postgres-dest` is actually
up and the `iceberg_catalog` schema is still there:

```bash
kubectl exec -n etl postgres-dest-0 -- psql -U destuser -d destdb -c '\dn iceberg_catalog'
```

Worth knowing before you plan maintenance: the warehouse and the lakehouse
share a blast radius that the architecture diagram does not show.

### The mirror stopped updating, but the connector says RUNNING

Kafka Connect reports the **connector** and its **task** separately, and only
the task does any work. If the task dies — a pod restart is enough — it goes
`FAILED` and stays there, because Connect does not retry a failed task, while
the connector goes on reporting `RUNNING`. A cluster ran for a day on exactly
that: a mirror nothing was writing to, and every status check saying RUNNING.

```bash
kubectl exec -n etl kafka-connect-0 -- curl -s localhost:8083/connectors/orders-cdc-connector/status
```

**Read the second `"state"` in the reply.** The first is the connector's and is
almost always `RUNNING`; the one after it, inside `tasks`, is the real answer.

```bash
kubectl exec -n etl kafka-connect-0 -- curl -s -X POST localhost:8083/connectors/orders-cdc-connector/tasks/0/restart
```

The mirror catches up on its own from the retained log. `ladder.sh` refuses to
benchmark against a mirror in this state, because freshness measured against a
stopped pipeline is just the age of the last row it managed to write.

### Every write to object storage returns HTTP 500

boto3 reports it as `ClientError: ... (InternalError) when calling the
PutObject operation`, s3a as `AWSStatus500Exception`, and Spark buries either
one in a stack trace that reads like an Iceberg problem. It is a quota.

SeaweedFS caps how many volumes a node may create. `-volume.max=0` does **not**
mean unlimited — `weed server -h` is explicit that zero is "free disk space
divided by volume size", and volume size defaults to 30GB, so a 52GB node gets
two slots. Each bucket is its own collection needing its own volumes, grown
seven at a time, so two slots serve no bucket at all (#192).

**Listing the buckets does not test this.** A bucket is only a directory in the
filer and costs no volume, so `s3.bucket.list` reports it whether or not
anything can be written. Probe it with a write instead — the filer takes an
ordinary PUT over localhost and needs no credentials:

```bash
kubectl exec -n etl seaweedfs-0 -- sh -c 'echo probe > /tmp/.probe; for b in bronze silver airflow-logs; do printf "%s " "$b"; curl -s -o /dev/null -w "%{http_code}\n" -F file=@/tmp/.probe "http://localhost:8888/buckets/$b/.probe"; done'
```

Anything other than a 2xx is the quota. `scripts/ci/test_seaweedfs_volume_slots.py`
guards the configured slot count, which is why this is worth a guard rather
than a note: it cannot be reproduced on a laptop with disk to spare.

### A Spark submit prints a step heading and then nothing

A submit that cannot get workers does not fail — it waits. It is not silent
about it either: `TaskSchedulerImpl` logs

```text
WARN TaskSchedulerImpl: Initial job has not accepted any resources;
check your cluster UI to ensure that workers are registered
```

every fifteen seconds for as long as it waits. That line is the whole
diagnosis, and it is logged at **WARN** — so a job that sets its own log level
to `ERROR` filters out the one message that explains the hang, and produces ten
minutes of silence instead. Streaming the output does not help, because the
line is never emitted.

Read the logs from the pod while it is still running rather than waiting for
the step to return:

```bash
kubectl logs -n etl -f <spark-driver-pod>
```

If the warning is there, the workers are gone — check them before looking at
the job. If there is no output at all, check the job's own `setLogLevel`
before concluding anything; `scripts/ci/test_spark_log_level.py` guards
against it being set above WARN again.

### A DAG run stays queued although the DAG is unpaused

Different cause from the paused case above, same symptom and the same absence
of an error.

Both DAGs set `max_active_runs=1`, so a run that never reaches a terminal state
holds the only slot for good and every later run queues behind it. #144 hit
exactly that: a run sat in `running` for nine days after a state mismatch, and
the lakehouse quietly stopped being built. A queued run is not an error, so
there is nothing to find in any log.

```bash
kubectl exec -n etl deploy/airflow-scheduler -- airflow dags list-runs -d ingest_source_to_bronze --state running
```

(Confirm the flag form with `airflow dags list-runs --help` — it has moved
between Airflow versions. The Browse → DAG Runs view filtered to `running`
answers the same question.)

Clear the stuck run and the queue drains on its own. Deployments from this repo
set `dagrun_timeout=timedelta(hours=2)`, which makes the scheduler fail a
zombie run the same day instead of waiting on it forever — but a cluster
deployed before that still needs clearing by hand.

### A test step fails

```bash
kubectl get pods -n etl           # find the pod name
kubectl logs -n etl <pod-name>    # read the logs
```

### Upgrading from an older deployment

`deploy.sh` handles most migrations automatically: it removes the retired cdc-sync-daemon and the old raw-manifest Trino before installing the Helm release. Nothing to run by hand for those.

**Renaming object storage renamed an Airflow connection.** The move from MinIO to SeaweedFS renamed the connection id `minio_s3` to `seaweedfs_s3`. The DAGs reach the cluster with your Airflow image, but the connection lives in the `airflow-connections` secret, which only changes when `deploy.sh` runs — so updating one without the other leaves tasks looking up a connection that is not there. It surfaces as a warning rather than an error, followed by something that sounds unrelated:

```text
Unable to find AWS Connection ID 'seaweedfs_s3', switching to empty.
...
NoCredentialsError: Unable to locate credentials
```

Check which key the cluster actually holds:

```bash
kubectl get secret airflow-connections -n etl -o jsonpath='{.data}' | tr ',' '
' | grep -o 'AIRFLOW_CONN_[A-Z0-9_]*'
```

If that prints `AIRFLOW_CONN_MINIO_S3`, re-run `bash k8s/deploy.sh`; it rewrites the secret with the new key. No restart is needed — each task runs in a fresh pod under KubernetesExecutor and reads the secret at pod creation.

One migration it cannot do for you: Kafka storage moved from ephemeral to persistent volumes. Strimzi cannot change the storage type of a running cluster, so if your cluster predates this, delete the Kafka CR once before redeploying (in-flight messages are lost — they were on ephemeral storage anyway, and the CDC connector re-syncs):

```bash
kubectl delete kafka etl-kafka -n etl --ignore-not-found
bash k8s/deploy.sh   # recreates Kafka on persistent volumes
```

---

## Quick Reference

```text
INSTALL   kubectl + helm + docker + docker login
CLONE     git clone https://github.com/kalluripradeep/modern-etl-stack.git
SECRETS   bash k8s/generate-secrets.sh
DEPLOY    bash k8s/deploy.sh
WAIT      kubectl get pods -n etl -w
TEST      bash scripts/test_e2e.sh
OPEN      Airflow :30880 · AI Dashboard :30333 · Grafana :30300 · SeaweedFS :30901 · Spark :30808 · Kafka UI :30801
TRINO     kubectl port-forward svc/trino 8080:8080 -n etl
GRAFANA   Data Platform Health is pre-loaded; import 1860 / 9628 / 315 / 13502 for infra views
```
