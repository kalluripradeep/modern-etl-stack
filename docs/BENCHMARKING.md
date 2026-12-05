# Reading a benchmark run

`DEPLOY_GUIDE.md` Step 5b covers how to *run* `scripts/bench/ladder.sh`. This
covers how to read what it gives back, and how to find out what a ceiling is
made of once you have one.

Every number here is from the measured runs on #188, so the worked examples
are real rather than illustrative.

## What the ladder actually exercises

pgbench writes orders into `postgres-source`, which is the common source for
all three pipelines. What happens downstream is not the same for each:

| | How it is driven | Exercised during a run? |
|---|---|---|
| **Pipe 1** — Airflow to `postgres-dest`, then dbt | `@hourly` DAG | **No**, unless an hourly run happens to collide |
| **Pipe 2** — Spark to Iceberg, queried by Trino | `@hourly`, downstream of Pipe 1's bronze parquet | **No** |
| **Pipe 3** — Debezium to Kafka to ClickHouse | Continuous streaming | **Yes** |

The freshness columns sample `mirror.orders` in ClickHouse. That is Pipe 3 and
nothing else.

So "the pipeline absorbed 2897 tps without falling behind" is a statement about
**Pipe 3 only**. Pipes 1 and 2 would meet the same rows on their next hourly
run, as a much larger increment, and this harness has never measured what that
costs. Anything written up from a ladder run should say which pipeline it is
talking about.

`scripts/benchmark.py` is the tool that compares all three, on the same rows at
the same moment. The two answer different questions.

## What each store was given

`scripts/benchmark.py` asks the same five questions of all three stores. It
does not give them the same machine to answer on, and the gap is wide enough
that the latency table cannot be read as an engine comparison without it.

| Pipe | Pods | CPU limit each | **Total CPU** | Memory each | **Total memory** |
|---|---|---|---|---|---|
| 1 · warehouse (PostgreSQL) | 1 | 1 | **1** | 2Gi | **2Gi** |
| 3 · mirror (ClickHouse) | 1 | 2 | **2** | 4Gi | **4Gi** |
| 2 · lakehouse (Trino) | 1 coordinator + 2 workers | 2 | **6** | 4Gi | **12Gi** |

The lakehouse has **six times the CPU and six times the memory** of the
warehouse. The mirror has twice. So a result like "the lakehouse answered the
full scan in 397ms against the warehouse's 6690ms" is a seventeen-fold gap
measured across a six-fold difference in hardware — the direction is real and
the ordering is almost certainly right, but the multiple is not an engine
property and should never be published as one.

Two honest ways to use this:

- **Say what each store was given**, and present the numbers as a comparison of
  the deployment as configured. This is defensible and it is what the figures
  already support.
- **Level the hardware** by raising `k8s/postgres-dest/statefulset.yaml` to
  2 CPU / 4Gi and dropping `server.workers` in `k8s/trino/helm-values.yaml` to
  match, then re-run everything. This answers a different and more interesting
  question, and it invalidates every figure collected before it.

What is not honest is quoting the multiples without the table.

### Parallel query and the CPU limit move together

The warehouse is the one store whose configuration has to be read against its
CPU limit. `max_parallel_workers_per_gather` is **0** while `limits.cpu` is 1,
because a leader and two workers on one core contend for that core while
paying worker startup, tuple queues and a shared hash table in `/dev/shm` for
parallelism they cannot have. That hash table is what failed the three-table
join in #258 — twice, at 16MB and then at 64MB after `/dev/shm` was raised.

So the warehouse figures are **single-threaded PostgreSQL**. Raising the CPU
limit without also raising the parallelism leaves them that way, silently;
`scripts/ci/test_dest_shared_memory.py` fails the build if the two drift apart.

## Baseline the system before every run

A ladder run takes the stack as it finds it. Checks 1 to 4 run before you
start, and each has at some point turned a whole run into something that read
as a measurement and was not one. Checks 5 and 6 are sampled **while the load
runs**, in a second terminal, and are the only way to see which component is
the one in trouble.

Each is a single line — `\` continuations get mangled by some terminals.

### 1. Is the mirror settled?

```bash
kubectl exec -n etl clickhouse-0 -- clickhouse-client --user chuser --password "$(kubectl get secret etl-secrets -n etl -o jsonpath='{.data.CLICKHOUSE_PASSWORD}' | base64 -d)" -q "SELECT dateDiff('second', max(updated_at), now()) FROM mirror.orders"
```

A few seconds is settled. A larger number means one of two things, and they
want opposite responses — so **take two readings, thirty seconds apart**,
before doing anything:

- **The number falls.** The mirror is draining a backlog, and a run started
  now would report that drain as its own freshness. Wait for it.
- **The number grows by the seconds that elapsed between the readings.**
  Nothing is writing to the source. `max(updated_at)` is frozen, so this
  measures how long the stack has been idle, not how far behind Pipe 3 is.
  Waiting makes it worse. There is nothing to fix.

One reading can never tell those apart: an idle stack and a stalled pipeline
produce the same growing number. `ladder.sh` does not ask this question at
all — it commits a row and watches whether the mirror moves, which is the
only form of it that answers on an idle source. If you are about to run the
ladder anyway, just run it: it checks liveness itself and aborts with the
connector command if the pipeline is genuinely down.

### 2. What is the CPU limit actually set to?

```bash
kubectl get statefulset postgres-source -n etl -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}'
```

`kubectl top` gives a number of cores with no denominator. 11541m means 72% at
a 16-core limit and 36% at 32, and nothing at all without this.

Worth re-reading after any deploy: `k8s/deploy.sh` restores the committed value
and silently discards a `kubectl patch`.

### 3. Is the connector task running?

```bash
kubectl exec -n etl kafka-connect-0 -- curl -s localhost:8083/connectors/orders-cdc-connector/status
```

**Read the second `"state"` in the reply.** The first is the connector's and is
almost always `RUNNING`; the task underneath is the one that stops, and Connect
never retries a failed task. `ladder.sh` runs its own liveness check and aborts
on this, so mostly it is what you run after it aborts.

If it is not `RUNNING`, restart the task:

```bash
kubectl exec -n etl kafka-connect-0 -- curl -s -X POST localhost:8083/connectors/orders-cdc-connector/tasks/0/restart
```

Then **go back to check 1 and wait**. The task comes back and starts draining
whatever piled up while it was down, and the mirror is not settled until that
finishes. A ladder started on the drain reports it as steady-state freshness,
which is the one failure mode these checks exist to prevent.

### 4. What are the cgroup counters at?

```bash
kubectl exec -n etl postgres-source-0 -- sh -c 'cat /sys/fs/cgroup/cpu.stat 2>/dev/null || cat /sys/fs/cgroup/cpu/cpu.stat'
```

These are lifetime totals, so they are only useful as a pair — take them again
after the run and subtract. `nr_throttled` is the number to trust; see the
throttling section below for how to read the deltas.

### 5. Where is the backlog, while the load runs?

This has to be sampled **during** an arm, which is the whole point of it — at
rest it always reads zero, because by then the pipeline has caught up whatever
it did under load:

```bash
while true; do echo "$(date +%T) lag=$(kubectl exec -n etl etl-kafka-dual-role-0 -- bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group clickhouse-mirror-orders 2>/dev/null | grep cdc.public.orders | awk '{print $6}')"; sleep 10; done
```

It splits Pipe 3 in half and says which side is slow:

| During an arm | Meaning |
|---|---|
| `lag` climbing | Rows are reaching Kafka faster than ClickHouse drains them. **The consumer side is behind** — but do not assume that means partitions or `kafka_num_consumers`. One consumer on one partition has been measured at 36,747 msg/s on this cluster, three times what the source can offer, so a climbing lag is far more likely to be the node than the topology. Run `drain.sh` before changing either |
| `lag` near zero, but `fresh_med_s` still growing | Rows are not reaching Kafka fast enough to queue. **Debezium is the slow side**, and partitions change nothing — the Postgres connector is one task by design, reading one replication slot |

Both are plausible and the fix for one does nothing for the other, so sample
before changing anything.

### 6. What is each container actually using?

Also during the run, and both pods at once so the two numbers line up in time:

```bash
while true; do kubectl top pods -n etl postgres-source-0 clickhouse-0 --no-headers | awk -v t="$(date +%T)" '{print t, $1, $2, $3}'; sleep 10; done
```

Read each against its own limit — `postgres-source` is 16 cores,
`clickhouse` is 2 (`k8s/clickhouse/statefulset.yaml`). A number without its
denominator means nothing, which is what check 2 is for.

| Reading | What it means |
|---|---|
| ClickHouse near 2000m | It is pegged at its limit. CPU is the constraint and raising it is worth trying |
| ClickHouse well under 2000m while check 5's lag grows | It is **not** CPU-starved. One partition and one consumer is a single thread, and more cores cannot be used by a thread that does not exist |
| `postgres-source` well under 16 cores | The source has headroom, as it has had since the limit went to 16 |

The second row is the one worth waiting for. It decides whether the fix is a
bigger CPU limit or more partitions and consumers, and those are different
changes with no overlap.

Remember `kubectl top` is a rolling average — it answers "is this pegged",
not "was this throttled". For throttling, use the cgroup counters in check 4.

### These belong on a dashboard

Both run-time checks are already collected and neither needs a new exporter:

| Metric | Source | Scrape job |
|---|---|---|
| `container_cpu_usage_seconds_total{namespace="etl", pod="clickhouse-0"}` | cAdvisor | `kubernetes-cadvisor` |
| `kafka_consumergroup_lag{consumergroup="clickhouse-mirror-orders"}` | kafka-exporter | `kafka-exporter` |

Both jobs are in `k8s/02-configmaps.yaml` and scraping now, so a panel over
them is the only missing piece. Use `rate(...[1m])` on the cAdvisor counter to
get cores. A time series beats the loop above for anything longer than one
ladder — the loop is for when you want the numbers in the same terminal as the
run.

## The columns

| Column | What it is |
|---|---|
| **arm** | One row: a single pgbench run at one fixed client count. `CLIENTS="16 32 64 128"` is four arms. Our word, not pgbench's |
| **DURATION** | Seconds *per arm* (`pgbench -T`), default 60. Four arms at 120 is 480s of load |
| **tps** | Transactions per second, as pgbench reports them |
| **lat_ms** | pgbench's `latency average`: mean wall-clock time for one whole `orders.sql` transaction — two SELECTs, two INSERTs, an UPDATE and the commit — from the client's side. Not per statement |
| **fresh_med_s** | End-to-end Pipe 3 lag in seconds: `now() - max(updated_at)` on `mirror.orders`, sampled every 5s *while the load runs*. Median over the **second half** of samples only; the first half is the pipeline absorbing the step up in load |
| **fresh_max_s** | The worst of those same steady-state samples |
| **failed** | pgbench's failed transaction count. An arm that could not start at all prints `FAILED` and the reason instead of a row of zeros |

### tps and lat_ms are not independent

`clients / latency ~= tps`. At 128 clients and 44.7ms: 128 / 0.0447 = 2864,
against a measured 2865.

That identity is why a knee looks the way it does. Past saturation the server
cannot raise tps, so every added client comes out as latency instead. Reading
the two columns together is the whole diagnosis:

```text
clients   tps    lat_ms
 16        559    28.6
 32       1138    28.1     throughput doubling, latency flat     -> headroom
 64       2171    29.5     still doubling, still flat            -> headroom
128       2897    44.2     1.33x throughput for 1.50x latency    -> the knee
```

Freshness is the second, independent ceiling. `tps` flattening means Postgres
saturated; `fresh_med_s` *growing arm over arm* means Pipe 3 fell behind. They
are rarely the same arm, and measuring only the first is how a pipeline gets
called fast while its mirror quietly drifts.

## Finding what a ceiling is made of

Three measurements, in this order. Each one rules something out.

### 1. Is the container being throttled?

`kubectl top` cannot answer this. It reports a rolling average over the scrape
window, so a container pegged in bursts and idle between them reads the same as
one genuinely under its limit. At 8 cores it reported 91%, which turned out to
be both things at once.

The kernel counts throttling directly. Read it before and after a run:

```bash
kubectl exec -n etl postgres-source-0 -- sh -c 'cat /sys/fs/cgroup/cpu.stat 2>/dev/null || cat /sys/fs/cgroup/cpu/cpu.stat'
```

| Field | What it is |
|---|---|
| `usage_usec` | Total CPU consumed since the pod started, in microseconds, summed across cores. **Delta divided by wall time is the average core count used** |
| `user_usec` | The part in Postgres's own code |
| `system_usec` | The part in the kernel — syscalls, disk writes, fsyncs. A high share here is a hint on its own |
| `nr_periods` | Scheduling periods elapsed. One period is 100ms, so this doubles as a clock |
| `nr_throttled` | Periods where the quota ran out early and the container was **stopped** until the period ended |
| `throttled_usec` | Time spent throttled — but **summed per runqueue** on cgroup v2, so it can exceed wall time. Do not turn it into a percentage |

Worked example, four arms at 120s against an 8-core limit:

```text
nr_periods     74,065 -> 78,825     delta 4,760 periods = 476s  (the run was 480s)
nr_throttled      928 ->  1,852     delta 924 = 19.4% of periods
usage_usec  3,396,535 -> 5,609,110  delta 2,212s CPU = 4.65 cores averaged
```

The period delta matching the run length is the check that the counters cover
this run and nothing else. Against a 1.25% lifetime baseline, 19.4% is real
throttling — while averaging 4.65 of 8 cores. That combination is exactly what
an average hides, and it is why `nr_throttled` is the number to trust.

### 2. What are the backends actually waiting on?

Run this a few times *during* an arm. It is the direct answer, not an
inference:

```bash
kubectl exec -n etl postgres-source-0 -- psql -U sourceuser -d sourcedb -tAc "select coalesce(wait_event_type,'(on cpu)'), coalesce(wait_event,'-'), count(*) from pg_stat_activity where state='active' and backend_type='client backend' group by 1,2 order by 3 desc limit 8"
```

| Reading | What it means |
|---|---|
| `(on cpu)` | Backends with no wait event — genuinely running. **If CPU is the bottleneck, this is the large number** |
| `LWLock / WALWrite` | Queued for the WAL write lock. One backend holds it through the write *and* the fsync; the rest wait |
| `IO / WALSync` | The backend doing the actual `fdatasync`. Normally exactly 1, because only the lock holder does it |
| `Client / ClientRead` | Waiting on the client, not the server. Usually pgbench, not a finding |

The measured shape at every arm:

```text
 16 clients   LWLock|WALWrite  15   IO|WALSync 1   (on cpu) 1
 64 clients   LWLock|WALWrite  60   IO|WALSync 1   (on cpu) 1
128 clients   LWLock|WALWrite 127   IO|WALSync 1   (on cpu) 1
```

One backend flushing with everyone else stacked behind it is commit
serialisation, not CPU starvation. `(on cpu)` never rose above 3 at any client
count.

### 3. How fast can the disk actually commit?

```bash
kubectl exec -n etl postgres-source-0 -- pg_test_fsync -f /var/lib/postgresql/data/fsynctest
```

`pg_test_fsync` ships in the `postgres:15` image. The `fdatasync` line is the
one that matters — it is Linux's default `wal_sync_method`.

On the `local-path` volume:

```text
fdatasync   207.237 ops/sec   4825 usecs/op
fsync        64.541 ops/sec  15494 usecs/op
```

207 flushes a second against 2865 tps is **about 14 commits riding every
flush**, so group commit is already doing the heavy lifting and the `WALWrite`
queue is backends waiting on the flush in progress rather than 127 separate
disk waits.

To find how much of the ceiling fsync owns, take it out of the path for one
arm:

```bash
kubectl exec -n etl postgres-source-0 -- psql -U sourceuser -d sourcedb -c "alter system set synchronous_commit=off" -c "select pg_reload_conf()"
```

and put it back afterwards:

```bash
kubectl exec -n etl postgres-source-0 -- psql -U sourceuser -d sourcedb -c "alter system reset synchronous_commit" -c "select pg_reload_conf()"
```

| | tps | lat | CPU |
|---|---|---|---|
| `synchronous_commit=on` | 2,865 | 44.7 ms | 7271m |
| `synchronous_commit=off` | 3,702 | 34.6 ms | 7962m |

1.29x — and CPU lands on 7962m of 8000m, pegged for the first time at that
limit. So at 8 cores fsync was worth 29%, and the moment it stopped binding,
cores did.

### Which of the two mattered more

Raising the CPU limit settled it. At 16 cores, with fsync back in the path:

| limit | tps | lat | CPU |
|---|---|---|---|
| 8 | 2,865 | 44.7 ms | 7271m of 8000m — 91% |
| 16 | 6,001 | 21.3 ms | 11541m of 16000m — 72% |

2.09x the throughput at **half** the latency, and the first reading with real
headroom under the limit. So CPU was the binding constraint at 8 cores after
all, and the queue on `LWLock:WALWrite` was substantially a symptom of it — a
backend that is throttled while holding the lock stalls every backend behind
it.

The reason 207 flushes a second never capped throughput is **group commit**.
The batch grows with concurrency: 14 commits rode each flush at 2,865 tps, 29
at 6,001. The fsync rate sets a floor on commit latency, not a ceiling on
throughput, which is why reasoning from `ops/sec` straight to a tps limit gets
it wrong.

`synchronous_commit=off` is a measurement, not a setting this stack runs. It
trades the last `wal_writer_delay` of commits on a crash — fine on a benchmark
source, not on a real one. It does not break Debezium: logical decoding still
reads flushed WAL, the flush just moves to the WAL writer.

## When the pipeline is the ceiling

Every ladder up to this point measured the source. At a 16-core limit the
source stopped being the interesting half.

```text
clients   tps    lat_ms   fresh_med_s   fresh_max_s
 32      5912      5.4         22            32
 64      6181     10.4         51            57
128      6374     20.1         84            91
```

Read the left half first. Throughput moves 7.8% across a fourfold rise in
clients while latency goes 5.4 → 10.4 → 20.1, doubling every arm. That is the
shape from the knee section, and it means **every arm here is already past the
knee** — at 16 cores the knee sits somewhere below 32 clients, and the source
ceiling is about 6,400 tps.

The cgroup counters confirm CPU is not what holds it there:

```text
nr_periods    578 ->  5,074    delta 4,496 periods = 450s
nr_throttled    0 ->      2    delta 2 = 0.04% of periods
usage_usec  10.3M -> 4,110.4M  delta 4,100s CPU = 11.4 cores over the 360s of load
```

0.04% against 19.4% at the 8-core limit. The container is no longer hitting
its quota in any meaningful way, and the node had 22 cores spare.

Now the right half, which has never done this before. `fresh_med_s` grows
every arm: 22, 51, 84. Lag climbs roughly 25-35 seconds per 120-second arm, so
the mirror falls about **0.2-0.3 seconds behind for every second of load**.

That rate is what converts into a number for Pipe 3. If lag grows at `r`
seconds per second while the source produces `I` rows per second, the mirror is
consuming `I x (1 - r)`:

```text
 64 clients   6181 tps   r=0.21   -> ~4,900 rows/s
128 clients   6374 tps   r=0.28   -> ~4,600 rows/s
```

**Pipe 3 absorbs somewhere around 4,500-5,000 rows a second.** It is the first
figure we have for it, and it sits well under what the source can now produce.

### Confirming it, and why the obvious reading is wrong

A lag that grows is not automatically a pipeline that is too slow. It is also
what a backlog looks like while it drains — which is what we assumed the first
time a freshness number moved, because that run had followed a task restart.

The two are easy to tell apart, and this run settles it: **a draining backlog
makes lag fall.** Lag that rises monotonically, arm after arm, at a rate that
climbs with the offered load, is a consumer that cannot keep up.

To pin the capacity down rather than infer it, hold the rate instead of
saturating and watch whether lag stays flat:

```bash
TARGET=k8s RATE=4500 CLIENTS=64 DURATION=300 bash scripts/bench/ladder.sh
```

`RATE` passes pgbench's `-R`, so the arm offers a fixed transactions-per-second
instead of as many as the clients can push. Flat freshness means Pipe 3 is at
or above that rate; growing freshness means below it. A few runs either side
bracket the real number. Use a long `DURATION` — at 0.2 s/s a 120-second arm
only drifts 24 seconds, which is easy to mistake for noise.

Start from a settled mirror. This run began roughly 12-20 seconds behind, which
costs nothing for the growth *rate* but makes the absolute numbers read worse
than they are.

## Measuring the consumer on its own

`ladder.sh` measures the source and the pipeline together, so a slow consumer
and a slow producer look alike — freshness grows either way. `drain.sh`
separates them. It stops ClickHouse reading, builds a known backlog in Kafka,
then starts it again and times the clear. Nothing is produced during the timed
part, so the number is the consumer's ceiling and nothing else.

```bash
TARGET=k8s CLIENTS=64 BUILD=90 bash scripts/bench/drain.sh
```

It works by dropping `mirror.orders_mv`. The Kafka engine only consumes while
something reads from it, so that is enough to stop it, and the offsets stay
committed under the same group name — recreating the view resumes rather than
replaying.

### What it found, and what that ruled out

The #188 ladder had ClickHouse draining about **1,750 msg/s** while the source
offered ~11,200. Three explanations were on the table, all config, and all of
them looked reasonable:

1. One partition and `kafka_num_consumers` unset — a single consumer thread.
2. `cpu: "2"` on the ClickHouse container, against 16 for Postgres.
3. The materialized view re-parsing the Debezium envelope about eleven times
   per message.

`drain.sh` on Docker Compose, against the same `clickhouse-server:25.3`, the
same generated schema, one partition, one consumer and the same view:

| ClickHouse limits | Drain rate |
|---|---|
| unconstrained (8 cores available) | 43,797 msg/s |
| `--cpus 2` | 33,880 msg/s |
| `--cpus 2 --memory 4g` — the cluster's exact limits | **32,312 msg/s** |

Peak CPU across all three runs was close to **one core**, never the two it was
allowed.

So all three explanations are wrong. A single consumer on a single partition
drains 32,000 msg/s with those eleven JSON parses in the path and the cluster's
own CPU and memory limits applied — eighteen times what kangra managed, and
three times what the source can offer it. **Adding partitions or consumers
would have fixed nothing**, and because `log.retention.bytes` is per partition
(#225) it would have multiplied Kafka's disk bound on a node that was already
out of space.

What is left is the node rather than the configuration — most plausibly its
disk, which `pg_test_fsync` put at 207 `fdatasync`/sec earlier in #188, and
which was full enough to hold the node in `DiskPressure`. The next section
settles that: it was.

### What the cluster measured

`drain.sh` was run on kangra once the disk was healthy — same script, same
schema, same limits, so the only variable left was the node:

```text
target: k8s (namespace etl)   build: 90s at 64 clients
  source produced 5933.192703 tps
  backlog settled at 734955 messages
drained 734955 messages in 20s = 36747 msg/s
```

**36,747 msg/s**, against 1,750 before. The node was the whole story, and the
configuration never had anything to do with it. Nothing about ClickHouse
changed between those two numbers; what changed was #225 — Kafka retention
bounded, Iceberg snapshots expiring, and the node out of `DiskPressure`.

That is a 21x swing from fixing storage, on a component that looked for a
fortnight like it needed more partitions and more CPU.

The headroom is worth stating plainly, because it decides what is worth
tuning next. `orders.sql` writes two messages per transaction, so a source at
5,933 tps offers about 11,900 msg/s and the consumer handles three times
that. Saturating the mirror would need roughly **18,000 tps** from the source,
which is about three times its measured ceiling on 16 cores. **The mirror is
not the constraint at any rate this source can reach.**

Two details from the same run are worth keeping, because both look like
findings and are not:

- `num_rebalance_assignments: 2` on `kafka_orders`, against 1 everywhere else.
  That is `drain.sh` itself: it drops `mirror.orders_mv` and recreates it, and
  rejoining the group is the second assignment. A consumer being kicked out
  repeatedly would keep climbing past 2.
- `kafka_orders` read 1,067,252 messages and `kafka_order_items` 533,626 —
  exactly 2:1. That is the INSERT-plus-UPDATE per transaction confirming
  itself, and it is the ratio to use when converting a tps figure into the
  message rate the consumer actually sees.

If a future run comes back near 1,750 again, `system.kafka_consumers` is the
next place to look — it carries `num_rebalance_assignments` and `exceptions`
per consumer, which is where a consumer that keeps being kicked out of its
group shows up:

```bash
kubectl exec -n etl clickhouse-0 -- clickhouse-client --user chuser --password "$(kubectl get secret etl-secrets -n etl -o jsonpath='{.data.CLICKHOUSE_PASSWORD}' | base64 -d)" -q "SELECT table, num_messages_read, num_rebalance_assignments, length(exceptions) FROM system.kafka_consumers FORMAT Vertical"
```

## Changing the CPU limit between arms

The ladder's ceiling has moved with `postgres-source`'s CPU limit at every
value tested so far, so sweeping that limit is part of running the ladder
rather than a separate exercise. Patch the live StatefulSet instead of editing
the manifest — one line, no continuations:

```bash
kubectl patch statefulset postgres-source -n etl --type=json -p='[{"op":"replace","path":"/spec/template/spec/containers/0/resources/limits/cpu","value":"8"}]'
```

The value is **cores**, quoted: `"8"` is eight, `"500m"` is half of one.
Keep it at or below **half the cores on the node**. Postgres shares that node
with Kafka, Connect, ClickHouse and Spark, and a source permitted to take the
whole machine stops measuring the source and starts measuring what the kernel
takes away from everything else. On the 40-core nodes that ceiling is 20.

Two consequences the command does not mention:

- **It rolls the pod**, and the Debezium task does not come back by itself.
  Restart it before the next arm or the freshness columns will be measuring a
  dead pipeline:

  ```bash
  kubectl exec -n etl kafka-connect-0 -- curl -s -X POST localhost:8083/connectors/orders-cdc-connector/tasks/0/restart
  ```

  Then let the mirror settle before starting a run. A ladder begun straight
  after a restart reports the tail of the backlog as steady-state freshness.

- **`k8s/deploy.sh` reverts it.** The committed value in
  `k8s/postgres-source/statefulset.yaml` wins on the next deploy of that
  component, with no warning that a patch was lost. The patch is for sweeping;
  a value worth keeping gets committed.

Which means a run is only as trustworthy as the limit that was actually live
for it. Read it back rather than remembering it:

```bash
kubectl get statefulset postgres-source -n etl -o jsonpath='{.spec.template.spec.containers[0].resources.limits.cpu}'
```

This is not pedantry. The 16-core run above was read off a `kubectl top` of
11541m, which on its own proves only that the limit was above 8 — it could
have been 12, 16 or 32, and the percentage that makes the reading mean
anything differs in each case.

## Things that have misled us

- **`kubectl top` is an average.** It cannot distinguish bursty throttling from
  a genuine sub-limit ceiling. Use `nr_throttled`.
- **`throttled_usec` is summed per runqueue.** 117s over a 476s run is not 25%
  of wall clock.
- **A long `LWLock:WALWrite` queue is not proof that WAL bounds the rate.**
  Backends queue there whenever commits are serialised, including when the
  backend holding the lock is itself being throttled. Read it together with
  `nr_throttled`, and with what happens when the CPU limit moves.
- **A stopped pipeline does not read as zero freshness.** `max(updated_at)`
  simply stops moving, so lag climbs at one second per second and lands in the
  table as an ordinary-looking number. `ladder.sh` proves the mirror is live
  before measuring anything against it, and aborts if it is not.
- **That liveness check proves a write lands, not that the mirror has caught
  up.** A run started immediately after a failed Connect task is restarted can
  report the tail of the backlog as steady-state freshness. Let the mirror
  settle first, or re-run the arm before believing a freshness number that
  jumped.
- **The row picker is part of the measurement.** `orders.sql` picks its rows
  with `ORDER BY random() LIMIT 1` on `customers` and `products`, twice per
  transaction. Its comment calls that "noise next to the write", which was
  written when the source was doing 212 tps. At 2897 it is around 5,800 sorts
  a second. It is not what bounds the rate — those backends would show as
  `(on cpu)` — but it is a tax on the measurement.
- **pgbench runs inside the container it is measuring.** `ladder.sh` drives it
  with `kubectl exec ... postgres-source-0 -- pgbench` over loopback, so the
  load generator shares Postgres's cgroup and spends the same quota. Every
  `tps` figure in this document is what the source sustains *while also hosting
  its own client*, and every CPU reading includes it. It does not invalidate
  comparisons between arms — it has been true of all of them — but a tight CPU
  limit squeezes pgbench too, so some part of the 8-to-16 core jump is the
  client getting room rather than the server.
- **A growing freshness number is not necessarily a slow pipeline.** It is also
  what a draining backlog looks like. The difference is direction over time: a
  backlog shrinks, a pipeline that cannot keep up does not. Check which one you
  have before concluding anything, and start runs from a settled mirror.
- **A component that looks starved may not be.** ClickHouse held the pipeline
  to 1,750 msg/s on the cluster, and had every appearance of a config problem:
  one partition, one consumer, two CPUs, a view that parses the same JSON
  eleven times. The same configuration drains 32,000 msg/s on a laptop, and
  36,747 msg/s on that same cluster once its disk was healthy — unchanged, so
  every one of those explanations was wrong. Reproduce a bottleneck somewhere
  else before changing the thing it points at — `scripts/bench/drain.sh`
  exists for that.
