#!/usr/bin/env python3
"""Guards for the cross-pipeline benchmarks.

A benchmark that quietly reports a wrong number is worse than no benchmark:
nobody re-checks a figure that already looks plausible, and these figures are
going into a paper. The properties locked here are the ones whose failure
would be invisible in the output.

Runs offline. Nothing here connects to a pipeline.
"""

import importlib.util
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
failures = []


def check(label, condition, detail=""):
    if condition:
        print(f"  ok    {label}")
    else:
        print(f"  FAIL  {label}{(' — ' + detail) if detail else ''}")
        failures.append(label)


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


print("scripts/benchmark.py")
bench = load(ROOT / "scripts" / "benchmark.py", "benchmark")

# 1. Every query must render for every store with nothing left unsubstituted.
#    A stray "{orders}" reaching the database is an error the store reports,
#    but a stray placeholder that happens to be valid SQL is not.
for qname, template in bench.QUERIES.items():
    for store in bench.STORES:
        sql = bench.render(template, store)
        check(
            f"{qname} renders for {store}",
            "{" not in sql and "}" not in sql,
            f"unsubstituted placeholder in: {sql[:70]}",
        )

# 2. The three stores must render to *different* SQL. If a table-name map were
#    ever copied between stores, every pipeline would be measured against the
#    same one and the comparison would agree beautifully and mean nothing.
rendered = {s: bench.render(bench.QUERIES["count_orders"], s) for s in bench.STORES}
check(
    "each store queries its own tables",
    len(set(rendered.values())) == len(rendered),
    f"duplicate SQL across stores: {rendered}",
)

# 3. Percentiles must be nearest-rank, not interpolated. statistics.quantiles
#    would return a p95 no run produced, which for seven samples is a number
#    invented out of two real ones.
# Deliberately skewed and asymmetric: with evenly spaced samples the mean
# lands on a real observation, so an averaging bug would pass "is an observed
# sample" unnoticed. Here mean is 22.0, which is not in the list, and the
# nearest-rank p95 has to be the outlier itself.
samples = [1.0, 2.0, 3.0, 4.0, 100.0]
p95 = bench.percentile(samples, 95)
p50 = bench.percentile(samples, 50)
check("p95 is an observed sample", p95 in samples, f"got {p95}")
check("p50 is an observed sample", p50 in samples, f"got {p50}")
check("p95 keeps the outlier, does not average it away", p95 == 100.0, f"got {p95}")
check("p50 is the middle observation", p50 == 3.0, f"got {p50}")
check("p95 >= p50", p95 >= p50, f"p95={p95} p50={p50}")
check("percentile of empty is None", bench.percentile([], 95) is None)
check("single sample returns itself", bench.percentile([4.2], 95) == 4.2)

# 4. An unset TRINO_URL must raise rather than silently time a query that
#    never ran. The e2e suite treats "not deployed" as a skip; so must this.
bench.TRINO_URL = ""
try:
    bench.run_on("lakehouse", "SELECT 1")
    check("unset TRINO_URL is refused", False, "no error raised")
except bench.BenchmarkError:
    check("unset TRINO_URL is refused", True)
except Exception as e:  # noqa: BLE001
    check("unset TRINO_URL is refused", False, f"wrong error type: {type(e).__name__}")


# 5. Reseeding on top of a populated warehouse must be refused. The customers
#    upsert is ON CONFLICT (customer_id), so leftover rows survive a reseed
#    and a regenerated email can collide with one of them -- raw does not
#    constrain email, so that lands quietly and only dbt reports it. And even
#    without that, each rung would be measured over a mixture of itself and
#    its predecessor.
_real_pg = bench.pg_query
try:
    # assert_destination_empty rather than reseed: reseed runs the real
    # seeder, which would write to whatever database happens to be reachable
    # and, where none is, exits the process out from under this guard.
    bench.pg_query = lambda *a, **k: [[100]]          # warehouse not empty
    try:
        bench.assert_destination_empty()
        check("reseed refuses a populated warehouse", False, "it went ahead")
    except bench.BenchmarkError:
        check("reseed refuses a populated warehouse", True)

    bench.pg_query = lambda *a, **k: [[100]]
    try:
        bench.assert_destination_empty(force=True)
        check("--force overrides the refusal", True)
    except bench.BenchmarkError:
        check("--force overrides the refusal", False, "still refused")

    bench.pg_query = lambda *a, **k: [[0]]            # warehouse empty
    try:
        bench.assert_destination_empty()
        check("an empty warehouse is allowed through", True)
    except bench.BenchmarkError as e:
        check("an empty warehouse is allowed through", False, str(e))
finally:
    bench.pg_query = _real_pg


print("\nairflow/dags — cross-pipe freshness")

# The DAG imports Airflow, which is not installed in every CI job, so read the
# freshness contract out of the source rather than importing the module.
dag_src = (ROOT / "airflow" / "dags" / "ingest_source_to_bronze.py").read_text(encoding="utf-8")

# The pipeline names used to be spelled out in a dict here. They now come
# from the manifest, so what matters is that the probe iterates whatever is
# declared rather than a list of its own -- scripts/ci/test_store_registry.py
# is what checks the manifest actually declares all three.
check(
    "freshness is probed for every declared pipeline",
    "MANIFEST['stores']" in dag_src and "for pipe, store in STORES.items()" in dag_src,
    "a hardcoded pipeline list here would silently skip a store added later",
)
check(
    "the labelled metric is emitted",
    "etl.pipe_freshness." in dag_src,
)
check(
    "the pre-existing etl.freshness gauge is left alone",
    "etl.freshness." in dag_src,
    "renaming it would break the dashboards and alerts that reference it",
)

# The property that matters most: a pipeline that cannot be reached must
# produce no sample. Emitting 0.0 would read on a graph as perfect freshness
# for a pipeline that is down -- exactly backwards, and nobody would question
# a flat green line.
probe_block = dag_src[dag_src.index("def emit_pipe_freshness"):]
probe_block = probe_block[: probe_block.index("\ndef ")] if "\ndef " in probe_block else probe_block
check(
    "a failed probe is skipped, not recorded as zero",
    "log.warning" in probe_block and "_emit_metric" in probe_block,
)
check(
    "the emit is guarded by a None check",
    "is not None" in probe_block,
    "a null MAX() on an empty table would otherwise emit as 0.0",
)

# Both statsd mappings must carry the rule, or the metric reaches Prometheus
# as an unlabelled name and the three pipelines cannot be told apart.
for mapping in ("monitoring/statsd_mapping.yml", "k8s/airflow/helm-values.yaml"):
    text = (ROOT / mapping).read_text(encoding="utf-8")
    check(
        f"{mapping} maps pipe_freshness",
        "airflow.etl.pipe_freshness.*.*" in text and 'pipe: "$1"' in text,
    )

# The exporter must listen where Airflow sends. statsd is fire-and-forget over
# UDP, so a mismatch loses every metric with no error on either side: the
# sender cannot tell, and the exporter simply never sees a packet. This was
# wrong for the whole life of the Compose stack and nothing looked broken.
compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
statsd_port = None
for line in compose.splitlines():
    if "AIRFLOW__METRICS__STATSD_PORT" in line:
        statsd_port = line.split(":")[-1].strip().strip("'\"")
        break
check(
    "statsd-exporter listens on the port Airflow sends to",
    statsd_port is not None and f"--statsd.listen-udp=:{statsd_port}" in compose,
    f"Airflow sends to {statsd_port}; exporter defaults to 9125 unless told otherwise",
)

# Row counts: the stores agreeing with each other is not the same as the
# stores being right. #258 reported 26,872,844 rows against a source of
# 29,994 -- the three stores within 163k of one another, so the only check
# that existed stayed quiet while every figure described data from weeks ago.
RAGHU = {"warehouse": 26_872_844, "lakehouse": 26_872_844, "mirror": 26_709_711}

warn = bench.row_count_warning(29_994, RAGHU)
check(
    "stores far ahead of the source are called out",
    any("earlier, larger seed" in line for line in warn),
    "the run that prompted this printed nothing between the two row counts",
)
check(
    "and the store-to-store check stays quiet, as it did then",
    not any("not all caught up" in line for line in warn),
    "those three counts are within 163k; this must not be what catches it",
)
check(
    "re-running the DAGs is not offered as the remedy",
    "will not" in " ".join(warn) and "remove them" in " ".join(warn),
    "ingest upserts and never deletes, so another DAG run adds to the pile",
)
check(
    "ordinary lag is not called a leftover",
    bench.row_count_warning(30_000_000, RAGHU) == [],
    "30M against 26.9M is a pipeline mid-run, not a stale destination",
)
check(
    "a source far ahead of the stores is called out",
    "have not caught up" in " ".join(bench.row_count_warning(60_000_000, RAGHU)),
    "that is a partial load and the totals should not be quoted",
)
check(
    "matched counts produce no warning at all",
    bench.row_count_warning(26_800_000, RAGHU) == [],
    "a healthy run must stay silent or the warning means nothing",
)
check(
    "an unreachable set of stores does not warn",
    bench.row_count_warning(29_994, {"warehouse": 0, "lakehouse": 0, "mirror": 0}) == [],
    "zero rows everywhere is a failed probe, already reported per store",
)

# The clear-destinations hint. `docker compose down -v` is not wrong on
# Docker; it is wrong when it is the only thing printed, because on a cluster
# it exits 0 having done nothing and the reseed that follows mixes datasets.
os.environ["TARGET"] = "k8s"
k8s_hint = " ".join(bench.clear_destinations_hint())
os.environ["TARGET"] = ""
docker_hint = " ".join(bench.clear_destinations_hint())

check(
    "a cluster is not told to run docker compose",
    "docker compose" not in k8s_hint,
    "it exits 0 having done nothing, and the reseed then mixes two datasets",
)
check(
    "the cluster hint names the volumes that actually hold the data",
    "delete pvc" in k8s_hint and "postgres-dest-data-postgres-dest-0" in k8s_hint,
    "deleting the statefulset leaves the PVC, which is why a redeploy returns the same rows",
)
check(
    "the cluster hint clears all three stores together",
    all(t in k8s_hint for t in ("postgres-dest", "clickhouse", "seaweedfs")),
    "the Iceberg catalog lives in postgres-dest, so a partial wipe strands one half",
)
check(
    "docker still gets the docker answer",
    "docker compose" in docker_hint and "kubectl" not in docker_hint,
    "branching the message must not break the stack it already worked for",
)
check(
    "the procedure the hint points at exists",
    "Starting over" in (ROOT / "DEPLOY_GUIDE.md").read_text(encoding="utf-8"),
    "a message citing a section nobody wrote is worse than no message",
)

print()
if failures:
    print(f"{len(failures)} check(s) failed")
    sys.exit(1)
print("All benchmark guards passed")
