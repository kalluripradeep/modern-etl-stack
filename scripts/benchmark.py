#!/usr/bin/env python3
"""Compare the three pipelines against each other on identical data.

The repository already proves the three pipelines are *correct*
(scripts/test_transactions.py). It has never measured what each one costs.
That is the gap this fills, and it is the only question the architecture is
really placed to answer: one operational source feeds a batch warehouse, an
Iceberg lakehouse and a CDC mirror at the same time, on the same rows, so the
three can be compared without the usual caveat that somebody benchmarked
their own product on their own dataset.

Three measurements, none of which need new infrastructure:

  B2  query latency   the same logical question asked of all three stores,
                      p50/p95 over several repetitions
  B3  storage         bytes on disk per pipeline, and bytes per source row
  B4  scale           the above repeated at 10k / 1M / 10M orders

End-to-end freshness (B1) is deliberately not here. Freshness has to be
sampled continuously while the pipelines run, not once from a laptop, so it
is emitted as a gauge by the ingestion DAG and read from Prometheus.

Usage:

    # against a running stack (scripts/test_e2e.sh exports the same vars)
    python scripts/benchmark.py

    # the scale ladder -- reseeds the source, so never point it at anything
    # whose contents matter
    python scripts/benchmark.py --scale 10000
    python scripts/benchmark.py --scale 1000000

    python scripts/benchmark.py --json results.json   # machine-readable too

Every store is queried read-only. The script never writes to a pipeline,
only to postgres-source and only when --scale is given.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

import psycopg2
import requests

# ── Connection settings ──────────────────────────────────────────────────────
# These are the same names scripts/test_transactions.py reads, with the same
# defaults, so scripts/test_e2e.sh can export once and run both.
SOURCE = dict(
    host=os.environ.get("SOURCE_DB_HOST", "localhost"),
    port=int(os.environ.get("SOURCE_DB_PORT", 5432)),
    dbname=os.environ.get("SOURCE_DB_NAME", "sourcedb"),
    user=os.environ.get("SOURCE_DB_USER", "sourceuser"),
    password=os.environ.get("SOURCE_DB_PASSWORD", "sourcepass"),
)
DEST = dict(
    host=os.environ.get("DEST_DB_HOST", "localhost"),
    port=int(os.environ.get("DEST_DB_PORT", 5432)),
    dbname=os.environ.get("DEST_DB_NAME", "destdb"),
    user=os.environ.get("DEST_DB_USER", "destuser"),
    password=os.environ.get("DEST_DB_PASSWORD", "destpass"),
)
CLICKHOUSE_URL = os.environ.get("CLICKHOUSE_URL", "http://localhost:8123")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "chuser")
CLICKHOUSE_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "chpass")
# Unset means "not deployed here", which is a skipped pipeline rather than a
# failure -- the same convention the e2e suite uses.
TRINO_URL = os.environ.get("TRINO_URL", "")

def _load_manifest():
    """Load the pipeline manifest through its own validator.

    Imported by path rather than installed: this script runs from a laptop
    against port-forwards, outside the Airflow image where the DAGs live.
    Going through load_manifest rather than yaml.safe_load buys the store
    validation -- a table template missing its {table} placeholder resolves
    every table to one name, which no database reports as an error and which
    would quietly make the three pipelines agree.
    """
    import importlib.util

    cfg = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "pipeline_config.py"
    spec = importlib.util.spec_from_file_location("pipeline_config", cfg)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["pipeline_config"] = mod
    spec.loader.exec_module(mod)
    return mod.load_manifest()


REPEATS = int(os.environ.get("BENCHMARK_REPEATS", "7"))
WARMUP = int(os.environ.get("BENCHMARK_WARMUP", "1"))


def progress(msg=""):
    """Say which cell is running, on stderr so stdout stays pipeable.

    Fifteen cells at BENCHMARK_REPEATS=50, with the slowest near twenty
    seconds, is a long time to look at a heading and wonder whether anything
    is happening. Overwrites itself on a terminal and prints plainly when
    redirected, so a captured log does not fill with carriage returns.
    """
    if sys.stderr.isatty():
        print(f"\r  {msg:<72}", end="", file=sys.stderr, flush=True)
    elif msg:
        print(f"  {msg}", file=sys.stderr, flush=True)


# ── The stores ───────────────────────────────────────────────────────────────
# Names and dialects come from the manifest's `stores` section, not from a
# copy kept here. Each pipeline lands the same tables under different names
# and speaks a different SQL, and that fact used to be written down in four
# places; the one that drifts is whichever is read least.
#
# Building the table map from the manifest's own table list means a table
# added there becomes queryable here with no edit, and a store added there
# gets measured with no edit either. That is the whole point: adding a fourth
# engine should be a config change, not a patch to the harness.
MANIFEST = _load_manifest()

STORES = {
    name: {
        "label": store["label"],
        "tables": {t: store["table"].format(table=t) for t in MANIFEST["tables"]},
        "date_of": store["date_trunc"],
    }
    for name, store in MANIFEST["stores"].items()
}

# ── B2: the query suite ──────────────────────────────────────────────────────
# Five questions, chosen to exercise different shapes rather than to flatter
# any one engine: a trivial count, a grouped aggregate, a two-table join, a
# three-table join, and an unindexed full scan.
#
# These run against the landed source tables in each store rather than against
# the warehouse's modelled gold.* star schema. That is on purpose -- gold.*
# exists in Pipe 1 only, so including it would measure dbt modelling rather
# than the storage and engine, and the comparison would not mean anything.
# Comparing the modelled layers is a separate exercise.
QUERIES = {
    "count_orders": """
        SELECT count(*) FROM {orders}
    """,
    "daily_revenue": """
        SELECT {date_of_order_date} AS d, sum(total_amount) AS revenue
        FROM {orders}
        WHERE status <> 'cancelled'
        GROUP BY 1
        ORDER BY 1 DESC
        LIMIT 30
    """,
    "top_products": """
        SELECT p.name, sum(oi.quantity * oi.unit_price) AS revenue
        FROM {order_items} oi
        JOIN {products} p ON p.product_id = oi.product_id
        GROUP BY p.name
        ORDER BY revenue DESC
        LIMIT 10
    """,
    "revenue_by_state": """
        SELECT c.state, count(DISTINCT o.customer_id) AS customers,
               sum(oi.quantity * oi.unit_price) AS revenue
        FROM {order_items} oi
        JOIN {orders} o ON o.order_id = oi.order_id
        JOIN {customers} c ON c.customer_id = o.customer_id
        GROUP BY c.state
        ORDER BY revenue DESC
        LIMIT 20
    """,
    "full_scan": """
        SELECT avg(total_amount), min(total_amount), max(total_amount)
        FROM {orders}
    """,
}


def render(sql: str, store: str) -> str:
    """Render a placeholder query for one store's names and dialect."""
    cfg = STORES[store]
    out = sql
    for logical, physical in cfg["tables"].items():
        out = out.replace("{" + logical + "}", physical)
    # Date truncation is the one expression that genuinely differs between
    # the three dialects, so it gets a placeholder of its own rather than
    # three copies of every query that needs it.
    out = out.replace("{date_of_order_date}", cfg["date_of"].format("order_date"))
    return " ".join(out.split())


# ── Store clients ────────────────────────────────────────────────────────────
# ponytail: ch_query/trino_query are near-copies of the helpers in
# scripts/test_transactions.py. Extracting them into a shared module would
# mean changing that file's import graph, which its CI guard imports by path;
# not worth destabilising a passing test for thirty lines. Merge them if a
# third caller ever appears.
class BenchmarkError(RuntimeError):
    """A store could not be reached or rejected the query."""


def pg_query(conn_kwargs: dict, sql: str):
    with psycopg2.connect(**conn_kwargs) as conn:
        # Read-only is enforced on the session, not just promised in a
        # comment: this script points at live pipelines.
        conn.set_session(readonly=True, autocommit=True)
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def ch_query(sql: str):
    r = requests.post(
        f"{CLICKHOUSE_URL}/?default_format=JSONCompact&readonly=1",
        headers={"X-ClickHouse-User": CLICKHOUSE_USER, "X-ClickHouse-Key": CLICKHOUSE_PASSWORD},
        data=sql.encode("utf-8"),
        timeout=120,
    )
    if r.status_code in (401, 403):
        raise BenchmarkError(
            f"ClickHouse rejected user '{CLICKHOUSE_USER}' (HTTP {r.status_code}). "
            "Set CLICKHOUSE_USER/CLICKHOUSE_PASSWORD to match the deployment."
        )
    r.raise_for_status()
    return r.json().get("data", [])


def trino_query(sql: str):
    """Run one statement over Trino's REST protocol, following nextUri.

    Results arrive across pages and the first page usually carries no rows,
    so a single POST reads an empty result and times a query that never ran.
    """
    if not TRINO_URL:
        raise BenchmarkError("TRINO_URL unset — Pipe 2 not reachable from here")
    hdr = {"X-Trino-User": "benchmark"}
    r = requests.post(f"{TRINO_URL}/v1/statement", data=sql.encode("utf-8"), headers=hdr, timeout=120)
    rows = []
    while True:
        r.raise_for_status()
        page = r.json()
        if page.get("error"):
            raise BenchmarkError(page["error"].get("message", "unknown Trino error"))
        rows.extend(page.get("data") or [])
        nxt = page.get("nextUri")
        if not nxt:
            return rows
        r = requests.get(nxt, headers=hdr, timeout=120)


def run_on(store: str, sql: str):
    if store == "warehouse":
        return pg_query(DEST, sql)
    if store == "mirror":
        return ch_query(sql)
    if store == "lakehouse":
        return trino_query(sql)
    raise ValueError(store)


# ── Output helpers ───────────────────────────────────────────────────────────
def step(title: str):
    print(f"\n{'=' * 64}\n  {title}\n{'=' * 64}")


def table(headers, rows):
    widths = [max(len(str(h)), *(len(str(r[i])) for r in rows)) if rows else len(str(h))
              for i, h in enumerate(headers)]
    line = "  " + "  ".join(str(h).ljust(widths[i]) for i, h in enumerate(headers))
    print(line)
    print("  " + "  ".join("-" * w for w in widths))
    for r in rows:
        print("  " + "  ".join(str(c).ljust(widths[i]) for i, c in enumerate(r)))


def percentile(values, pct):
    """Nearest-rank percentile.

    statistics.quantiles interpolates, which invents a p95 that no run
    actually produced. With seven samples that is misleading, so take the
    real observation at the rank instead.
    """
    if not values:
        return None
    ordered = sorted(values)
    k = max(0, min(len(ordered) - 1, int(round(pct / 100.0 * len(ordered) + 0.5)) - 1))
    return ordered[k]


# ── B2: query latency ────────────────────────────────────────────────────────
def bench_queries():
    step("B2 — Query latency: the same question asked of all three pipelines")
    results = {}
    rows = []
    for qname, template in QUERIES.items():
        for store in STORES:
            sql = render(template, store)
            timings = []
            error = None
            try:
                for _ in range(WARMUP):
                    progress(f"{qname} - {store} - warmup")
                    run_on(store, sql)
                for i in range(REPEATS):
                    progress(f"{qname} - {store} - {i + 1}/{REPEATS}")
                    t0 = time.perf_counter()
                    run_on(store, sql)
                    timings.append((time.perf_counter() - t0) * 1000.0)
            except Exception as e:  # noqa: BLE001 - one dead store must not end the run
                error = str(e).split("\n")[0][:80]
            if error:
                rows.append([qname, store, "—", "—", f"failed: {error}"])
                results.setdefault(qname, {})[store] = {"error": error}
            else:
                p50 = percentile(timings, 50)
                p95 = percentile(timings, 95)
                rows.append([qname, store, f"{p50:.1f}", f"{p95:.1f}", f"n={len(timings)}"])
                results.setdefault(qname, {})[store] = {
                    "p50_ms": round(p50, 2), "p95_ms": round(p95, 2), "samples": timings,
                }
    progress()
    print("", file=sys.stderr)
    table(["query", "pipeline", "p50 ms", "p95 ms", "note"], rows)
    print(f"\n  {WARMUP} warmup run(s) discarded, {REPEATS} timed runs per cell.")
    print("  Percentiles are nearest-rank, not interpolated.")
    return results


def row_count_warning(source_rows, counts):
    """What to say when the row counts do not line up. Pure, so it is tested.

    Two different disagreements, and the second used to be invisible.

    The stores can disagree with each other, which means one pipeline is
    behind. They can also agree with each other perfectly and all be wrong
    together: ingest upserts and never deletes, so reseeding the source
    smaller leaves every destination holding its own high-water mark. A run
    in #258 reported 26,872,844 rows against a source of 29,994 -- the three
    stores within 163k of each other, so the store-to-store check stayed
    quiet, and the source count printed two lines below with nothing
    connecting them.

    Returns the lines to print, empty when everything agrees.
    """
    spread = [n for n in counts.values() if n]
    if not spread:
        return []
    lines = []

    if max(spread) > 2 * min(spread):
        lines += [
            "  The pipelines hold materially different row counts, so they are",
            "  not all caught up. Per-row figures remain valid -- each is",
            "  divided by its own rows -- but the totals are not comparable",
            "  until the DAGs have run against the same source.",
        ]

    held = max(spread)
    if source_rows and held > 2 * source_rows:
        lines += [
            f"  WARNING: the stores hold up to {held:,} rows against the source's",
            f"  {source_rows:,}. Ingest upserts and never deletes, so rows from an",
            "  earlier, larger seed are still there. Re-running the DAGs will not",
            "  remove them -- these figures describe that old data, not the source.",
        ]
    elif source_rows and source_rows > 2 * held:
        lines += [
            f"  WARNING: the source holds {source_rows:,} rows and the stores at",
            f"  most {held:,}. The pipelines have not caught up, so these figures",
            "  describe a partial load.",
        ]
    return lines


# ── B3: storage ──────────────────────────────────────────────────────────────
def bench_storage(source_rows):
    step("B3 — Storage: bytes on disk per pipeline")
    results = {}

    def safe(fn, label):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            print(f"  {label} storage unavailable: {str(e).splitlines()[0][:70]}")
            return None

    def warehouse_bytes():
        total = 0
        for physical in STORES["warehouse"]["tables"].values():
            rec = pg_query(DEST, f"SELECT pg_total_relation_size('{physical}')")
            total += int(rec[0][0] or 0)
        return total

    def mirror_bytes():
        rec = ch_query(
            "SELECT sum(bytes_on_disk) FROM system.parts "
            "WHERE database = 'mirror' AND active"
        )
        return int(float(rec[0][0])) if rec and rec[0] and rec[0][0] is not None else 0

    def lakehouse_bytes():
        # Iceberg keeps data files and metadata separately; $files covers the
        # data a query actually reads. Snapshot and manifest overhead is
        # reported next to it rather than folded in, because the two grow for
        # different reasons and maintenance only reclaims one of them.
        total = 0
        for logical in STORES["lakehouse"]["tables"]:
            # nosec B608 - `logical` is a key of the STORES literal above,
            # one of four names fixed in this file. Iceberg metadata tables
            # are addressed by identifier ("orders$files"), and an identifier
            # cannot be bound as a parameter in any dialect, so there is
            # nothing to parameterise even in principle.
            rec = trino_query(
                f'SELECT sum(file_size_in_bytes) FROM iceberg.lake."{logical}$files"'  # nosec B608
            )
            if rec and rec[0] and rec[0][0] is not None:
                total += int(rec[0][0])
        return total

    def lakehouse_snapshots():
        total = 0
        for logical in STORES["lakehouse"]["tables"]:
            # nosec B608 - same as above: a fixed key, not input.
            rec = trino_query(
                f'SELECT count(*) FROM iceberg.lake."{logical}$snapshots"'  # nosec B608
            )
            if rec and rec[0] and rec[0][0] is not None:
                total += int(rec[0][0])
        return total

    sizes = {
        "warehouse": safe(warehouse_bytes, "warehouse"),
        "lakehouse": safe(lakehouse_bytes, "lakehouse"),
        "mirror": safe(mirror_bytes, "mirror"),
    }
    snaps = safe(lakehouse_snapshots, "lakehouse snapshot")

    # Normalise by the rows each store actually holds, not by the source's
    # count. The three pipelines are asynchronous and routinely hold different
    # amounts -- the lakehouse merges and keeps deleted rows, the mirror drops
    # them, and a reseeded source can be an order of magnitude smaller than
    # what the warehouse still has. Dividing every store's bytes by the source
    # count produced a figure that looked entirely reasonable (11 kB/row for
    # Postgres) and was inflated fiftyfold.
    counts = {}
    for store in sizes:
        try:
            t = STORES[store]["tables"]
            sql = (f'SELECT (SELECT count(*) FROM {t["orders"]}) + '  # nosec B608
                   f'(SELECT count(*) FROM {t["order_items"]})')
            rec = run_on(store, sql)
            counts[store] = int(float(rec[0][0])) if rec and rec[0] else 0
        except Exception:  # noqa: BLE001
            counts[store] = 0

    rows = []
    for store, nbytes in sizes.items():
        if nbytes is None:
            rows.append([STORES[store]["label"], "-", "-", "-"])
            continue
        n = counts.get(store, 0)
        per_row = (nbytes / n) if n else 0
        rows.append([STORES[store]["label"], f"{nbytes / 1024 / 1024:.1f} MiB",
                     f"{n:,}", f"{per_row:.0f} B" if n else "no rows"])
        results[store] = {"bytes": nbytes, "rows": n, "bytes_per_row": round(per_row, 2)}
    table(["pipeline", "on disk", "rows held", "per row"], rows)

    print()
    print(f"  Source holds {source_rows:,} rows (orders + order_items).")
    for line in row_count_warning(source_rows, counts):
        print(line)
    if snaps is not None:
        print(f"  Iceberg snapshots retained across the four tables: {snaps}")
        print("  Re-run after the maintenance DAG to see what expire_snapshots reclaims.")
        results["lakehouse_snapshots"] = snaps
    print("  Data files only for Iceberg; warehouse figure is pg_total_relation_size")
    print("  (heap + indexes + TOAST), so the three are not like-for-like internals.")
    print("  The three stores are not given like-for-like hardware either --")
    print("  see 'What each store was given' in docs/BENCHMARKING.md before")
    print("  reading the latency table as an engine comparison.")
    return results


def count_source_rows():
    try:
        rec = pg_query(
            SOURCE,
            "SELECT (SELECT count(*) FROM orders) + (SELECT count(*) FROM order_items)",
        )
        return int(rec[0][0])
    except Exception as e:  # noqa: BLE001
        print(f"  Could not count source rows: {str(e).splitlines()[0][:70]}")
        return 0


# ── B4: scale ────────────────────────────────────────────────────────────────
def clear_destinations_hint():
    """How to empty the destinations, for whichever stack is in front of us.

    Split out and pure so it is tested: the Docker line used to be printed to
    everyone, and `docker compose down -v` silently does nothing on a cluster.
    The operator reads a command, runs it, sees no error, and reseeds on top
    of the rows it was supposed to have removed.
    """
    if os.environ.get("TARGET", "") != "k8s":
        return ["    docker compose down -v && docker compose up -d"]
    return [
        "    kubectl -n etl delete sts postgres-dest clickhouse seaweedfs",
        "    kubectl -n etl delete pvc postgres-dest-data-postgres-dest-0 \\",
        "      clickhouse-data-clickhouse-0 seaweedfs-data-seaweedfs-0",
        "    bash k8s/deploy.sh",
        "",
        "  All three together: the Iceberg catalog lives in postgres-dest, so",
        "  clearing only SeaweedFS leaves a catalog pointing at files that are",
        "  gone. Restart the Debezium task afterwards or the mirror stays empty",
        "  -- see 'Starting over' in DEPLOY_GUIDE.md.",
    ]


def assert_destination_empty(force=False):
    """Refuse to reseed on top of a rung that is still in the warehouse.

    Two separate things go wrong otherwise, and neither announces itself.

    Raw keeps rows the source no longer has. The customers upsert is
    ON CONFLICT (customer_id), so a reseed updates the ids it regenerates
    and leaves every other leftover row untouched. Email is unique at the
    source and deliberately unconstrained in raw -- see raw_ddl() in
    airflow/dags/pipeline_config.py -- so a regenerated id can take an
    address some retained id still holds, and nothing refuses it. The
    warehouse ends up holding a pair the source would have rejected. Only
    the dbt source test on customers.email reports it, after the fact, as
    a quality score rather than as a failure anyone is watching for.

    And even without that, every rung after the first would be measured
    over a mixture of itself and its predecessors -- exactly the
    plausible-looking wrong number this script exists to avoid producing.

    Split out of reseed() so it can be exercised without running the seeder:
    a test that called reseed() directly would seed a real database wherever
    one happened to be reachable.
    """
    try:
        rec = pg_query(DEST, "SELECT count(*) FROM raw.customers_source")
        existing = int(rec[0][0]) if rec else 0
    except Exception:  # noqa: BLE001 - an unreachable warehouse is not a blocker
        existing = 0
    if existing and not force:
        print()
        print(f"  The warehouse already holds {existing:,} customer rows from an")
        print("  earlier run. Reseeding on top of them breaks ingest outright and")
        print("  would otherwise mix this rung with the last one.")
        print()
        print("  Clear the destinations first, then re-run:")
        for line in clear_destinations_hint():
            print(line)
        print()
        print("  --force reseeds anyway, for a source-only measurement.")
        raise BenchmarkError("destination not empty; refusing to mix scale rungs")


def reseed(n_orders, force=False):
    """Reseed postgres-source with n_orders before measuring.

    Delegates to the real seeder rather than reimplementing inserts -- that
    divergence is exactly what broke the e2e suite before (#170), where the
    test's own CREATE TABLE statements did not match the manifest and left
    the source incompatible on every run.
    """
    step(f"B4 — Reseeding postgres-source with {n_orders:,} orders")

    assert_destination_empty(force)

    seeder = Path(__file__).resolve().parents[1] / "sample-data" / "generate_ecommerce.py"
    if not seeder.exists():
        raise BenchmarkError(f"seeder not found at {seeder}")
    import importlib.util

    spec = importlib.util.spec_from_file_location("generate_ecommerce", seeder)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["generate_ecommerce"] = mod

    # Scale the dimensions with the facts. Leaving customers at 100 while
    # orders go to ten million makes every join degenerate -- a hundred
    # groups no matter how much data there is -- which would flatter whichever
    # engine caches grouped results best and measure nothing real.
    os.environ["NUM_ORDERS"] = str(n_orders)
    os.environ.setdefault("NUM_CUSTOMERS", str(max(100, n_orders // 100)))
    os.environ.setdefault("NUM_PRODUCTS", str(max(50, n_orders // 1000)))

    t0 = time.perf_counter()
    try:
        spec.loader.exec_module(mod)
    except ModuleNotFoundError as e:
        # The seeder runs here, in the laptop's interpreter, not in the Airflow
        # image where the DAGs live -- so its dependencies have to be installed
        # locally and the traceback otherwise points at a file nobody edited.
        raise BenchmarkError(
            f"the seeder needs {e.name}, which is not installed here. "
            "pip install -r requirements.txt"
        ) from None
    # main() sits behind an `if __name__ == "__main__"` guard, so importing
    # the module defines the generators without running any of them.
    mod.main()
    print(f"  seeded in {time.perf_counter() - t0:.1f}s")
    print("  Now run the pipelines before measuring, or the numbers describe")
    print("  the previous dataset:")
    # Named in both forms because this script runs from a laptop, where the
    # airflow CLI is not on PATH and the bare command is the one that gets
    # pasted first.
    if os.environ.get("TARGET", "") == "k8s":
        kx = "kubectl exec -n etl deploy/airflow-scheduler -- "
    else:
        kx = "docker exec airflow-scheduler "
    print(f"    {kx}airflow dags trigger ingest_source_to_bronze")
    print(f"    {kx}airflow dags trigger spark_transform_silver")
    print("  Pipe 3 needs no trigger -- Debezium streams the new rows as they land.")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--scale", type=int, metavar="N",
                    help="reseed postgres-source with N orders first (destructive)")
    ap.add_argument("--json", metavar="PATH", help="also write results as JSON")
    ap.add_argument("--skip-storage", action="store_true", help="run B2 only")
    ap.add_argument("--force", action="store_true",
                    help="reseed even when the destinations still hold an earlier rung")
    args = ap.parse_args()

    if args.scale:
        reseed(args.scale, force=args.force)
        print("\n  Stopping here: the pipelines have not run against the new data yet.")
        print("  Re-run without --scale once they have.")
        return 0

    print()
    print(f"  warehouse  {DEST['host']}:{DEST['port']}/{DEST['dbname']}")
    print(f"  lakehouse  {TRINO_URL}")
    print(f"  mirror     {CLICKHOUSE_URL}")

    out = {"queries": bench_queries()}
    if not args.skip_storage:
        out["storage"] = bench_storage(count_source_rows())

    failed = sum(1 for q in out["queries"].values() for c in q.values() if "error" in c)
    step("Summary")
    total = len(QUERIES) * len(STORES)
    print(f"  {total - failed} of {total} query/pipeline cells measured, {failed} failed.")
    if failed:
        print("  Failed cells are shown above; a store that is down is not a zero.")

    if args.json:
        Path(args.json).write_text(json.dumps(out, indent=2), encoding="utf-8")
        print(f"  Wrote {args.json}")
    return 1 if failed == total else 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except BenchmarkError as exc:
        # These are refusals aimed at whoever ran the script, and the message
        # above has already explained what to do. A traceback on top of it just
        # buries the instruction.
        print()
        print(f"  {exc}")
        sys.exit(1)
