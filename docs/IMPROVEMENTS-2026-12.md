# What measuring it found

A record of eleven changes merged between 26 November and 5 December 2026, and
why they are worth writing down together: every one of them came from running
the platform and reading the output, not from reading the code.

Both strands below describe systems that had been running for months, passing
their tests, and quietly wrong.

---

## 1. The warehouse was parallelising onto a single core

A benchmark run measured 14 of 15 query cells. The fifteenth, a three-table
join, failed:

```
could not resize shared memory segment "/PostgreSQL.627441648"
to 16777216 bytes: No space left on device
```

### The wrong fix, and why it looked right

PostgreSQL's parallel query exchanges rows through POSIX shared memory, which
in a container is `/dev/shm`. Container runtimes default that to 64MB and the
pod spec says nothing about it, so the ceiling is invisible in the manifest —
the first place anyone looks.

Raising it to 256Mi was the obvious move. The join then failed again, asking
for 64MB instead of 16MB. That second failure is the useful one: the request
scales with the query, so any number chosen for the mount is a guess about
queries nobody has written yet.

### The actual cause

`postgres-dest` has `limits.cpu: "1"`. Parallel query on one core gives the
leader two workers that contend with it for that core, and pays worker
startup, tuple queues and a shared hash table in `/dev/shm` for no parallelism
at all. The allocation that overflowed existed *only* because of a setting
that could never pay for itself on this hardware.

```yaml
- -c
- max_parallel_workers_per_gather=0
```

Removing the allocation is provably sufficient; sizing the mount against it is
guesswork. The 256Mi mount stayed, because a tmpfs is still better than the
runtime's invisible default, but it is no longer load-bearing.

### The trap it leaves

`emptyDir: {medium: Memory}` counts against the container's memory limit, so a
generous `sizeLimit` converts a failed query into an OOMKill of the whole pod —
a worse failure, harder to attribute. The guard
`scripts/ci/test_dest_shared_memory.py` caps the mount at half the container
limit and asserts bidirectionally that CPU and parallelism move together: one
CPU means parallelism zero, and more than one CPU means parallelism non-zero.
Raising the CPU without raising the other now fails CI.

**Merged:** #259, #260, #261.

---

## 2. The governance layer had never been run

Issue #231 built a governance and trust layer across six phases: a manifest as
data contract, dbt quality and lineage surfaced, policy-driven routing,
provenance on every answer, column-level access policy, and Prometheus metrics
over all of it. Every phase had unit tests. Every phase passed.

Then it was run against a live stack for the first time, and four things were
wrong — each of them a gap between what the policy *decided* and what the
platform then *did* with the decision. No unit test could have caught any of
them, because each half was correct in isolation.

### 2.1 The exclusion was a sentence, not a boundary

The routing policy marked a stale store `DO NOT USE` and the system prompt
asked the model not to query it. That was the entire enforcement. A store the
policy had excluded was still reachable; the only thing between a day-stale
answer and the user was the model's compliance with a paragraph.

Now the tool executor checks the verdict and returns a refusal, recorded as
`refused by policy: <reason>`. (#263)

### 2.2 A store that refused was counted as one that answered

With the above in place, the refusals landed in the query log — and the metric
counting "stores that answered" counted log entries. A refusal was recorded as
an answer, so the first fix quietly corrupted the numbers meant to show it
working. (#264)

### 2.3 Two places the platform said more than it had measured

Quality read `quality unknown (no dbt tests)` for all three stores. For the
lakehouse and the mirror that is not an absence: dbt runs against the
warehouse, so its graph holds only the warehouse's sources and models, and
`iceberg.lake.orders` and `mirror.orders_current` are not in it and never will
be. "No dbt tests" reads as a gap someone should close. It now reads
`quality not measured for this store`.

Worse, with no API key configured the assistant returned a hardcoded order
count and a status breakdown — rendered in the same shape as a real answer,
with no store consulted and no freshness measured. A reviewer running the UI
without a key saw a confident number and no reason to doubt it. It now
refuses and says what is missing. (#265)

### 2.4 Being blind looked identical to having nothing to see

Both readers of `meta.dbt_quality` caught every failure into one empty result:

```ts
} catch {
  return {};
}
```

So "the ingest DAG has not run yet", "the role has no `USAGE` on `meta`" and
"the warehouse is unreachable" produced the same output: every store reported
as unmeasured, and the quality metrics silently absent from the scrape.

This had bitten once before. `airflow/dags/access_policy.py` records it: the
assistant held `SELECT` on `meta.dbt_quality` and still could not read it,
"which made phase 1's whole output invisible to the thing it was built for."
Nothing had been added to say so a second time, and it happened again on a
clean stack.

Only `undefined_table` and `invalid_schema_name` now mean "not there yet".
Anything else says so — the model is told the score could not be read, and the
scrape carries `etl_quality_read_failed` for an alert to hang on. (#266)

### What verification actually required

Phase 1 had never produced a real number anywhere, including CI, which
exercises it with synthetic dbt manifests. Getting one meant running `dbt test`
against the live warehouse (58 tests, 57 passing), loading the artifacts, and
applying the access policy. Only then did a score reach the model:

```
- warehouse (Pipe 1): DO NOT USE -- 49d behind, SLA 2h; quality 1
```

The fix in 2.4 was verified in both directions: revoking `USAGE ON SCHEMA meta`
flipped `etl_quality_read_failed` to 1 and changed every store's line;
reapplying the policy flipped both back.

**Merged:** #262, #263, #264, #265, #266.

---

## 3. What this says about the tests

Eleven changes, and the two substantial strands have the same shape: a system
that had passed its tests for months, failing the first time somebody ran it
and read the output.

The unit tests were not wrong. They were testing halves. The routing policy
correctly decided to exclude a store; the executor correctly ran the SQL it was
given; nothing tested that the second had heard the first. The quality reader
correctly returned an empty map on failure; the describer correctly rendered an
empty map as "not measured"; nothing tested that a *permission error* should
not render as "not measured".

The guards added here are deliberately of a different kind. They assert across
seams rather than within units:

| Guard | Asserts across |
|---|---|
| `test_dest_shared_memory.py` | CPU limit ↔ parallelism setting |
| `test_access_policy.py` | manifest classification ↔ what a real database permits |
| `test_routing_policy.py` | policy verdict ↔ what the executor does |
| `test_provenance.py` | what was measured ↔ what the answer claims |

`test_access_policy.py` now runs its denial matrix against a real PostgreSQL in
CI — plain select, aliased, inside an expression, via select star, in a where
clause, through a view — and was confirmed to fail when the `pii`
classification is broken in the manifest. All 30 guard files in `scripts/ci/`
run on every push.

---

## 4. Housekeeping

Three smaller changes, recorded for completeness:

- **#267** — `assert_destination_empty` justified itself with a
  `UniqueViolation` that can no longer happen: the unique index on
  `raw.customers_source.email` was deliberately dropped so dbt *reports* a
  collision rather than ingest dying on it. What happens instead is quieter and
  is the better argument for the guard — the colliding row lands unopposed and
  the warehouse holds a pair the source would have rejected, with nothing
  failing at the time.
- **#268** — `ui/AGENTS.md` is rewritten by `next dev` on every start, so it was
  put in `.gitignore`. It had been landing in unrelated diffs.
- **#269** — Next 16.4.3 → 16.5.0 and `npm audit fix`; the audit is now clean
  (was 1 critical, 8 moderate). None of the seven Next advisories reach this
  app — they need `use cache`/`unstable_cache`, the edge runtime, `next/image`,
  or a forwarded fetch response, and it uses none of them — so this was hygiene
  and a dev server that starts first time, not an exposure being closed.

---

## Summary

| PR | Change |
|---|---|
| #259 | `/dev/shm` mount for `postgres-dest`, and a guard sizing it against the container limit |
| #260 | Benchmark docs: run counts, what `--scale` seeds, what to run after |
| #261 | Parallelism capped to the cores the container has; hardware table in `BENCHMARKING.md` |
| #262 | Governance guards run in CI; denial matrix asks a real database |
| #263 | Routing exclusion enforced in the executor, not requested in prose |
| #264 | Stores that refused no longer counted as stores that answered |
| #265 | Quality scope stated honestly; demo mode refuses instead of fabricating |
| #266 | A score that could not be read no longer poses as one nobody measured |
| #267 | Reseed guard's stated reason corrected to the one that still applies |
| #268 | Stop tracking a file the dev server rewrites |
| #269 | Next 16.5.0; audit clean |

Reference documentation for the governance layer itself is in
[GOVERNANCE.md](GOVERNANCE.md); measured performance is in
[BENCHMARKING.md](BENCHMARKING.md). This document records only what changed in
this period and what finding it required.
