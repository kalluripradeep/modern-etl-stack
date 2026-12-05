/**
 * Measure what the routing policy judges (#231 phase 2).
 *
 * Kept apart from routing.ts, which decides. This half talks to three
 * databases and therefore cannot be unit tested without them; the half that
 * decides imports nothing and is tested on its own. Splitting them is what
 * stops the interesting logic from being the untestable logic.
 */
import {
  STORES,
  STORE_NAMES,
  ROUTING_POLICY,
  CONTRACT,
} from './stores.generated.ts';
import { queryWarehouse, queryLakehouse, queryMirror } from './datastores.ts';
import { assess, describe, type StoreReading, type StoreVerdict } from './routing.ts';

type Runner = (sql: string) => Promise<{ rows: unknown[][] }>;

const RUNNERS: Record<string, Runner> = {
  warehouse: queryWarehouse,
  lakehouse: queryLakehouse,
  mirror: queryMirror,
};

function firstNumber(rows: unknown[][]): number | null {
  const value = rows?.[0]?.[0];
  if (value === null || value === undefined) return null;
  const n = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(n) ? n : null;
}

/**
 * True when meta.dbt_quality simply is not there yet.
 *
 * Phase 1 creates `meta` the first time the ingest DAG runs, so its absence
 * is a stage of setup, not a fault. Every other failure means the opposite:
 * the scores exist and this service cannot see them. The usual cause is the
 * role missing USAGE on `meta` -- airflow/dags/access_policy.py records that
 * biting once already, where "the assistant was granted SELECT on
 * meta.dbt_quality and still could not read it".
 *
 * Collapsing the two into one empty result is what let that go unnoticed:
 * a blind governance layer reported itself as an untested one. Exported so
 * the metrics route classifies it the same way rather than keeping a second
 * copy of this judgement.
 */
export function qualityTableAbsent(err: unknown): boolean {
  // undefined_table, invalid_schema_name
  const code = (err as { code?: string } | null)?.code;
  return code === '42P01' || code === '3F000';
}

/**
 * dbt test scores, keyed by physical table name (phase 1).
 *
 * Returns {} when the DAG has not run yet and null when the table could not
 * be read -- the caller must be able to tell "nobody has measured" from
 * "measured, and withheld from us".
 */
async function qualityByTable(): Promise<Record<string, number | null> | null> {
  try {
    const result = await queryWarehouse(
      'SELECT table_name, score FROM meta.dbt_quality',
    );
    const scores: Record<string, number | null> = {};
    for (const [name, score] of result.rows) {
      scores[String(name)] = score === null ? null : Number(score);
    }
    return scores;
  } catch (err) {
    return qualityTableAbsent(err) ? {} : null;
  }
}

let cached: { at: number; verdicts: StoreVerdict[] } | null = null;

/**
 * One reading per store, taken now.
 *
 * Probes run in parallel and a failure is a null rather than a throw: a store
 * that cannot answer is a routing input, not an outage. The cache exists
 * because a reading older than the tightest SLA cannot judge it -- the mirror
 * allows 30s, so `measurementTtlSeconds` is well inside that.
 */
export async function measureStores(): Promise<StoreVerdict[]> {
  const now = Date.now();
  if (cached && now - cached.at < ROUTING_POLICY.measurementTtlSeconds * 1000) {
    return cached.verdicts;
  }

  try {
    return await takeReadings(now);
  } catch {
    // Health checking must never be the thing that breaks the endpoint. An
    // unexpected failure here degrades to "nothing could be measured", which
    // the policy already treats as unusable -- the conservative answer, and
    // the same one a dead store gets.
    return assess(
      STORE_NAMES.map((store) => ({
        store,
        slaSeconds: STORES[store].slaFreshnessSeconds,
        freshnessSeconds: null,
        quality: null,
      })),
      ROUTING_POLICY,
    );
  }
}

async function takeReadings(now: number): Promise<StoreVerdict[]> {
  const quality = await qualityByTable();

  const readings: StoreReading[] = await Promise.all(
    STORE_NAMES.map(async (store) => {
      const def = STORES[store];
      const run = RUNNERS[store];
      let freshnessSeconds: number | null = null;
      if (run) {
        try {
          freshnessSeconds = firstNumber((await run(def.freshnessSql)).rows);
        } catch {
          freshnessSeconds = null;
        }
      }
      // The probe table under this store's own naming, which is the key the
      // quality scores are written under.
      const probeTable = def.tables.orders;
      return {
        store,
        slaSeconds: def.slaFreshnessSeconds,
        freshnessSeconds,
        quality: quality && probeTable in quality ? quality[probeTable] : null,
        qualityUnreadable: quality === null,
      };
    }),
  );

  const verdicts = assess(readings, ROUTING_POLICY);
  cached = { at: now, verdicts };
  return verdicts;
}

export function describeStores(verdicts: StoreVerdict[]): string {
  const labels: Record<string, string> = {};
  for (const name of STORE_NAMES) labels[name] = STORES[name].label;
  return describe(verdicts, labels);
}

/** For the provenance line on the answer (#231 phase 3 reads this too). */
export function provenance(verdicts: StoreVerdict[]): string {
  return verdicts
    .map((v) => {
      const age = v.freshnessSeconds === null ? 'unmeasurable' : `${Math.round(v.freshnessSeconds)}s`;
      return `${v.store}=${age}${v.eligible ? '' : ' (excluded)'}`;
    })
    .join(' · ');
}

/**
 * The data contract keyed by the names that appear in SQL (#231 phase 3).
 *
 * Phase 0 classifies columns per logical table -- `customers`. A query names
 * the physical one -- `mirror.customers_current`, `raw.customers_source` --
 * and which of those it is depends on the store. Both halves are generated
 * from the manifest, so this is a join rather than a second list to maintain.
 */
export function contractByPhysicalTable(): Record<string, Record<string, string>> {
  const byTable: Record<string, Record<string, string>> = {};
  for (const store of STORE_NAMES) {
    for (const [logical, physical] of Object.entries(STORES[store].tables)) {
      const contract = CONTRACT[logical];
      if (contract) byTable[physical] = contract.columns;
    }
  }
  return byTable;
}
