import crypto from 'crypto';
import os from 'os';
import type { Database } from '../db/database';
import type { MetadataHeader, DatabaseConfig, QueryResult } from '../config/types';
import { SchemaDriftError } from '../errors';
import { escapeIdentifier, escapeLiteral } from '../db/utils/escape';

// Key-sorted at every level so checksums are deterministic.
function stableStringify(val: unknown): string {
    if (Array.isArray(val)) return `[${val.map(stableStringify).join(',')}]`;
    if (val !== null && typeof val === 'object') {
        const keys = Object.keys(val).sort();
        return `{${keys.map(k => `${JSON.stringify(k)}:${stableStringify((val as Record<string, unknown>)[k])}`).join(',')}}`;
    }
    return JSON.stringify(val);
}

export function computeChecksum(schema: MetadataHeader): string {
    // Left out because checksums recorded by 3.x don't have it.
    const comparable = Object.fromEntries(Object.entries(schema).map(([column, definition]) => [column, { ...definition, fractionDigits: undefined }]));
    return crypto.createHash('sha256').update(stableStringify(comparable)).digest('hex');
}

function getAppliedBy(): string {
    return `${os.hostname()}:${process.pid}`;
}

// Escape schema and table separately: splitting a joined `schema.table` string on '.' corrupts dotted names (A13).
function historyTableRef(config: DatabaseConfig): string {
    const table = config.schemaHistoryTable || 'autosql_schema_history';
    const schema = config.schemaHistorySchema || config.schema;
    const dialect = config.sqlDialect;
    const t = escapeIdentifier(table, dialect);
    return schema ? `${escapeIdentifier(schema, dialect)}.${t}` : t;
}

export async function bootstrapSchemaHistoryTable(db: Database): Promise<void> {
    const ref = historyTableRef(db.getConfig());
    const dialect = db.getConfig().sqlDialect;
    let ddl: string;
    if (dialect === 'mysql') {
        ddl = `CREATE TABLE IF NOT EXISTS ${ref} (
  id              BIGINT AUTO_INCREMENT PRIMARY KEY,
  table_name      VARCHAR(255) NOT NULL,
  version         INT UNSIGNED NOT NULL,
  status          VARCHAR(20)  NOT NULL,
  applied_at      DATETIME     NOT NULL,
  applied_by      VARCHAR(255),
  previous_schema JSON         NOT NULL,
  new_schema      JSON,
  changes         JSON         NOT NULL,
  checksum        CHAR(64),
  UNIQUE KEY uq_table_version (table_name, version)
);`;
    } else if (dialect === 'sqlserver') {
        // SQL Server has no CREATE TABLE IF NOT EXISTS and no native JSON type.
        ddl = `IF OBJECT_ID(${escapeLiteral(ref, 'sqlserver')}, 'U') IS NULL
CREATE TABLE ${ref} (
  id              BIGINT IDENTITY(1,1) PRIMARY KEY,
  table_name      NVARCHAR(255) NOT NULL,
  version         INT           NOT NULL,
  status          NVARCHAR(20)  NOT NULL,
  applied_at      DATETIME2     NOT NULL,
  applied_by      NVARCHAR(255),
  previous_schema NVARCHAR(MAX) NOT NULL,
  new_schema      NVARCHAR(MAX),
  changes         NVARCHAR(MAX) NOT NULL,
  checksum        CHAR(64),
  CONSTRAINT uq_autosql_schema_history_table_version UNIQUE (table_name, version)
);`;
    } else {
        ddl = `CREATE TABLE IF NOT EXISTS ${ref} (
  id              BIGSERIAL PRIMARY KEY,
  table_name      VARCHAR(255) NOT NULL,
  version         INTEGER      NOT NULL,
  status          VARCHAR(20)  NOT NULL,
  applied_at      TIMESTAMPTZ  NOT NULL,
  applied_by      VARCHAR(255),
  previous_schema JSONB        NOT NULL,
  new_schema      JSONB,
  changes         JSONB        NOT NULL,
  checksum        CHAR(64),
  UNIQUE (table_name, version)
);`;
    }
    const res = await db.runTransaction([{ query: ddl, params: [] }]);
    if (!res.success) {
        // Fail loudly: carrying on would record nothing and later report "no drift" while blind (A19).
        throw new Error(`schemaHistory: failed to create the history table ${ref}: ${res.error ?? "unknown error"}. Grant the load user CREATE on the schema/database, or disable schemaHistory.`);
    }
}

// A `pending` start older than this is a crashed run and is marked failed; no real migration takes this long.
const STALE_PENDING_MS = 60 * 60 * 1000;

async function sweepStalePending(db: Database, table: string): Promise<void> {
    const ref = historyTableRef(db.getConfig());
    const dialect = db.getConfig().sqlDialect;
    const cutoff = new Date(Date.now() - STALE_PENDING_MS);
    const tableRef = ref;
    if (dialect === 'mysql') {
        await db.runQuery({
            query: `UPDATE ${tableRef} SET status = 'failed' WHERE table_name = ? AND status = 'pending' AND applied_at < ?`,
            params: [table, cutoff.toISOString().slice(0, 19).replace('T', ' ')]
        }).catch(() => {});
    } else if (dialect === 'sqlserver') {
        await db.runQuery({
            query: `UPDATE ${tableRef} SET status = 'failed' WHERE table_name = @p0 AND status = 'pending' AND applied_at < @p1`,
            params: [table, cutoff] // Date binds to DATETIME2 via mssql
        }).catch(() => {});
    } else {
        await db.runQuery({
            query: `UPDATE ${tableRef} SET status = 'failed' WHERE table_name = $1 AND status = 'pending' AND applied_at < $2`,
            params: [table, cutoff.toISOString()]
        }).catch(() => {});
    }
}

const UNIQUE_VIOLATION = /duplicate|unique/i;

export async function recordMigrationStart(
    db: Database,
    table: string,
    previousSchema: MetadataHeader,
    changes: object
): Promise<number | undefined> {
    const ref = historyTableRef(db.getConfig());
    const dialect = db.getConfig().sqlDialect;
    const appliedBy = getAppliedBy();

    await sweepStalePending(db, table);

    // Without a schema lock, two migrations can compute the same version and hit the unique constraint, so retry.
    const maxAttempts = 5;
    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
        const now = new Date();
        let result: QueryResult;
        if (dialect === 'mysql') {
            const tableRef = ref;
            const query = `INSERT INTO ${tableRef} (table_name, version, status, applied_at, applied_by, previous_schema, changes)
SELECT ?, COALESCE(MAX(version), 0) + 1, 'pending', ?, ?, ?, ?
FROM ${tableRef} WHERE table_name = ?`;
            // LAST_INSERT_ID() is per connection, so it must share a transaction with the INSERT or the row stays 'pending'.
            result = await db.runTransaction([
                {
                    query,
                    params: [
                        table,
                        now.toISOString().slice(0, 19).replace('T', ' '),
                        appliedBy,
                        JSON.stringify(previousSchema),
                        JSON.stringify(changes),
                        table
                    ],
                    // A repeat only leaves an extra pending row, which sweepStalePending clears.
                    replaySafe: true
                },
                { query: 'SELECT LAST_INSERT_ID() AS id', params: [] }
            ]);
        } else if (dialect === 'sqlserver') {
            const tableRef = ref;
            // OUTPUT INSERTED.id returns the new id in the same statement; SQL Server has no RETURNING.
            const query = `INSERT INTO ${tableRef} (table_name, version, status, applied_at, applied_by, previous_schema, changes)
OUTPUT INSERTED.id
SELECT @p0, COALESCE(MAX(version), 0) + 1, 'pending', @p1, @p2, @p3, @p4
FROM ${tableRef} WHERE table_name = @p0`;
            result = await db.runQuery({
                query,
                params: [table, now, appliedBy, JSON.stringify(previousSchema), JSON.stringify(changes)]
            });
        } else {
            const tableRef = ref;
            // Without the cast Postgres infers $1 as text in one place and varchar in the other, and rejects the query.
            const query = `INSERT INTO ${tableRef} (table_name, version, status, applied_at, applied_by, previous_schema, changes)
SELECT $1::varchar, COALESCE(MAX(version), 0) + 1, 'pending', $2, $3, $4::jsonb, $5::jsonb
FROM ${tableRef} WHERE table_name = $1
RETURNING id`;
            result = await db.runQuery({
                query,
                params: [
                    table,
                    now.toISOString(),
                    appliedBy,
                    JSON.stringify(previousSchema),
                    JSON.stringify(changes)
                ]
            });
        }

        const id = Number(result.results?.[0]?.id ?? 0);
        if (id > 0) return id;
        if (attempt < maxAttempts && UNIQUE_VIOLATION.test(result.error ?? '')) continue;
        // undefined, not 0: callers skip the later update on undefined, where 0 would run WHERE id = 0 (A19).
        db.warn(`schemaHistory: could not record migration start for '${table}' (${result.error ?? 'unknown error'}); the schema change will proceed but won't be recorded in history.`);
        return undefined;
    }
    db.warn(`schemaHistory: could not record migration start for '${table}' after ${maxAttempts} attempts; the schema change will proceed but won't be recorded in history.`);
    return undefined;
}

async function updateHistoryStatus(
    db: Database,
    id: number,
    status: 'applied' | 'failed' | 'rolled_back',
    newSchema?: MetadataHeader,
    checksumSchema?: MetadataHeader | null
): Promise<void> {
    const ref = historyTableRef(db.getConfig());
    const dialect = db.getConfig().sqlDialect;
    // Checksum the introspected schema, as the drift check does: an inferred one differs after normal type round-trips (A6).
    // `null` stores no baseline; `undefined` falls back to `newSchema`.
    const checksumSource = checksumSchema !== undefined ? checksumSchema : newSchema;
    const checksum = checksumSource ? computeChecksum(checksumSource) : null;

    if (dialect === 'mysql') {
        const tableRef = ref;
        await db.runQuery({
            query: `UPDATE ${tableRef} SET status = ?, new_schema = ?, checksum = ? WHERE id = ?`,
            params: [status, newSchema ? JSON.stringify(newSchema) : null, checksum, id]
        });
    } else if (dialect === 'sqlserver') {
        const tableRef = ref;
        await db.runQuery({
            query: `UPDATE ${tableRef} SET status = @p0, new_schema = @p1, checksum = @p2 WHERE id = @p3`,
            params: [status, newSchema ? JSON.stringify(newSchema) : null, checksum, id]
        });
    } else {
        const tableRef = ref;
        await db.runQuery({
            query: `UPDATE ${tableRef} SET status = $1, new_schema = $2::jsonb, checksum = $3 WHERE id = $4`,
            params: [status, newSchema ? JSON.stringify(newSchema) : null, checksum, id]
        });
    }
}

export async function recordMigrationSuccess(db: Database, id: number, newSchema: MetadataHeader, checksumSchema?: MetadataHeader | null): Promise<void> {
    await updateHistoryStatus(db, id, 'applied', newSchema, checksumSchema);
}

export async function recordMigrationRolledBack(db: Database, id: number): Promise<void> {
    await updateHistoryStatus(db, id, 'rolled_back');
}

export async function recordMigrationFailed(db: Database, id: number): Promise<void> {
    await updateHistoryStatus(db, id, 'failed');
}

/** No applied record yet means no drift. */
export async function detectSchemaDrift(
    db: Database,
    table: string
): Promise<{ drifted: boolean; expected: string | null; actual: string }> {
    const config = db.getConfig();
    const ref = historyTableRef(config);
    const dialect = config.sqlDialect;

    // Read the baseline first: on a first run the table is legitimately absent, so don't warn that it's missing (A6/A19).
    let query: string;
    if (dialect === 'mysql') {
        const tableRef = ref;
        query = `SELECT checksum FROM ${tableRef} WHERE table_name = ? AND status = 'applied' ORDER BY version DESC LIMIT 1`;
    } else if (dialect === 'sqlserver') {
        const tableRef = ref;
        query = `SELECT TOP 1 checksum FROM ${tableRef} WHERE table_name = @p0 AND status = 'applied' ORDER BY version DESC`;
    } else {
        const tableRef = ref;
        query = `SELECT checksum FROM ${tableRef} WHERE table_name = $1 AND status = 'applied' ORDER BY version DESC LIMIT 1`;
    }

    const result = await db.runQuery({ query, params: [table] });
    const expected = (result.success && result.results?.length) ? ((result.results[0].checksum ?? null) as string | null) : null;
    if (expected === null) {
        return { drifted: false, expected: null, actual: '' };
    }

    // Both sides come from introspection, so an unchanged table matches exactly.
    const liveSchema = await db.getTableMetaData(config.schema || config.database || '', table);
    if (!liveSchema) {
        // An unreadable table is not a clean bill, so warn instead of silently reporting no drift (A19).
        db.warn(`Schema drift check for '${table}' could not read the live table schema (introspection returned nothing); skipping the check. This is not a clean bill — verify the table if it persists.`);
        return { drifted: false, expected, actual: '' };
    }
    const actual = computeChecksum(liveSchema);
    const drifted = expected !== actual;

    if (drifted) {
        const msg = `Schema drift detected on table '${table}': live checksum (${actual.slice(0, 8)}…) does not match last recorded checksum (${expected.slice(0, 8)}…). The table may have been modified outside autosql.`;
        if (config.strictDriftDetection) {
            throw new SchemaDriftError(msg);
        }
        db.warn(msg);
    }

    return { drifted, expected, actual };
}

/** From the last 'applied' record at or before `at`; null when there is none. */
export async function getSchemaAt(
    db: Database,
    table: string,
    at: Date
): Promise<MetadataHeader | null> {
    const config = db.getConfig();
    const ref = historyTableRef(config);
    const dialect = config.sqlDialect;

    let query: string;
    let params: unknown[] = [table, at.toISOString()];
    if (dialect === 'mysql') {
        const tableRef = ref;
        query = `SELECT new_schema FROM ${tableRef} WHERE table_name = ? AND status = 'applied' AND applied_at <= ? ORDER BY applied_at DESC LIMIT 1`;
    } else if (dialect === 'sqlserver') {
        const tableRef = ref;
        query = `SELECT TOP 1 new_schema FROM ${tableRef} WHERE table_name = @p0 AND status = 'applied' AND applied_at <= @p1 ORDER BY applied_at DESC`;
        params = [table, at]; // Date, not an ISO string: a trailing 'Z' can fail the DATETIME2 compare
    } else {
        const tableRef = ref;
        query = `SELECT new_schema FROM ${tableRef} WHERE table_name = $1 AND status = 'applied' AND applied_at <= $2 ORDER BY applied_at DESC LIMIT 1`;
    }

    const result = await db.runQuery({ query, params });
    if (!result.success || !result.results?.length) return null;

    const raw: unknown = result.results[0].new_schema;
    if (!raw) return null;

    return (typeof raw === 'string' ? JSON.parse(raw) : raw) as MetadataHeader;
}
