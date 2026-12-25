import type { Database } from '../db/database';
import type { DatabaseConfig } from '../config/types';
import { escapeIdentifier, escapeLiteral } from '../db/utils/escape';

// Unlike schemaHistory, everything here is best-effort: a failure warns and never throws into the load (F1).

export interface RunAuditInput {
    table: string;
    success: boolean;
    rows: number;
    affectedRows: number;
    durationMs: number;
    rowsPerSecond: number;
    phases?: { prepare?: number; configure?: number; load?: number };
    staged: boolean;
    bulkLoad: boolean;
    errorCode?: string;
}

function runAuditTableRef(config: DatabaseConfig): string {
    const table = config.runAuditTable || 'autosql_runs';
    const schema = config.runAuditSchema || config.schema;
    const dialect = config.sqlDialect;
    const t = escapeIdentifier(table, dialect);
    return schema ? `${escapeIdentifier(schema, dialect)}.${t}` : t;
}

// Core metrics are typed scalar columns so they can be queried without JSON functions.
async function bootstrapRunAuditTable(db: Database): Promise<void> {
    const ref = runAuditTableRef(db.getConfig());
    const dialect = db.getConfig().sqlDialect;
    let ddl: string;
    if (dialect === 'mysql') {
        ddl = `CREATE TABLE IF NOT EXISTS ${ref} (
  id              BIGINT AUTO_INCREMENT PRIMARY KEY,
  run_at          DATETIME     NOT NULL,
  schema_name     VARCHAR(255),
  table_name      VARCHAR(255) NOT NULL,
  success         TINYINT(1)   NOT NULL,
  rows_in         BIGINT,
  affected_rows   BIGINT,
  duration_ms     BIGINT,
  rows_per_second BIGINT,
  prepare_ms      INT,
  configure_ms    INT,
  load_ms         INT,
  staged          TINYINT(1),
  bulk_load       TINYINT(1),
  error           TEXT,
  error_code      VARCHAR(64)
);`;
    } else if (dialect === 'sqlserver') {
        ddl = `IF OBJECT_ID(${escapeLiteral(ref, 'sqlserver')}, 'U') IS NULL
CREATE TABLE ${ref} (
  id              BIGINT IDENTITY(1,1) PRIMARY KEY,
  run_at          DATETIME2     NOT NULL,
  schema_name     NVARCHAR(255),
  table_name      NVARCHAR(255) NOT NULL,
  success         BIT           NOT NULL,
  rows_in         BIGINT,
  affected_rows   BIGINT,
  duration_ms     BIGINT,
  rows_per_second BIGINT,
  prepare_ms      INT,
  configure_ms    INT,
  load_ms         INT,
  staged          BIT,
  bulk_load       BIT,
  error           NVARCHAR(MAX),
  error_code      NVARCHAR(64)
);`;
    } else {
        ddl = `CREATE TABLE IF NOT EXISTS ${ref} (
  id              BIGSERIAL PRIMARY KEY,
  run_at          TIMESTAMPTZ  NOT NULL,
  schema_name     VARCHAR(255),
  table_name      VARCHAR(255) NOT NULL,
  success         BOOLEAN      NOT NULL,
  rows_in         BIGINT,
  affected_rows   BIGINT,
  duration_ms     BIGINT,
  rows_per_second BIGINT,
  prepare_ms      INTEGER,
  configure_ms    INTEGER,
  load_ms         INTEGER,
  staged          BOOLEAN,
  bulk_load       BOOLEAN,
  error           TEXT,
  error_code      VARCHAR(64)
);`;
    }
    const res = await db.runTransaction([{ query: ddl, params: [] }]);
    if (!res.success) throw new Error(res.error || 'run-audit bootstrap failed');
}

// The table outlives the load and is read more widely, and a database message can quote row values.
const HIDDEN_ERROR = 'The load failed. Its message is in the load result; only the code is kept here.';
const AUDIT_COLS = 'run_at, schema_name, table_name, success, rows_in, affected_rows, duration_ms, rows_per_second, prepare_ms, configure_ms, load_ms, staged, bulk_load, error, error_code';

// run_at is the app's clock, not the DB's, like schemaHistory's applied_at.
async function insertRunAudit(db: Database, input: RunAuditInput): Promise<void> {
    const config = db.getConfig();
    const ref = runAuditTableRef(config);
    const dialect = config.sqlDialect;
    const schemaName = config.runAuditSchema || config.schema || null;
    const params = [
        // mysql2 would send a Date in the host's time zone, into a column that keeps none.
        dialect === 'mysql' ? new Date().toISOString().slice(0, 19).replace('T', ' ') : new Date(), schemaName, input.table, input.success,
        input.rows, input.affectedRows, input.durationMs, input.rowsPerSecond,
        input.phases?.prepare ?? null, input.phases?.configure ?? null, input.phases?.load ?? null,
        input.staged, input.bulkLoad, input.success ? null : HIDDEN_ERROR, input.errorCode ?? null,
    ];
    const n = params.length;
    let placeholders: string;
    if (dialect === 'mysql') placeholders = Array(n).fill('?').join(', ');
    else if (dialect === 'sqlserver') placeholders = Array.from({ length: n }, (_, i) => `@p${i}`).join(', ');
    else placeholders = Array.from({ length: n }, (_, i) => `$${i + 1}`).join(', ');
    const res = await db.runQuery({ query: `INSERT INTO ${ref} (${AUDIT_COLS}) VALUES (${placeholders})`, params });
    if (!res.success) throw new Error(res.error || 'run-audit insert failed'); // caught and warned by writeRunAudit
}

/** Never throws: a missing CREATE grant or incompatible existing table must not fail the load. */
export async function writeRunAudit(db: Database, input: RunAuditInput): Promise<void> {
    if (!db.getConfig().runAudit) return;
    try {
        await bootstrapRunAuditTable(db);
        await insertRunAudit(db, input);
    } catch (e) {
        db.warn(`runAudit: could not record the run for '${input.table}' (${e instanceof Error ? e.message : String(e)}); the load itself ${input.success ? "succeeded" : "had already failed"}, and only the audit row is missing.`);
    }
}
