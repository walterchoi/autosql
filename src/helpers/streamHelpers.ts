import crypto from 'crypto';
import type { MetadataHeader, DatabaseConfig, QueryInput, supportedDialects, DataRow } from '../config/types';
import { escapeIdentifier, escapeLiteral, assertSafeLength, placeholder, qualify } from '../db/utils/escape';
import { MYSQL_CONFIG } from '../db/config/mysqlConfig';
import { PGSQL_CONFIG } from '../db/config/pgsqlConfig';
import { SQL_SERVER_CONFIG } from '../db/config/sqlServerConfig';
import { isNumeric } from '../config/groupings';
import { NULL_VALUES, isNullValue, sqlize } from './utilities';
import type { KeyComparisons } from '../db/database';
import { hasFraction } from './metadata';
import { isWrittenDate } from './dateOrder';
import { isKeyedUpsert, primaryKeysOf } from '../db/queryBuilders/shared/insertBuilderShared';
import { upsertTail as mysqlUpsertTail } from '../db/queryBuilders/mysql/upsertTail';
import { upsertTail as pgsqlUpsertTail } from '../db/queryBuilders/pgsql/insertBuilder';
import { buildMerge, writtenKeys } from '../db/queryBuilders/sqlserver/insertBuilder';
import { createStagingStamp, fitTableName, isExpiredStagingStamp } from './stagingNames';

export function generateRunId(): string {
    return createStagingStamp();
}

export function buildStreamStagingTableName(table: string, prefix: string, runId: string): string {
    return `${prefix}${fitTableName(table, prefix.length + 2 + runId.length)}__${runId}`;
}

/** Never matches a session table, which is meant to outlive its run, or a pre-4.0 name, which carries no time. */
export function isExpiredStreamTable(name: string, table: string, prefix: string, now?: number): boolean {
    const runId = name.slice(name.lastIndexOf('__') + 2);
    return name === buildStreamStagingTableName(table, prefix, runId) && isExpiredStagingStamp(runId, now);
}

const DIALECT_CONFIGS = { mysql: MYSQL_CONFIG, pgsql: PGSQL_CONFIG, sqlserver: SQL_SERVER_CONFIG };
const RESUMABLE_MARKER = 'rs_';

/** A pure function of the key, so a later run finds the same table; hashed so the key can't break the identifier. */
export function buildResumableStagingTableName(table: string, prefix: string, sessionKey: string): string {
    const hash = crypto.createHash('sha256').update(sessionKey).digest('hex').slice(0, 8);
    return `${prefix}${table}__${RESUMABLE_MARKER}${hash}`;
}

export function isResumableStreamTable(name: string, table: string, prefix: string): boolean {
    const start = `${prefix}${table}__${RESUMABLE_MARKER}`;
    return name.startsWith(start) && /^[0-9a-f]{8}$/.test(name.slice(start.length));
}

/** `expired` is 1 when the last row is that old. By the database's clock, and 0 for a table without rows, whose age is unknown. */
export function buildIsStagingExpiredQuery(stagingTable: string, days: number, config: DatabaseConfig): QueryInput {
    const last = `MAX(${qi(STAGING_STAGED_AT_COLUMN, config.sqlDialect)})`;
    const limit = config.sqlDialect === 'mysql' ? `CURRENT_TIMESTAMP - INTERVAL ${assertSafeLength(days)} DAY`
        : config.sqlDialect === 'sqlserver' ? `DATEADD(day, -${assertSafeLength(days)}, SYSUTCDATETIME())`
        : `CURRENT_TIMESTAMP - INTERVAL '${assertSafeLength(days)} days'`;
    return { query: `SELECT CASE WHEN ${last} < ${limit} THEN 1 ELSE 0 END AS expired FROM ${refFor(stagingTable, config)}`, params: [] };
}

/** Lets an adopted stream validate against the table that exists, not the shape of its own first chunk. */
export function buildStagingColumnsQuery(stagingTable: string, config: DatabaseConfig): QueryInput {
    const schema = config.schema || config.database || '';
    return {
        query: `SELECT column_name FROM information_schema.columns WHERE table_schema = ${placeholder(config.sqlDialect, 1)} AND table_name = ${placeholder(config.sqlDialect, 2)} ORDER BY ordinal_position`,
        params: [schema, stagingTable]
    };
}

// Column names come from arbitrary caller JSON keys, so every identifier must be escaped.
function qi(name: string, dialect: supportedDialects): string {
    return escapeIdentifier(name, dialect);
}
function refFor(table: string, config: DatabaseConfig): string {
    return qualify(table, config.sqlDialect, config.schema);
}
const stagingTextType = (dialect: supportedDialects): string => dialect === 'mysql' ? 'LONGTEXT' : dialect === 'sqlserver' ? 'NVARCHAR(MAX)' : 'TEXT';

/** Staging-only, never merged. `_autosql_seq` gives the order: cursors are opaque and staged_at ties on MySQL (1s). */
export const STAGING_CURSOR_COLUMN = '_autosql_cursor';
export const STAGING_STAGED_AT_COLUMN = '_autosql_staged_at';
export const STAGING_SEQ_COLUMN = '_autosql_seq';
/** JSON names of the fields sent as null. Any other NULL cell is a field the row didn't have. */
export const STAGING_NULLS_COLUMN = '_autosql_nulls';
export const STAGING_COLUMN_PREFIX = '_autosql_';
export const STAGING_META_COLUMNS = [STAGING_SEQ_COLUMN, STAGING_CURSOR_COLUMN, STAGING_STAGED_AT_COLUMN, STAGING_NULLS_COLUMN];

export function isStagingMetaColumn(column: string): boolean {
    return column.startsWith(STAGING_COLUMN_PREFIX);
}

/** All text: types are only applied by the merge. */
export function buildCreateStreamStagingTableQuery(
    stagingTable: string,
    columns: string[],
    config: DatabaseConfig
): QueryInput {
    const dialect = config.sqlDialect;
    const colType = stagingTextType(dialect);
    const colDefs = columns.map(col => `${qi(col, dialect)} ${colType}`).join(',\n  ');
    const tableRef = refFor(stagingTable, config);

    // DB clock, not the JS clock: a load spread across hosts would interleave their skew.
    const seq = qi(STAGING_SEQ_COLUMN, dialect);
    const stagedAt = qi(STAGING_STAGED_AT_COLUMN, dialect);
    const cursor = qi(STAGING_CURSOR_COLUMN, dialect);
    const metaDefs = dialect === 'mysql'
        ? `${seq} BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY,\n  ${cursor} LONGTEXT NULL,\n  ${stagedAt} DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP`
        : dialect === 'sqlserver'
        ? `${seq} BIGINT IDENTITY(1,1) PRIMARY KEY,\n  ${cursor} NVARCHAR(MAX) NULL,\n  ${stagedAt} DATETIME2 NOT NULL DEFAULT SYSUTCDATETIME()`
        : `${seq} BIGSERIAL PRIMARY KEY,\n  ${cursor} TEXT NULL,\n  ${stagedAt} TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP`;

    const allDefs = `${metaDefs},\n  ${qi(STAGING_NULLS_COLUMN, dialect)} ${colType} NULL,\n  ${colDefs}`;
    if (dialect === 'sqlserver') {
        // SQL Server has no CREATE TABLE IF NOT EXISTS.
        return { query: `IF OBJECT_ID(${escapeLiteral(tableRef, 'sqlserver')}, 'U') IS NULL CREATE TABLE ${tableRef} (\n  ${allDefs}\n);`, params: [] };
    }
    return { query: `CREATE TABLE IF NOT EXISTS ${tableRef} (\n  ${allDefs}\n);`, params: [] };
}

/** Ordered by each cursor's first seq; staged_at alone ties on MySQL's one-second resolution. */
export function buildStagingStateQuery(stagingTable: string, config: DatabaseConfig): QueryInput {
    const dialect = config.sqlDialect;
    const tableRef = refFor(stagingTable, config);
    const seq = qi(STAGING_SEQ_COLUMN, dialect);
    const cursor = qi(STAGING_CURSOR_COLUMN, dialect);
    const stagedAt = qi(STAGING_STAGED_AT_COLUMN, dialect);
    return {
        query: `SELECT ${cursor} AS cursor_value, COUNT(*) AS row_count, MIN(${seq}) AS first_seq, `
             + `MIN(${stagedAt}) AS first_staged_at, MAX(${stagedAt}) AS last_staged_at `
             + `FROM ${tableRef} GROUP BY ${cursor} ORDER BY MIN(${seq})`,
        params: []
    };
}

/** Added columns are nullable because rows already staged have no value for them. */
export function buildAddStreamStagingColumnsQuery(
    stagingTable: string,
    newColumns: string[],
    config: DatabaseConfig
): QueryInput {
    const dialect = config.sqlDialect;
    const tableRef = refFor(stagingTable, config);
    const colType = stagingTextType(dialect);
    // SQL Server takes one ADD with a column list; MySQL and Postgres repeat ADD COLUMN.
    const adds = dialect === 'sqlserver'
        ? `ADD ${newColumns.map(c => `${qi(c, dialect)} ${colType}`).join(', ')}`
        : newColumns.map(c => `ADD COLUMN ${qi(c, dialect)} ${colType}`).join(', ');
    return { query: `ALTER TABLE ${tableRef} ${adds}`, params: [] };
}

// A separate function because String() on a narrowed `unknown` in the same scope trips no-base-to-string.
function stringifyUnknown(v: unknown): string {
    return String(v);
}

export function streamCell(v: unknown): string | null {
    if (v === null || v === undefined) return null;
    if (v instanceof Date) return v.toISOString();
    if (typeof v === "object") return JSON.stringify(v);
    return stringifyUnknown(v);
}

export function buildInsertIntoStreamStagingQuery(
    stagingTable: string,
    columns: string[],
    rows: DataRow[],
    config: DatabaseConfig,
    cursor?: string,
    recordNulls = false,
    asArrays = false
): QueryInput {
    const dialect = config.sqlDialect;
    const tableRef = refFor(stagingTable, config);
    // seq and staged_at are DB-defaulted, so the cursor is the only one ever bound.
    const insertColumns = [
        ...columns,
        ...(cursor !== undefined ? [STAGING_CURSOR_COLUMN] : []),
        ...(recordNulls ? [STAGING_NULLS_COLUMN] : []),
    ];
    const cellFor = (row: DataRow, col: string) => {
        if (col === STAGING_NULLS_COLUMN) {
            const nulls = columns.filter(c => row[c] === null);
            return nulls.length > 0 ? JSON.stringify(nulls) : null;
        }
        if (col !== STAGING_CURSOR_COLUMN) return streamCell(row[col]);
        if (cursor === undefined) throw new Error("buildInsertIntoStreamStagingQuery: STAGING_CURSOR_COLUMN requested with no cursor.");
        return cursor;
    };
    const escapedCols = insertColumns.map(c => qi(c, dialect)).join(', ');

    if (asArrays) {
        const cells = rows.map(row => insertColumns.map(col => cellFor(row, col)));
        const names = insertColumns.map((_, i) => `c${i}`).join(', ');
        // The staging numbers must follow the page's order: the merge keeps the last row of each key.
        if (dialect === 'pgsql') return {
            query: `INSERT INTO ${tableRef} (${escapedCols}) SELECT ${names} FROM unnest(${insertColumns.map((_, i) => `$${i + 1}::text[]`).join(', ')}) WITH ORDINALITY AS page(${names}, n) ORDER BY n`,
            params: insertColumns.map((_, i) => cells.map(row => row[i]))
        };
        // nvarchar(4000) reads a longer cell as NULL.
        const width = (i: number) => cells.some(row => (row[i]?.length ?? 0) > 4000) ? 'max' : '4000';
        return {
            query: `INSERT INTO ${tableRef} (${escapedCols}) SELECT ${names} FROM OPENJSON(@p0) WITH (${insertColumns.map((_, i) => `c${i} nvarchar(${width(i)}) '$[${i}]'`).join(', ')}, n int '$[${insertColumns.length}]') ORDER BY n`,
            params: [JSON.stringify(cells.map((row, n) => [...row, n]))]
        };
    }

    // The caller chunks rows to stay under the database's parameter cap.
    const params: unknown[] = [];
    const rowPlaceholders = rows.map(row => `(${insertColumns.map(col => {
        params.push(cellFor(row, col));
        return placeholder(dialect, params.length);
    }).join(', ')})`);
    return {
        query: `INSERT INTO ${tableRef} (${escapedCols}) VALUES ${rowPlaceholders.join(', ')}`,
        params
    };
}

/** The last-staged row of each key. */
function latestRows(stagingRef: string, keys: string[], dialect: supportedDialects): string {
    return `(SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY `
        + `${keys.map(k => qi(k, dialect)).join(', ')} ORDER BY ${qi(STAGING_SEQ_COLUMN, dialect)} DESC`
        + `) AS ${qi('_autosql_rn', dialect)} FROM ${stagingRef}) ${qi('_autosql_d', dialect)} `
        + `WHERE ${qi('_autosql_rn', dialect)} = 1)`;
}

export function buildSelectFromStreamStagingQuery(
    stagingTable: string,
    config: DatabaseConfig,
    latestPer: string[] = []
): QueryInput {
    const tableRef = refFor(stagingTable, config);
    const rows = latestPer.length > 0 ? `${latestRows(tableRef, latestPer, config.sqlDialect)} ${qi('_autosql_l', config.sqlDialect)}` : tableRef;
    return { query: `SELECT * FROM ${rows} ORDER BY ${qi(STAGING_SEQ_COLUMN, config.sqlDialect)}`, params: [] };
}

export function buildDropStreamStagingTableQuery(
    stagingTable: string,
    config: DatabaseConfig
): QueryInput {
    const tableRef = refFor(stagingTable, config);
    return { query: `DROP TABLE IF EXISTS ${tableRef}`, params: [] };
}

const MYSQL_NUMERIC = ['int', 'bigint', 'smallint', 'tinyint', 'mediumint'];
// float and double go in as text, which MySQL converts exactly. Its DECIMAL has no decimals unless told, so 12.5 became 13.
const MYSQL_DATE    = ['date'];
const MYSQL_DATETIME = ['datetime', 'datetimetz', 'timestamp'];
const MYSQL_TIME    = ['time'];
const MYSQL_BOOL    = ['boolean'];

// Postgres has no tinyint or mediumint, and rejects uncast text for an integer column (R3).
const PG_INT     = ['int', 'integer', 'mediumint'];
const PG_BIGINT  = ['bigint'];
const PG_SMALL   = ['smallint', 'tinyint'];
const PG_FLOAT   = ['float', 'double'];
const PG_DATE    = ['date'];
const PG_TS      = ['datetime', 'timestamp'];
const PG_TSTZ    = ['datetimetz', 'timestamptz'];
const PG_TIME    = ['time'];
const PG_BOOL    = ['boolean'];

// SQL Server's tinyint is unsigned, so it maps to SMALLINT.
const SS_INT      = ['int', 'integer', 'mediumint'];
const SS_BIGINT   = ['bigint'];
const SS_SMALL    = ['smallint', 'tinyint'];
const SS_FLOAT    = ['float', 'double'];
const SS_DATE     = ['date'];
const SS_DATETIME = ['datetime', 'timestamp'];
const SS_OFFSET   = ['datetimetz', 'timestamptz'];
const SS_TIME     = ['time'];
const SS_BOOL     = ['boolean'];

interface CastGroup { types: string[]; target: string; }
interface CastDialect {
    wrap: (quotedCol: string, target: string) => string;
    groups: CastGroup[]; // checked in order; first match wins
    decimalTarget: (len: number, dec: number) => string;
}

const CAST_DIALECTS: Record<'mysql' | 'pgsql' | 'sqlserver', CastDialect> = {
    mysql: {
        wrap: (q, target) => `CAST(${q} AS ${target})`,
        decimalTarget: (len, dec) => `DECIMAL(${len},${dec})`,
        groups: [
            { types: MYSQL_NUMERIC, target: 'SIGNED' },
            { types: MYSQL_DATETIME, target: 'DATETIME' },
            { types: MYSQL_DATE, target: 'DATE' },
            { types: MYSQL_TIME, target: 'TIME' },
            { types: MYSQL_BOOL, target: 'SIGNED' },
        ],
    },
    pgsql: {
        wrap: (q, target) => `${q}::${target}`,
        decimalTarget: (len, dec) => `DECIMAL(${len},${dec})`,
        groups: [
            { types: PG_INT, target: 'INTEGER' },
            { types: PG_BIGINT, target: 'BIGINT' },
            { types: PG_SMALL, target: 'SMALLINT' },
            { types: PG_FLOAT, target: 'FLOAT' },
            { types: PG_TS, target: 'TIMESTAMP' },
            { types: PG_TSTZ, target: 'TIMESTAMPTZ' }, // TIMESTAMP would ignore the offset
            { types: PG_DATE, target: 'DATE' },
            { types: PG_TIME, target: 'TIME' },
            { types: PG_BOOL, target: 'BOOLEAN' },
        ],
    },
    // NULLIF so an empty staged string becomes NULL rather than a cast error.
    sqlserver: {
        wrap: (q, target) => `CAST(NULLIF(${q}, '') AS ${target})`,
        decimalTarget: (len, dec) => `DECIMAL(${len},${dec})`,
        groups: [
            { types: SS_INT, target: 'INT' },
            { types: SS_BIGINT, target: 'BIGINT' },
            { types: SS_SMALL, target: 'SMALLINT' },
            { types: SS_FLOAT, target: 'FLOAT' },
            { types: SS_DATETIME, target: 'DATETIME2' },
            { types: SS_OFFSET, target: 'DATETIMEOFFSET' }, // DATETIME2 would ignore the offset
            { types: SS_DATE, target: 'DATE' },
            { types: SS_TIME, target: 'TIME' },
            { types: SS_BOOL, target: 'BIT' },
        ],
    },
};

/** MySQL's CAST refuses 'true' and a trailing Z, which the other two read as they are. Matches `sqlize`. */
function readableByMysql(q: string, type: string): string {
    if (MYSQL_BOOL.includes(type)) return `CASE WHEN LOWER(${q}) IN ('true', 't', 'yes') THEN '1' WHEN LOWER(${q}) IN ('false', 'f', 'no') THEN '0' ELSE ${q} END`;
    if (MYSQL_DATE.includes(type) || MYSQL_DATETIME.includes(type)) return `TRIM(TRAILING 'Z' FROM ${q})`;
    return q;
}

function castColumn(dialect: 'mysql' | 'pgsql' | 'sqlserver', col: string, colDef: { type: string | null; length?: number; decimal?: number; fractionDigits?: number }, expression?: string): string {
    const cfg = CAST_DIALECTS[dialect];
    const t = (colDef.type || '').toLowerCase();
    const q = dialect === 'mysql' ? readableByMysql(expression ?? qi(col, dialect), t) : expression ?? qi(col, dialect);
    // An existing Postgres NUMERIC can have no limits, and a default scale would round its values.
    if (t === 'decimal' && colDef.length === undefined && dialect === 'pgsql') return cfg.wrap(q, 'DECIMAL');
    if (t === 'decimal') {
        const len = assertSafeLength(colDef.length  ?? 10, 'length');
        const dec = assertSafeLength(colDef.decimal ?? 2, 'decimal');
        return cfg.wrap(q, cfg.decimalTarget(len, dec));
    }
    for (const group of cfg.groups) {
        if (group.types.includes(t)) return cfg.wrap(q, dialect === 'mysql' && colDef.fractionDigits ? `${group.target}(${assertSafeLength(colDef.fractionDigits)})` : group.target);
    }
    return q;
}

const PLAIN_NUMBER = /^\s*[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?\s*$/i;

/** True when the database would read some staged text differently from autosql, so the rows must be converted here. */
export function needsConversion(rows: DataRow[], metaData: MetadataHeader, config: DatabaseConfig): boolean {
    // Read as a plain decimal, "1.234" would be stored as 1.234 instead of 1234.
    if (config.thousandsSeparator === '.') return true;
    return Object.keys(metaData).some(column => {
        const { type, fractionDigits } = metaData[column];
        // MySQL stores "1,234.5" as 1, without an error.
        if (isNumeric(type ?? '')) return rows.some(({ [column]: value }) => typeof value === 'string' && !PLAIN_NUMBER.test(value) && !isNullValue(value, config));
        if (!['date', 'datetime', 'datetimetz', 'timestamp', 'timestamptz'].includes(type ?? '')) return false;
        if (config.columnDateOrders && column in config.columnDateOrders) return true;
        const cutsFractions = config.sqlDialect === 'mysql' ? !fractionDigits : fractionDigits !== undefined;
        return rows.some(row => {
            const text: unknown = row[column];
            if (typeof text !== 'string') return false;
            return isWrittenDate(text) || (cutsFractions && hasFraction(text)) || ((type !== 'datetimetz' || config.sqlDialect === 'mysql') && /:\d{2}.*[+-]\d{2}:?\d{2}$/.test(text))
                || (!!config.sourceTimeZone && !/(Z|[+-]\d{2}:?\d{2})$/.test(text));
        });
    });
}

export function buildMergeFromStreamQuery(
    table: string,
    stagingTable: string,
    metaData: MetadataHeader,
    insertType: 'UPDATE' | 'INSERT',
    config: DatabaseConfig,
    dedupOnPrimaryKey?: boolean,
    gaps?: { stagedColumns?: string[]; absentColumns?: string[]; comparisons?: KeyComparisons; nullTextColumns?: string[] }
): QueryInput {
    const dialect = config.sqlDialect;
    const replaySafe = isKeyedUpsert(insertType, metaData, config);

    const columns = Object.keys(metaData);
    const mainRef = refFor(table, config);
    const rawStagingRef = refFor(stagingTable, config);

    // A resumed run re-sends the page it died on, so staging can hold a key twice; the last-staged row wins.
    // Postgres and SQL Server reject duplicate source keys, only MySQL tolerates them.
    const dedupKeys = primaryKeysOf(metaData);
    const wantsDedup = !!dedupOnPrimaryKey && dedupKeys.length > 0;
    const dedupedRef = wantsDedup
        ? latestRows(rawStagingRef, dedupKeys, dialect)
        : rawStagingRef;
    const absent = replaySafe ? gaps?.absentColumns ?? [] : [];
    const stored = (column: string) => qi(`_autosql_k${absent.indexOf(column)}`, dialect);
    const s = qi('_autosql_s', dialect), t = qi('_autosql_t', dialect), x = qi('_autosql_x', dialect);
    const like = (k: string, expression: string) => gaps?.comparisons && k in gaps.comparisons ? gaps.comparisons[k](expression) : expression;
    const sameKey = (target: string, source: string) => dedupKeys.map(k =>
        `${target}.${qi(k, dialect)} = ${like(k, castColumn(dialect, k, metaData[k], `${source}.${qi(k, dialect)}`))}`).join(' AND ');
    // Locked, so another load can't change a stored value between this read and the merge. MySQL locks what it reads here.
    const storedRows = dialect === 'pgsql'
        ? `(SELECT ${x}.* FROM ${mainRef} ${x} JOIN ${dedupedRef} ${s} ON ${sameKey(x, s)} FOR UPDATE OF ${x}) ${t}`
        : `${mainRef} ${t}${dialect === 'sqlserver' ? ' WITH (UPDLOCK, HOLDLOCK)' : ''}`;
    const stagingRef = absent.length > 0
        ? `(SELECT ${s}.*, ${absent.map(c => `${t}.${qi(c, dialect)} AS ${stored(c)}`).join(', ')} FROM ${dedupedRef} ${s} LEFT JOIN ${storedRows} ON ${sameKey(t, s)}) ${qi('_autosql_j', dialect)}`
        : wantsDedup ? `${dedupedRef} ${s}` : rawStagingRef;
    const isAbsent = (column: string) => {
        const name = escapeLiteral(JSON.stringify(column), dialect), nulls = qi(STAGING_NULLS_COLUMN, dialect);
        const position = dialect === 'mysql' ? `LOCATE(${name}, ${nulls})` : dialect === 'pgsql' ? `POSITION(${name} IN ${nulls})` : `CHARINDEX(${name}, ${nulls})`;
        return `${qi(column, dialect)} IS NULL AND (${nulls} IS NULL OR ${position} = 0)`;
    };
    // Compared byte for byte: MySQL and SQL Server would otherwise also match the surname "Null", or text of only spaces.
    const nullTextAsNull = (column: string): string => {
        const cell = qi(column, dialect);
        const matches = (config.nullValues ?? NULL_VALUES).map(text => {
            const literal = escapeLiteral(text, dialect);
            return dialect === 'mysql' ? `CAST(${cell} AS BINARY) = CAST(${literal} AS BINARY)`
                : dialect === 'sqlserver' ? `(${cell} = ${literal} COLLATE Latin1_General_BIN2 AND DATALENGTH(${cell}) = ${text.length * 2})`
                : `${cell} = ${literal}`;
        });
        return `CASE WHEN ${matches.join(' OR ')} THEN NULL ELSE ${cell} END`;
    };
    const valueOf = (column: string): string => {
        // autosql's own columns aren't staged, so their value for this load goes in directly.
        if (gaps?.stagedColumns && !gaps.stagedColumns.includes(column)) {
            const value = sqlize(metaData[column].calculatedDefault ?? null, metaData[column].type, DIALECT_CONFIGS[dialect], config) as string | null;
            return castColumn(dialect, column, metaData[column], value === null ? 'NULL' : escapeLiteral(value, dialect));
        }
        const cast = castColumn(dialect, column, metaData[column], gaps?.nullTextColumns?.includes(column) ? nullTextAsNull(column) : undefined);
        return absent.includes(column) ? `CASE WHEN ${isAbsent(column)} THEN ${stored(column)} ELSE ${cast} END` : cast;
    };
    const colList  = columns.map(c => qi(c, dialect)).join(', ');

    const castList = columns.map(c => valueOf(c)).join(', ');

    if (dialect === 'sqlserver') {
        const mergeKeys = writtenKeys(metaData, columns);
        if (insertType === 'UPDATE' && mergeKeys.length > 0) {
            const source = `USING (SELECT ${castList} FROM ${stagingRef}) AS source (${colList})`;
            return { query: buildMerge(mainRef, source, columns, metaData, mergeKeys), params: [], replaySafe };
        }
        return { query: `INSERT INTO ${mainRef} (${colList}) SELECT ${castList} FROM ${stagingRef};`, params: [] };
    }
    const upsertTail = dialect === 'mysql' ? mysqlUpsertTail : pgsqlUpsertTail;
    const tail = replaySafe ? upsertTail(table, columns, metaData) : '';
    return { query: `INSERT INTO ${mainRef} (${colList}) SELECT ${castList} FROM ${stagingRef}${tail}`, params: [], replaySafe };
}

function rejectedRowsRef(config: DatabaseConfig): string {
    if (!config.rejectedRowsTable) throw new Error("rejectedRowsTable is required to build this query but is not configured.");
    return qualify(config.rejectedRowsTable, config.sqlDialect, config.rejectedRowsSchema || config.schema);
}

export function buildBootstrapRejectedRowsQuery(config: DatabaseConfig): QueryInput[] {
    const dialect = config.sqlDialect;
    const tableRef = rejectedRowsRef(config);

    let ddl: string;
    if (dialect === 'mysql') {
        ddl = `CREATE TABLE IF NOT EXISTS ${tableRef} (
  id            BIGINT AUTO_INCREMENT PRIMARY KEY,
  target_table  VARCHAR(255) NOT NULL,
  rejected_at   DATETIME     NOT NULL,
  error_message TEXT         NOT NULL,
  raw_data      JSON         NOT NULL
);`;
    } else if (dialect === 'sqlserver') {
        // SQL Server has no CREATE TABLE IF NOT EXISTS and no JSONB, so raw_data is JSON text.
        ddl = `IF OBJECT_ID(${escapeLiteral(tableRef, 'sqlserver')}, 'U') IS NULL
CREATE TABLE ${tableRef} (
  id            BIGINT IDENTITY(1,1) PRIMARY KEY,
  target_table  NVARCHAR(255) NOT NULL,
  rejected_at   DATETIME2     NOT NULL,
  error_message NVARCHAR(MAX) NOT NULL,
  raw_data      NVARCHAR(MAX) NOT NULL
);`;
    } else {
        ddl = `CREATE TABLE IF NOT EXISTS ${tableRef} (
  id            BIGSERIAL PRIMARY KEY,
  target_table  VARCHAR(255) NOT NULL,
  rejected_at   TIMESTAMPTZ  NOT NULL,
  error_message TEXT         NOT NULL,
  raw_data      JSONB        NOT NULL
);`;
    }
    return [{ query: ddl, params: [] }];
}

export function buildInsertRejectedRowsQuery(
    config: DatabaseConfig,
    targetTable: string,
    failures: { row: DataRow; error: string }[]
): QueryInput {
    const dialect = config.sqlDialect;
    const tableRef = rejectedRowsRef(config);

    const now = new Date();
    const rejectedAt = dialect === 'mysql' ? now.toISOString().slice(0, 19).replace('T', ' ') : dialect === 'sqlserver' ? now : now.toISOString();
    const params = failures.flatMap(f => [targetTable, rejectedAt, f.error, JSON.stringify(f.row)]);
    const values = failures.map((_, row) => {
        const [table, at, error, data] = [1, 2, 3, 4].map(i => placeholder(dialect, row * 4 + i));
        return `(${table}, ${at}, ${error}, ${data}${dialect === 'pgsql' ? '::jsonb' : ''})`;
    }).join(', ');
    return { query: `INSERT INTO ${tableRef} (target_table, rejected_at, error_message, raw_data) VALUES ${values}`, params };
}
