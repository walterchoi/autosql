import crypto from "crypto";
import { Readable } from "stream";
import type { ResultSetHeader, FieldPacket, PoolConnection, Pool, RowDataPacket } from "mysql2/promise";
import type * as mysql2 from "mysql2/promise";
import { Database } from "./database";
import { MYSQL_PERMANENT_ERRORS } from './permanentErrors/mysql';
import type { QueryInput, QueryWithParams, DatabaseConfig, AlterTableChanges, MetadataHeader, InsertInput, QueryResult, DataRow } from "../config/types";
import { normalizeResultKeys, isMetadataHeader } from "../helpers/utilities";
import { serializeRowsToCopyText } from "../helpers/bulkLoad";
import { MYSQL_CONFIG } from "./config/mysqlConfig";
import { isValidSingleQuery } from './utils/validateQuery';
import { escapeIdentifier, escapeLiteral } from './utils/escape';
import { compareMetaData, applyPendingPrimaryKeyFlags } from '../helpers/metadata';
import { MySQLTableQueryBuilder } from "./queryBuilders/mysql/tableBuilder";
import { MySQLIndexQueryBuilder } from "./queryBuilders/mysql/indexBuilder";
import { MySQLInsertQueryBuilder } from "./queryBuilders/mysql/insertBuilder";
import { AutoSQLHandler } from "./autosql";
import { SchemaLockTimeoutError } from "../errors";
const DIALECT_CONFIG = MYSQL_CONFIG

const CREATE_INDEX = /^CREATE INDEX (`(?:[^`]|``)+`) ON ((?:`(?:[^`]|``)+`\.)?`(?:[^`]|``)+`) (\(`(?:[^`]|``)+`\));$/;

/**
 * Rewrite autosql's `CREATE TABLE` + N×`CREATE INDEX` list so the indexes are added by one ALTER: each
 * MySQL DDL statement is its own durable commit. Null when the list is any other shape.
 */
function foldCreateIndexes(queries: QueryInput[]): QueryInput[] | null {
    const texts = queries.map(query => typeof query === "string" ? query : query.query);
    if (texts.length < 3 || !texts[0].startsWith("CREATE TABLE IF NOT EXISTS ")) return null;
    const indexes = texts.slice(1).map(text => CREATE_INDEX.exec(text));
    const clauses: string[] = [];
    let table = "";
    for (const match of indexes) {
        if (!match || (table !== "" && match[2] !== table)) return null;
        table = match[2];
        clauses.push(`ADD INDEX ${match[1]} ${match[3]}`);
    }
    return [queries[0], { query: `ALTER TABLE ${table} ${clauses.join(", ")};`, params: [] }];
}

export class MySQLDatabase extends Database {
    private schemaLockConnections: Map<string, PoolConnection> = new Map();

    constructor(config: DatabaseConfig) {
        super(config);
        this.autoSQLHandler = new AutoSQLHandler(this);
    }

    establishDatabaseConnection(): Promise<void> {
        // Synchronous, but wrapped so a throw here rejects like every other dialect's implementation.
        try {
            let mysql: typeof mysql2;
            try {
                // Lazy require, not a static import: mysql2 is an OPTIONAL peer dependency — a static
                // import would force every consumer to install all three drivers.
                // eslint-disable-next-line @typescript-eslint/no-require-imports
                mysql = require("mysql2/promise") as typeof mysql2;
            } catch {
                throw new Error("Missing required dependency 'mysql2'. Please install it to use MySQLDatabase.");
            }
            // TLS passthrough. mysql2 rejects `ssl: true` (wants an object/named profile), so normalise
            // `true` → `{}` (enable TLS, default verification); an object is passed as-is.
            const ssl = this.config.ssl;
            this.warnInsecureTlsAndTunnelConflict(ssl);
            this.connection = mysql.createPool({
                host: this.config.host,
                user: this.config.user,
                password: this.config.password,
                database: this.config.database || this.config.schema,
                port: this.config.port || 3306,
                connectionLimit: this.config.connectionLimit || 5,
                // Without this, mysql2 returns every BIGINT/large-DECIMAL value as a lossy JS
                // Number — silently rounded past Number.MAX_SAFE_INTEGER (2^53-1), corrupting a
                // large id on read and breaking uniqueness (two distinct bigints can round to the
                // same double). pg/mssql's drivers already default to an exact string for these;
                // this makes mysql2 match. A value already inside the safe range is unaffected
                // (still a Number) — only genuinely-too-big values switch from a wrong Number to
                // an exact String, which sqlize/predictType already handle as input.
                supportBigNumbers: true,
                // Pin the connection charset to a 4-byte-capable encoding. Without this mysql2 negotiates
                // its default (historically 3-byte utf8_general_ci), so a 4-byte char (emoji, some CJK)
                // throws `Incorrect string value` on INSERT even when the table is utf8mb4.
                charset: this.config.charset || DIALECT_CONFIG.charset,
                // `ssl: false` == omitting it (plaintext/driver default); only truthy `ssl` is threaded.
                // mysql2 rejects `ssl: true`, so normalise it to `{}`.
                ...(ssl ? { ssl: ssl === true ? {} : ssl } : {}),
                ...(this.config.allowPublicKeyRetrieval !== undefined ? { allowPublicKeyRetrieval: this.config.allowPublicKeyRetrieval } : {}),
                ...(this.config.sshStream ? { stream: this.config.sshStream } : {})
            });
            return Promise.resolve();
        } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
        }
    }

    /**
     * Stable, ≤64-char key for MySQL's `GET_LOCK`/`RELEASE_LOCK` (per-table advisory lock).
     * `autosql_schema__` prefix + a long table name can exceed MySQL's 64-char lock-name limit, making
     * `GET_LOCK` fail obscurely — so a too-long key is deterministically hash-truncated (same table →
     * same key, so lock/release still match). NOTE: a truncated key differs from the raw form, so two
     * processes on different autosql versions would not mutually exclude on it (see decisions.md).
     */
    private static schemaLockKey(table: string): string {
        const prefix = "autosql_schema__"; // 16 chars
        const key = `${prefix}${table}`;
        // Measure/truncate by Unicode CODE POINTS (MySQL counts characters) on character boundaries so
        // truncation can't split a surrogate pair.
        // eslint-disable-next-line @typescript-eslint/no-misused-spread -- deliberate code-point count, not UTF-16 units.
        if ([...key].length <= 64) return key;
        const hash = crypto.createHash("md5").update(key).digest("hex").slice(0, 8);
        const budget = 64 - prefix.length - 1 - hash.length; // 39 code points
        // eslint-disable-next-line @typescript-eslint/no-misused-spread -- same code-point reasoning as above.
        const truncated = [...table].slice(0, budget).join("");
        return `${prefix}${truncated}_${hash}`;
    }

    public getMaxConnections(): number {
        // mysql2's promise wrapper keeps the pool config on the underlying `.pool` (not `.config`).
        // A structural type, not `Pool` itself: Pool's own type declares these as always-present,
        // but the original double fallback here shows the author wasn't sure `.pool` always is.
        const conn = this.connection as { pool?: { config?: { connectionLimit?: number } }; config?: { connectionLimit?: number } } | null;
        return conn?.pool?.config?.connectionLimit ?? conn?.config?.connectionLimit ?? 5;
    }

    protected getHeldSchemaLockCount(): number { return this.schemaLockConnections.size; }

    public async bulkLoadRows(table: string, columns: string[], rows: unknown[][]): Promise<QueryResult> {
        const start = new Date();
        if (!this.connection) await this.establishConnection();
        if (rows.length === 0) {
            return { start, end: new Date(), duration: 0, success: true, affectedRows: 0 };
        }
        const schema = this.getConfig().schema;
        const schemaPrefix = schema ? `${escapeIdentifier(schema, "mysql")}.` : "";
        const colList = columns.map(c => escapeIdentifier(c, "mysql")).join(", ");
        const body = serializeRowsToCopyText(rows);
        const client = await (this.connection as Pool).getConnection();
        try {
            // The stream body matches serializeRowsToCopyText: TAB fields, newline rows, `\` escape,
            // `\N` NULL. CHARACTER SET utf8mb4 so 4-byte characters load intact.
            const sql =
                `LOAD DATA LOCAL INFILE 'autosql-bulk' INTO TABLE ${schemaPrefix}${escapeIdentifier(table, "mysql")} ` +
                `CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' LINES TERMINATED BY '\\n' (${colList})`;
            // mysql2 streams the infile as Buffers (it calls Buffer.copy), so yield a Buffer.
            // `infileStreamFactory` is only declared on ConnectionOptions in mysql2's types, but the
            // driver also honors it as a per-query override (undocumented in QueryOptions' own type).
            const queryWithInfileStream: mysql2.QueryOptions & { infileStreamFactory: (path: string) => Readable } = {
                sql,
                infileStreamFactory: () => Readable.from([Buffer.from(body, "utf8")])
            };
            await client.query(queryWithInfileStream);
            const end = new Date();
            return { start, end, duration: end.getTime() - start.getTime(), success: true, affectedRows: rows.length };
        } finally {
            client.release();
        }
    }

    public async acquireSchemaLock(table: string, timeoutSeconds: number): Promise<void> {
        const lockKey = MySQLDatabase.schemaLockKey(table);
        if (!this.connection) await this.establishConnection();
        let client: PoolConnection | undefined;
        try {
            client = await (this.connection as Pool).getConnection();
            const [rows] = await client.query<RowDataPacket[]>('SELECT GET_LOCK(?, ?) AS acquired', [lockKey, timeoutSeconds]);
            const acquired: unknown = rows[0]?.acquired;
            if (!acquired) {
                // Don't release here — the catch below releases exactly once (map not set for this
                // table, so its guard fires); releasing here too would double-release on timeout.
                throw new SchemaLockTimeoutError(
                    `Could not acquire schema lock for table '${table}' within ${timeoutSeconds}s. ` +
                    `Another process may be modifying this table's schema. Increase schemaLockTimeout or retry later.`
                );
            }
            this.registerSchemaLockConnection(this.schemaLockConnections, table, client);
        } catch (error) {
            this.releaseSchemaLockConnectionOnError(this.schemaLockConnections, table, client);
            throw error;
        }
    }

    public async releaseSchemaLock(table: string): Promise<void> {
        const lockKey = MySQLDatabase.schemaLockKey(table);
        const client = this.schemaLockConnections.get(table);
        if (!client) return;
        // Drop the registration before awaiting so a concurrent acquire/release can't observe a
        // half-torn-down entry.
        this.schemaLockConnections.delete(table);
        try {
            await client.query('SELECT RELEASE_LOCK(?)', [lockKey]);
            client.release();
        } catch (error) {
            // RELEASE_LOCK failed: destroy the connection rather than return it to the pool still
            // holding the lock — MySQL releases session locks on connection close. Logged, not thrown.
            this.warn(`releaseSchemaLock: failed to release schema lock for '${table}'; destroying the connection so a lock-holding connection is not returned to the pool — ${error instanceof Error ? error.message : String(error)}`);
            try { client.destroy(); } catch { /* connection already broken */ }
        }
    }

    public getDialectConfig() {
        return DIALECT_CONFIG;
    }

    protected getPermanentErrors(): Promise<string[]> {
        return Promise.resolve(MYSQL_PERMANENT_ERRORS);
    }

    async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {

        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
    
        if (!isValidSingleQuery(query)) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
    
        if (!this.connection) {
            await this.establishConnection();
        }

        let client: PoolConnection | null = null;
        try {
            client = await (this.connection as Pool).getConnection();
    
            // PREPARE validates syntax without executing.
            await client.query(`PREPARE stmt FROM ?`, [query]);
            await client.query(`DEALLOCATE PREPARE stmt`);
    
            return { success: true };
        } catch (error) {
            if(client) await client.query("ROLLBACK;");
            this.error(`MySQL testQuery failed: ${error instanceof Error ? error.message : String(error)}`);
            throw error;
        } finally {
            if (client) client.release();
        }
    }

    protected async acquireConnection(): Promise<PoolConnection> {
        if (!this.connection) {
            await this.establishConnection();
        }
        return (this.connection as Pool).getConnection();
    }

    protected releaseConnection(client: PoolConnection): void {
        client.release();
    }

    protected destroyConnection(client: PoolConnection): void {
        // Discard rather than return to the pool (A24) — after a failed rollback the connection may be dirty.
        try { client.destroy(); } catch { /* already broken */ }
    }

    protected async executeQuery(queryOrParams: QueryInput, client?: PoolConnection): Promise<{ rows: DataRow[]; affectedRows: number }> {
        if (!this.connection) {
            await this.establishConnection();
        }

        const pinned = !!client;
        let conn: PoolConnection | null = client ?? null;
        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
        const params = typeof queryOrParams === "string" ? [] : queryOrParams.params || [];

        try {
            if (!conn) conn = await (this.connection as Pool).getConnection();
            const [rowsOrResult, maybeHeader] = await conn.query(query, params) as [RowDataPacket[] | ResultSetHeader, ResultSetHeader | FieldPacket[] | undefined];

            const rows = Array.isArray(rowsOrResult) ? rowsOrResult : [];
            let affectedRows = 0;

            // For INSERT/UPDATE/DELETE, mysql2 returns a ResultSetHeader as rowsOrResult (not an array).
            // For SELECT, rowsOrResult is the rows array and maybeHeader is FieldPacket[].
            if (!Array.isArray(rowsOrResult) && 'affectedRows' in rowsOrResult) {
                affectedRows = rowsOrResult.affectedRows;
            } else if (maybeHeader && !Array.isArray(maybeHeader) && 'affectedRows' in maybeHeader) {
                affectedRows = maybeHeader.affectedRows;
            } else if (rows.length > 0) {
                affectedRows = rows.length;
            }

            return { rows, affectedRows };
        } catch (error) {
            // Standalone query: roll back its throwaway connection. Pinned (transaction) connection:
            // leave the ROLLBACK to runTransaction so the whole transaction aborts on this connection.
            if (!pinned && conn) { try { await conn.query("ROLLBACK;"); } catch { /* autocommit: nothing to roll back */ } }
            throw error;
        } finally {
            if (!pinned && conn) conn.release();
        }
    }

    // MySQL commits implicitly before and after every DDL statement, so START/COMMIT around an all-DDL
    // group never made it atomic; it only cost two round trips.
    protected canAutocommit(queries: QueryWithParams[]): boolean {
        return super.canAutocommit(queries)
            || (queries.length > 0 && queries.every(q => /^\s*(create|alter|drop|truncate|rename)\b/i.test(q.query) && isValidSingleQuery(q.query)));
    }

    public async runTransaction(queriesOrStrings: QueryInput[]): Promise<QueryResult> {
        const folded = foldCreateIndexes(queriesOrStrings);
        if (folded === null) return super.runTransaction(queriesOrStrings);
        const result = await super.runTransaction(folded);
        // One bad index fails the whole ALTER. Replaying the original list (its CREATE TABLE is IF NOT
        // EXISTS) leaves exactly the indexes and error that statement-by-statement execution would.
        return result.success ? result : super.runTransaction(queriesOrStrings);
    }

    getCreateSchemaQuery(schemaName: string): QueryInput {
        return { query: `CREATE SCHEMA IF NOT EXISTS ${escapeIdentifier(schemaName, "mysql")};` };
    }

    getCheckSchemaQuery(schemaName: string | string[]): QueryInput {
        if (Array.isArray(schemaName)) {
            return { query: `SELECT ${schemaName
                .map(
                    (db) =>
                        `(CASE WHEN EXISTS (SELECT NULL FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ${escapeLiteral(db, "mysql")}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(db, "mysql")}`
                )
                .join(", ")};`};
        }
        return { query: `SELECT (CASE WHEN EXISTS (SELECT NULL FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ${escapeLiteral(schemaName, "mysql")}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(schemaName, "mysql")};`};
    }

    getCreateTableQuery(table: string, headers: MetadataHeader): QueryInput[] {
        return MySQLTableQueryBuilder.getCreateTableQuery(table, headers, this.getConfig());
    }

    async getAlterTableQuery(table: string, alterTableChangesOrOldHeaders: AlterTableChanges | MetadataHeader, newHeaders?: MetadataHeader): Promise<QueryInput[]> {
        let alterTableChanges: AlterTableChanges;
        let updatedMetaData: MetadataHeader
        // Staging temp tables are throwaway CREATE TABLE AS SELECT intermediaries (columns only, no
        // keys). Reconciling a PK would emit DROP/ADD PRIMARY KEY against a keyless table, which
        // errors — so skip PK reconciliation for them (keyed off the staging-name prefix).
        const stagingPrefix = this.getConfig().stagingPrefix ?? "temp_staging__";
        const isStagingTable = table.startsWith(stagingPrefix);
        const alterPrimaryKey = (this.config.updatePrimaryKey ?? false) && !isStagingTable;
        if (isMetadataHeader(alterTableChangesOrOldHeaders)) {
            if (!newHeaders) {
                throw new Error("Missing new headers for ALTER TABLE query");
            }
            ({ changes: alterTableChanges, updatedMetaData }  = compareMetaData(alterTableChangesOrOldHeaders, newHeaders, this.getDialectConfig(), this.config.logger));
            // Only cache the widened `primary` flag when the ALTER below actually runs — otherwise a
            // blocked (updatePrimaryKey: false) change would get flagged primary in memory while the
            // live table still has the old key, and the next INSERT's ON CONFLICT would target a
            // constraint that doesn't exist.
            if (alterPrimaryKey) applyPendingPrimaryKeyFlags(updatedMetaData, alterTableChanges.primaryKeyChanges);
            this.updateTableMetadata(table, updatedMetaData, "metaData")
        } else {
            alterTableChanges = alterTableChangesOrOldHeaders;
        }
        const queries: QueryInput[] = [];
        const schema = this.getConfig().schema;
        const schemaPrefix = schema ? `${escapeIdentifier(schema, "mysql")}.` : "";

        // R9: surface schema changes that are computed but blocked by the safe-default flags.
        if (!isStagingTable) this.warnBlockedSchemaChanges(table, alterTableChanges);

        // `primaryKeyExistedBefore` guards widening a genuinely keyless table: MySQL's `DROP PRIMARY
        // KEY` has no `IF EXISTS` (unlike Postgres' `DROP CONSTRAINT IF EXISTS` and SQL Server's
        // dynamic lookup) and errors outright against a table with no key at all.
        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey && alterTableChanges.primaryKeyExistedBefore !== false) {
            queries.push(this.getDropPrimaryKeyQuery(table));
        }

        // Only drop the unique when the caller opted in (A10); off (default) keeps it and the load
        // fails loud / diverts on the collision. warnBlockedSchemaChanges emits the warning.
        if (alterTableChanges.noLongerUnique.length > 0 && this.getConfig().dropUniqueConstraints) {
            const uniqueIndexesResult = await this.runQuery(this.getUniqueIndexesQuery(table));

            if (!uniqueIndexesResult.success || !uniqueIndexesResult.results) {
                throw new Error(`Failed to fetch unique indexes for table ${table}: ${uniqueIndexesResult.error ?? "unknown error"}`);
            }
        
            const uniqueIndexes = uniqueIndexesResult.results
                .map(row => normalizeResultKeys(row))
                .filter(row => row.columns);
        
            const indexesToDrop = uniqueIndexes
                .filter(({ columns }) => (columns as string).split(", ").some((col: string) => alterTableChanges.noLongerUnique.includes(col)))
                .map(({ index_name }) => `DROP INDEX ${escapeIdentifier(index_name as string, "mysql")}`);
        
            if (indexesToDrop.length > 0) {
                queries.push({
                    query: `ALTER TABLE ${schemaPrefix}${escapeIdentifier(table, "mysql")} ${indexesToDrop.join(", ")};`,
                    params: []
                });
            }
        }
        
        const alterQueries = MySQLTableQueryBuilder.getAlterTableQuery(table, alterTableChanges, this.getConfig().schema, this.getConfig());
        queries.push(...alterQueries);
        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey) {
            queries.push(this.getAddPrimaryKeyQuery(table, alterTableChanges.primaryKeyChanges));
        }
        return queries;
    }

    /**
     * R8: detect text columns whose charset differs from the target (`charset`, default utf8mb4) and,
     * if any, return one `CONVERT TO CHARACTER SET` statement. Numeric/date columns have a NULL
     * `CHARACTER_SET_NAME` and are ignored. Convergent: once all text columns match, returns `[]`.
     */
    public async getCharsetUpgradeQueries(table: string): Promise<QueryInput[]> {
        const targetCharset = this.config.charset || DIALECT_CONFIG.charset;
        const targetCollate = this.config.collate || DIALECT_CONFIG.collate;
        // charset/collate are config-derived identifiers, not row data — validate before
        // interpolating (they can't be parameter-bound in a CONVERT clause).
        const idOk = /^[A-Za-z0-9_]+$/;
        if (!idOk.test(targetCharset) || !idOk.test(targetCollate)) {
            throw new Error(`Invalid charset/collate for upgrade: ${JSON.stringify({ targetCharset, targetCollate })}`);
        }
        const schema = this.getConfig().schema;
        const detect: QueryInput = {
            query:
                `SELECT COUNT(*) AS c FROM information_schema.COLUMNS ` +
                `WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ` +
                `AND CHARACTER_SET_NAME IS NOT NULL AND CHARACTER_SET_NAME <> ?`,
            params: [schema, table, targetCharset],
        };
        const res = await this.runQuery(detect);
        const count = Number(Object.values(res.results?.[0] ?? { c: 0 })[0] ?? 0);
        if (!count) return [];
        const schemaPrefix = schema ? `${escapeIdentifier(schema, "mysql")}.` : "";
        return [{
            query: `ALTER TABLE ${schemaPrefix}${escapeIdentifier(table, "mysql")} CONVERT TO CHARACTER SET ${targetCharset} COLLATE ${targetCollate};`,
            params: [],
        }];
    }

    getDropTableQuery(table: string): QueryInput {
        return MySQLTableQueryBuilder.getDropTableQuery(table, this.getConfig().schema);
    }

    getTableExistsQuery(schema: string, table: string): QueryInput {
        return MySQLTableQueryBuilder.getTableExistsQuery(schema, table);
    }

    getTableMetaDataQuery(schema: string, table: string): QueryInput {
        return MySQLTableQueryBuilder.getTableMetaDataQuery(schema, table);
    }

    getPrimaryKeysQuery(table: string): QueryInput {
        return MySQLIndexQueryBuilder.getPrimaryKeysQuery(table, this.getConfig().schema);
    }

    getForeignKeyConstraintsQuery(table: string): QueryInput {
        return MySQLIndexQueryBuilder.getForeignKeyConstraintsQuery(table, this.getConfig().schema);
    }

    getViewDependenciesQuery(table: string): QueryInput {
        return MySQLIndexQueryBuilder.getViewDependenciesQuery(table, this.getConfig().schema);
    }

    getDropPrimaryKeyQuery(table: string): QueryInput {
        return MySQLIndexQueryBuilder.getDropPrimaryKeyQuery(table, this.getConfig().schema);
    }

    getDropUniqueConstraintQuery(table: string, indexName: string): QueryInput {
        return MySQLIndexQueryBuilder.getDropUniqueConstraintQuery(table, indexName, this.getConfig().schema);
    }

    getAddPrimaryKeyQuery(table: string, primaryKeys: string[]): QueryInput {
        return MySQLIndexQueryBuilder.getAddPrimaryKeyQuery(table, primaryKeys, this.getConfig().schema);
    }

    getUniqueIndexesQuery(table: string, column_name?: string): QueryInput {
        return MySQLIndexQueryBuilder.getUniqueIndexesQuery(table, column_name, this.getConfig().schema);
    }

    getSplitTablesQuery(table: string): QueryInput {
        return MySQLTableQueryBuilder.getSplitTablesQuery(table, this.getConfig().schema);
    }

    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, insertInput?: "UPDATE"|"INSERT"): QueryInput {
        return MySQLInsertQueryBuilder.getInsertStatementQuery(tableOrInput, data, metaData, this.getConfig(), insertInput)
    }

    getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, insertInput?: "UPDATE"|"INSERT", pkFilter?: DataRow): QueryInput {
        return MySQLInsertQueryBuilder.getInsertFromStagingQuery(tableOrInput, metaData, this.getConfig(), insertInput, pkFilter)
    }

    getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, pkFilter?: DataRow): QueryInput {
        return MySQLInsertQueryBuilder.getInsertChangedRowsToHistoryQuery(tableOrInput, metaData, this.getConfig(), pkFilter)
    }

    getCreateTempTableQuery(table: string, stagingPrefix?: string): QueryInput {
        return MySQLTableQueryBuilder.getCreateTempTableQuery(table, this.getConfig().schema, stagingPrefix)
    }

    getConstraintConflictQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, stagingPrefix?: string): QueryInput {
        return MySQLIndexQueryBuilder.generateConstraintConflictBreakdownQuery(table, structure, this.getConfig().schema, stagingPrefix)
    }
}