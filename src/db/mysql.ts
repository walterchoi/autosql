import crypto from "crypto";
import { Readable } from "stream";
import type { ResultSetHeader, FieldPacket, PoolConnection, Pool, RowDataPacket } from "mysql2/promise";
import type * as mysql2 from "mysql2/promise";
import { Database, driverErrorCode, errorWithCode } from "./database";
import type { KeyComparisons } from "./database";
import { explainRefusedUpsert } from "./queryBuilders/mysql/upsertTail";
import { MYSQL_PERMANENT_ERRORS } from './permanentErrors/mysql';
import type { QueryInput, QueryWithParams, DatabaseConfig, AlterTableChanges, MetadataHeader, InsertInput, QueryResult, DataRow } from "../config/types";
import { isMetadataHeader } from "../helpers/utilities";
import { serializeRowsToCopyText } from "../helpers/bulkLoad";
import { MYSQL_CONFIG } from "./config/mysqlConfig";
import { isValidSingleQuery } from './utils/validateQuery';
import { assertSafeTypeToken, escapeIdentifier, escapeLiteral } from './utils/escape';
import { compareMetaData, applyPendingPrimaryKeyFlags } from '../helpers/metadata';
import { MySQLTableQueryBuilder } from "./queryBuilders/mysql/tableBuilder";
import { MySQLIndexQueryBuilder } from "./queryBuilders/mysql/indexBuilder";
import { columnsToRelax } from "./queryBuilders/shared/insertBuilderShared";
import { MySQLInsertQueryBuilder } from "./queryBuilders/mysql/insertBuilder";
import { AutoSQLHandler } from "./autosql";
import { SchemaLockTimeoutError } from "../errors";
const DIALECT_CONFIG = MYSQL_CONFIG

const CREATE_INDEX = /^CREATE INDEX (`(?:[^`]|``)+`) ON ((?:`(?:[^`]|``)+`\.)?`(?:[^`]|``)+`) (\(`(?:[^`]|``)+`\));$/;

/** Each MySQL DDL statement is its own durable commit, so N `CREATE INDEX` are folded into one ALTER.
 * Null when the list is any other shape. */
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
        // Wrapped so a synchronous throw rejects like every other dialect's implementation.
        try {
            let mysql: typeof mysql2;
            try {
                // Lazy require: a static import would force every consumer to install all three optional drivers.
                // eslint-disable-next-line @typescript-eslint/no-require-imports
                mysql = require("mysql2/promise") as typeof mysql2;
            } catch {
                throw new Error("Missing required dependency 'mysql2'. Please install it to use MySQLDatabase.");
            }
            const ssl = this.config.ssl;
            this.warnInsecureTlsAndTunnelConflict(ssl);
            this.connection = mysql.createPool({
                host: this.config.host,
                user: this.config.user,
                password: this.config.password,
                database: this.config.database || this.config.schema,
                port: this.config.port || 3306,
                connectionLimit: this.config.connectionLimit || 5,
                ...(this.config.connectTimeoutMs !== undefined ? { connectTimeout: this.config.connectTimeoutMs } : {}),
                // Without this mysql2 rounds BIGINT/DECIMAL past 2^53-1, corrupting large ids and making distinct ones collide.
                // Values beyond the safe range come back as exact strings, matching pg and mssql.
                supportBigNumbers: true,
                // mysql2 can default to 3-byte utf8, which rejects emoji on INSERT even when the table is utf8mb4.
                charset: this.config.charset || DIALECT_CONFIG.charset,
                // mysql2 rejects `ssl: true`; `{}` enables TLS with default verification.
                ...(ssl ? { ssl: ssl === true ? {} : ssl } : {}),
                ...(this.config.allowPublicKeyRetrieval !== undefined ? { allowPublicKeyRetrieval: this.config.allowPublicKeyRetrieval } : {}),
                ...(this.config.sshStream ? { stream: this.config.sshStream } : {})
            });
            return Promise.resolve();
        } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
        }
    }

    /** MySQL caps lock names at 64 characters, so longer keys are hash-truncated deterministically.
     * Changing this scheme stops processes on different autosql versions from excluding each other. */
    private static schemaLockKey(table: string): string {
        const prefix = "autosql_schema__";
        const key = `${prefix}${table}`;
        // MySQL counts characters, so measure code points; this also avoids splitting a surrogate pair.
        // eslint-disable-next-line @typescript-eslint/no-misused-spread -- deliberate code-point count.
        if ([...key].length <= 64) return key;
        const hash = crypto.createHash("md5").update(key).digest("hex").slice(0, 8);
        const budget = 64 - prefix.length - 1 - hash.length;
        // eslint-disable-next-line @typescript-eslint/no-misused-spread -- deliberate code-point count.
        const truncated = [...table].slice(0, budget).join("");
        return `${prefix}${truncated}_${hash}`;
    }

    private async checkout(): Promise<PoolConnection> {
        try {
            return await (this.connection as Pool).getConnection();
        } catch (error) {
            throw this.connectError(error, driverErrorCode(error) === "ETIMEDOUT");
        }
    }

    public getMaxConnections(): number {
        // mysql2's promise wrapper keeps the pool config on the underlying `.pool`, not on `.config`.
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
        const client = await this.checkout();
        try {
            // Must match serializeRowsToCopyText's format; utf8mb4 so 4-byte characters load intact.
            const sql =
                `LOAD DATA LOCAL INFILE 'autosql-bulk' INTO TABLE ${schemaPrefix}${escapeIdentifier(table, "mysql")} ` +
                `CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' LINES TERMINATED BY '\\n' (${colList})`;
            // mysql2 calls Buffer.copy on the infile stream, so it must yield Buffers.
            // It honors `infileStreamFactory` per query, though its types only declare it on ConnectionOptions.
            const queryWithInfileStream: mysql2.QueryOptions & { infileStreamFactory: (path: string) => Readable } = {
                sql,
                infileStreamFactory: () => Readable.from([Buffer.from(body, "utf8")])
            };
            // LOCAL turns conversion errors into warnings and stores a changed value, so undo and let the caller
            // fall back to INSERT, which accepts or rejects the rows properly.
            await client.query("START TRANSACTION");
            try {
                const [result] = await client.query<ResultSetHeader>(queryWithInfileStream);
                if (result.warningStatus > 0) {
                    const [warnings] = await client.query<RowDataPacket[]>("SHOW WARNINGS");
                    const changed = warnings.find(w => w.Level !== "Note");
                    // The server lists at most max_error_count warnings; an unlisted one may be a changed value.
                    if (changed || warnings.length < result.warningStatus) {
                        throw new Error(`LOAD DATA would change values: ${String(changed?.Message ?? "too many warnings to list")}`);
                    }
                }
                await client.query("COMMIT");
            } catch (error) {
                await client.query("ROLLBACK");
                throw error;
            }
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
            client = await this.checkout();
            const [rows] = await client.query<RowDataPacket[]>('SELECT GET_LOCK(?, ?) AS acquired', [lockKey, timeoutSeconds]);
            const acquired: unknown = rows[0]?.acquired;
            if (!acquired) {
                // The catch below releases it; releasing here too would double-release on timeout.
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
        // Unregister before awaiting so a concurrent acquire/release can't see a half-torn-down entry.
        this.schemaLockConnections.delete(table);
        try {
            await client.query('SELECT RELEASE_LOCK(?)', [lockKey]);
            client.release();
        } catch (error) {
            // Destroy, don't pool, a connection still holding the lock: MySQL frees session locks on close.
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

    public async getKeyComparisons(table: string, keys: string[]): Promise<KeyComparisons> {
        const found = await this.runQuery(MySQLTableQueryBuilder.getColumnDefinitionsQuery(this.getConfig().schema ?? this.getConfig().database ?? "", table));
        const text = (found.results ?? []).filter(column => keys.includes(String(column.name)) && column.charset);
        return Object.fromEntries(text.map(column => [String(column.name), (expression: string) =>
            `CONVERT(${expression} USING ${assertSafeTypeToken(String(column.charset))}) COLLATE ${assertSafeTypeToken(String(column.collation))}`]));
    }

    protected isServerRefusal(error: unknown): boolean {
        // Only server errors carry a sqlState. These four end the session, possibly after the commit went through.
        const { sqlState, code } = error as { sqlState?: unknown; code?: string };
        return typeof sqlState === "string"
            && !["ER_SERVER_SHUTDOWN", "ER_QUERY_INTERRUPTED", "ER_CONNECTION_KILLED", "ER_CLIENT_INTERACTION_TIMEOUT"].includes(code ?? "");
    }

    async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {

        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
    
        if (!isValidSingleQuery(query, "mysql")) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
    
        if (!this.connection) {
            await this.establishConnection();
        }

        let client: PoolConnection | null = null;
        try {
            client = await this.checkout();
    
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
        return this.checkout();
    }

    protected releaseConnection(client: PoolConnection): void {
        client.release();
    }

    protected interrupt(client: PoolConnection): void { this.cancelStatement(`KILL QUERY ${client.threadId}`); }

    protected destroyConnection(client: PoolConnection): void {
        // Never return it to the pool: after a failed rollback the connection may be dirty (A24).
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
            if (!conn) conn = await this.checkout();
            const [rowsOrResult, maybeHeader] = await conn.query(query, params) as [RowDataPacket[] | ResultSetHeader, ResultSetHeader | FieldPacket[] | undefined];

            const rows = Array.isArray(rowsOrResult) ? rowsOrResult : [];
            let affectedRows = 0;

            // mysql2 returns a ResultSetHeader instead of a rows array for INSERT/UPDATE/DELETE.
            if (!Array.isArray(rowsOrResult) && 'affectedRows' in rowsOrResult) {
                affectedRows = rowsOrResult.affectedRows;
            } else if (maybeHeader && !Array.isArray(maybeHeader) && 'affectedRows' in maybeHeader) {
                affectedRows = maybeHeader.affectedRows;
            } else if (rows.length > 0) {
                affectedRows = rows.length;
            }

            return { rows, affectedRows };
        } catch (error) {
            // A pinned connection leaves its ROLLBACK to runTransaction, so the whole transaction aborts.
            if (!pinned && conn) { try { await conn.query("ROLLBACK;"); } catch { /* autocommit: nothing to roll back */ } }
            throw explainRefusedUpsert(error, query) ?? error;
        } finally {
            if (!pinned && conn) conn.release();
        }
    }

    // MySQL commits implicitly around every DDL statement, so a transaction only costs two round trips.
    protected canAutocommit(queries: QueryWithParams[]): boolean {
        return super.canAutocommit(queries)
            || (queries.length > 0 && queries.every(q => /^\s*(create|alter|drop|truncate|rename)\b/i.test(q.query) && isValidSingleQuery(q.query, "mysql")));
    }

    public async runTransaction(queriesOrStrings: QueryInput[]): Promise<QueryResult> {
        const folded = foldCreateIndexes(queriesOrStrings);
        if (folded === null) return super.runTransaction(queriesOrStrings);
        const result = await super.runTransaction(folded);
        // One bad index fails the whole ALTER. Replaying the original list (its CREATE is IF NOT EXISTS) leaves the
        // same indexes and error as running statement by statement.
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
        // Staging tables are cloned without keys, so DROP/ADD PRIMARY KEY against one would fail.
        const stagingPrefix = this.getConfig().stagingPrefix ?? "temp_staging__";
        const isStagingTable = table.startsWith(stagingPrefix);
        const alterPrimaryKey = (this.config.updatePrimaryKey ?? false) && !isStagingTable;
        if (isMetadataHeader(alterTableChangesOrOldHeaders)) {
            if (!newHeaders) {
                throw new Error("Missing new headers for ALTER TABLE query");
            }
            ({ changes: alterTableChanges, updatedMetaData }  = compareMetaData(alterTableChangesOrOldHeaders, newHeaders, this.getDialectConfig(), this.config.logger));
            // Only when the ALTER below runs: a blocked key change flagged primary in memory would make the next upsert
            // target a constraint the live table doesn't have.
            if (alterPrimaryKey) applyPendingPrimaryKeyFlags(updatedMetaData, alterTableChanges.primaryKeyChanges);
            this.updateTableMetadata(table, updatedMetaData, "metaData")
        } else {
            alterTableChanges = alterTableChangesOrOldHeaders;
        }
        const queries: QueryInput[] = [];

        if (!isStagingTable) this.warnBlockedSchemaChanges(table, alterTableChanges);

        // Off by default (A10): the constraint stays and the load fails loud or diverts on the collision.
        if (alterTableChanges.noLongerUnique.length > 0 && this.getConfig().dropUniqueConstraints) {
            queries.push(...await this.getDropDuplicatedUniquesQueries(table, alterTableChanges.noLongerUnique));
        }
        
        const alterQueries = MySQLTableQueryBuilder.getAlterTableQuery(table, alterTableChanges, this.getConfig().schema, this.getConfig());
        queries.push(...alterQueries);

        const relaxed = columnsToRelax(alterTableChanges, this.getConfig());
        if (relaxed.length > 0) {
            const found = await this.runQuery(MySQLTableQueryBuilder.getColumnDefinitionsQuery(this.getConfig().schema ?? this.getConfig().database ?? "", table));
            if (!found.success) throw errorWithCode(`Failed to read column definitions of ${table}: ${found.error ?? "unknown error"}`, found.errorCode);
            // A generated column is never supplied, so a load without it isn't missing anything.
            const definitions = (found.results ?? []).filter(d => relaxed.includes(String(d.name)) && !/(VIRTUAL|STORED) GENERATED/i.test(String(d.extra)));
            if (definitions.length > 0) queries.push(MySQLTableQueryBuilder.getDropNotNullQuery(table, definitions, this.getConfig().schema));
        }
        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey) {
            const add = this.getAddPrimaryKeyQuery(table, alterTableChanges.primaryKeyChanges) as QueryWithParams;
            // One statement, because MySQL can't roll back DDL: a refused new key would leave the table without any.
            // `DROP PRIMARY KEY` has no `IF EXISTS` and errors on a table with no key.
            queries.push(alterTableChanges.primaryKeyExistedBefore === false ? add : { ...add, query: add.query.replace(" ADD PRIMARY KEY ", " DROP PRIMARY KEY, ADD PRIMARY KEY ") });
        }
        return queries;
    }

    /** Returns `[]` once every text column matches `charset` (default utf8mb4) (R8). */
    public async getCharsetUpgradeQueries(table: string): Promise<QueryInput[]> {
        const targetCharset = this.config.charset || DIALECT_CONFIG.charset;
        const targetCollate = this.config.collate || DIALECT_CONFIG.collate;
        // These can't be parameter-bound in a CONVERT clause, so validate before interpolating.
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