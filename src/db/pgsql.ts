import crypto from "crypto";
import type { Pool, PoolClient, QueryResult as PgResult, Submittable } from "pg";
import type * as pg from "pg";
import { Database, driverErrorCode, isPlainTextBatch } from "./database";
import type { ArrayInsertBuilder } from "./database";
import { PGSQL_PERMANENT_ERRORS } from './permanentErrors/pgsql';
import type { QueryInput, QueryWithParams, DatabaseConfig, AlterTableChanges, MetadataHeader, InsertInput, QueryResult, DataRow } from "../config/types";
import { PGSQL_CONFIG } from "./config/pgsqlConfig";
import { isValidSingleQuery } from './utils/validateQuery';
import { escapeIdentifier, escapeLiteral } from './utils/escape';
import { compareMetaData, applyPendingPrimaryKeyFlags } from '../helpers/metadata';
import { PostgresTableQueryBuilder } from "./queryBuilders/pgsql/tableBuilder";
import { PostgresIndexQueryBuilder } from "./queryBuilders/pgsql/indexBuilder";
import { PostgresInsertQueryBuilder } from "./queryBuilders/pgsql/insertBuilder";
import { AutoSQLHandler } from "./autosql";
import { isMetadataHeader } from "../helpers/utilities";
import { serializeRowsToCopyText } from "../helpers/bulkLoad";
import { SchemaLockTimeoutError } from "../errors";
const DIALECT_CONFIG = PGSQL_CONFIG

const ARRAY_INSERT_MIN_ROWS = 300;

export class PostgresDatabase extends Database {
    private schemaLockConnections: Map<string, PoolClient> = new Map();

    constructor(config: DatabaseConfig) {
        super(config);
        this.autoSQLHandler = new AutoSQLHandler(this);
    }

    establishDatabaseConnection(): Promise<void> {
        // Wrapped so a synchronous throw rejects like every other dialect's implementation.
        try {
            // eslint-disable-next-line @typescript-eslint/naming-convention -- a module/class reference, not data
            let Pg: typeof pg;
            try {
                // Lazy require: a static import would force every consumer to install all three optional drivers.
                // eslint-disable-next-line @typescript-eslint/no-require-imports
                Pg = require("pg") as typeof pg;
            } catch {
                throw new Error("Missing required dependency 'pg'. Please install it to use PgDatabase.");
            }

            const ssl = this.config.ssl;
            this.warnInsecureTlsAndTunnelConflict(ssl);
            const sshStream = this.config.sshStream;
            const connectionTimeoutMillis = this.config.connectTimeoutMs;
            // On the pool, the same setting would also fail a load that is only waiting for a free connection.
            // pg-pool makes `password` non-enumerable, so a spread alone would lose it.
            const timedClient = connectionTimeoutMillis === undefined ? {} : {
                Client: class extends Pg.Client {
                    constructor(options: pg.ClientConfig = {}) { super({ ...options, password: options.password, connectionTimeoutMillis }); }
                }
            };
            const pool = new Pg.Pool({
                host: this.config.host,
                user: this.config.user,
                password: this.config.password,
                database: this.config.database,
                port: this.config.port || 5432,
                max: this.config.connectionLimit || 5,
                // The client default follows the locale (e.g. WIN1252 on Windows), which would mangle multibyte text.
                client_encoding: this.config.encoding || DIALECT_CONFIG.encoding || "UTF8",
                // `ssl: false` means the same as omitting it: plaintext.
                ...(ssl ? { ssl } : {}),
                stream: sshStream ? () => sshStream : undefined,
                ...timedClient
            });
            pool.on("error", this.ignoreLostConnection);
            // The pool listens only while a client is idle. For one in use, the next query reports the loss.
            pool.on("connect", client => { client.on("error", () => undefined); });
            this.connection = pool;
            return Promise.resolve();
        } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
        }
    }

    private async checkout(): Promise<PoolClient> {
        try {
            return await (this.connection as Pool).connect();
        } catch (error) {
            throw this.connectError(error, driverErrorCode(error) === "ETIMEDOUT" || (error instanceof Error && error.message === "timeout expired"));
        }
    }

    public getMaxConnections(): number {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- null before establishConnection() runs
        return (this.connection as Pool)?.options?.max ?? 5;
    }

    protected getHeldSchemaLockCount(): number { return this.schemaLockConnections.size; }

    public async bulkLoadRows(table: string, columns: string[], rows: unknown[][]): Promise<QueryResult> {
        const start = new Date();
        if (!this.connection) await this.establishConnection();
        if (rows.length === 0) {
            return { start, end: new Date(), duration: 0, success: true, affectedRows: 0 };
        }
        let copyFrom: (sql: string) => Submittable & NodeJS.WritableStream;
        try {
            // Lazy require: pg-copy-streams is an optional peer dependency, only needed for bulk loads.
            // eslint-disable-next-line @typescript-eslint/no-require-imports
            copyFrom = (require("pg-copy-streams") as { from: typeof copyFrom }).from;
        } catch {
            throw new Error("Missing optional dependency 'pg-copy-streams' (required for bulkLoad on PostgreSQL).");
        }
        const schema = this.getConfig().schema;
        const schemaPrefix = schema ? `${escapeIdentifier(schema, "pgsql")}.` : "";
        const colList = columns.map(c => escapeIdentifier(c, "pgsql")).join(", ");
        // COPY needs one client for the whole stream.
        const client = await this.checkout();
        try {
            const stream: NodeJS.WritableStream = client.query(
                copyFrom(`COPY ${schemaPrefix}${escapeIdentifier(table, "pgsql")} (${colList}) FROM STDIN`)
            );
            await new Promise<void>((resolve, reject) => {
                stream.on("error", reject);
                stream.on("finish", () => { resolve(); });
                stream.write(serializeRowsToCopyText(rows));
                stream.end();
            });
            const end = new Date();
            return { start, end, duration: end.getTime() - start.getTime(), success: true, affectedRows: rows.length };
        } finally {
            client.release();
        }
    }

    /** Two int4 keys from sha256: a single 32-bit hash made distinct tables collide on one advisory lock. */
    private getLockKey(table: string): [number, number] {
        const h = crypto.createHash("sha256").update(`autosql_schema__${table}`).digest();
        return [h.readInt32BE(0), h.readInt32BE(4)];
    }

    public async acquireSchemaLock(table: string, timeoutSeconds: number): Promise<void> {
        const [lockKey1, lockKey2] = this.getLockKey(table);
        if (!this.connection) await this.establishConnection();
        let client: PoolClient | undefined;
        try {
            client = await this.checkout();
            const deadline = Date.now() + timeoutSeconds * 1000;
            let acquired = false;
            while (Date.now() < deadline) {
                const result = await client.query<{ acquired: unknown }>('SELECT pg_try_advisory_lock($1, $2) AS acquired', [lockKey1, lockKey2]);
                if (result.rows[0]?.acquired === true) {
                    acquired = true;
                    break;
                }
                await new Promise(r => setTimeout(r, 500));
            }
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
        const [lockKey1, lockKey2] = this.getLockKey(table);
        const client = this.schemaLockConnections.get(table);
        if (!client) return;
        // Unregister before awaiting so a concurrent acquire/release can't see a half-torn-down entry.
        this.schemaLockConnections.delete(table);
        try {
            await client.query('SELECT pg_advisory_unlock($1, $2)', [lockKey1, lockKey2]);
            client.release();
        } catch (error) {
            // Destroy, don't pool, a client still holding the lock: Postgres frees session locks on session end.
            this.warn(`releaseSchemaLock: failed to release schema lock for '${table}'; destroying the connection so a lock-holding connection is not returned to the pool — ${error instanceof Error ? error.message : String(error)}`);
            try { client.release(true); } catch { /* connection already broken */ }
        }
    }

    public getDialectConfig() {
        return DIALECT_CONFIG;
    }

    protected getPermanentErrors(): Promise<string[]> {
        return Promise.resolve(PGSQL_PERMANENT_ERRORS)
    }

    protected isServerRefusal(error: unknown): boolean {
        // Only server errors carry a severity. 08, 57P and 40003 end the session, possibly after the commit went through.
        const { severity, code } = error as { severity?: unknown; code?: string };
        return typeof severity === "string" && !/^(08|57P|40003)/.test(code ?? "");
    }

    async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {
        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
    
        if (!isValidSingleQuery(query, "pgsql")) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
    
        if (!this.connection) {
            await this.establishConnection();
        }
    
        let client: PoolClient | null = null;
        try {
            client = await this.checkout();
    
            if (
                query.trim().toLowerCase().startsWith("select") ||
                query.trim().toLowerCase().startsWith("insert") ||
                query.trim().toLowerCase().startsWith("update") ||
                query.trim().toLowerCase().startsWith("delete")
            ) {
                await client.query(`PREPARE validate_stmt AS ${query}`);
                await client.query(`DEALLOCATE validate_stmt`);
            } else {
                // DDL can't be PREPAREd, so run it in a transaction and roll back.
                await client.query("BEGIN;");
                await client.query(query);
                await client.query("ROLLBACK;");
            }
    
            return { success: true };
        } catch (error) {
            if(client) await client.query("ROLLBACK;");
            this.error(`PostgreSQL testQuery failed: ${error instanceof Error ? error.message : String(error)}`);
            throw error;
        } finally {
            if (client) client.release();
        }
    }    

    protected async acquireConnection(): Promise<PoolClient> {
        if (!this.connection) {
            await this.establishConnection();
        }
        return this.checkout();
    }

    protected releaseConnection(client: PoolClient): void {
        client.release();
    }

    protected interrupt(client: PoolClient): void {
        this.cancelStatement(`SELECT pg_cancel_backend(${(client as unknown as { processID: number }).processID})`);
    }

    protected destroyConnection(client: PoolClient): void {
        // release(true) discards the client: a failed rollback leaves it in an aborted transaction (A24).
        try { client.release(true); } catch { /* already broken */ }
    }

    protected async executeQuery(queryOrParams: QueryInput, client?: PoolClient): Promise<{ rows: DataRow[]; affectedRows: number }> {
        if (!this.connection) {
            await this.establishConnection();
        }

        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
        const params = typeof queryOrParams === "string" ? [] : queryOrParams.params || [];

        const pinned = !!client;
        let conn: PoolClient | null = client ?? null;
        try {
            if (!conn) conn = await this.checkout();
            // Without parameters pg would use the simple protocol, which runs every statement in the text. In the extended one
            // the server itself refuses a second statement. A pinned caller may send several on purpose.
            const result = pinned || params.length > 0
                ? await conn.query<DataRow>(query, params)
                : await conn.query<DataRow>({ text: query, queryMode: "extended" } as pg.QueryConfig);

            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- multi-statement simple-protocol results can lack `.rows`
            const rows = result.rows || [];
            const affectedRows = result.rowCount ?? rows.length;

            return { rows, affectedRows };
        } catch (error) {
            // A pinned connection leaves its ROLLBACK to runTransaction, so the whole transaction aborts.
            if (!pinned && conn) { try { await conn.query("ROLLBACK;"); } catch { /* autocommit: nothing to roll back */ } }
            throw error;
        } finally {
            if (!pinned && conn) conn.release();
        }
    }

    public async getArrayInsertBuilder(table: string, columns: string[], rowCount: number): Promise<ArrayInsertBuilder | null> {
        // Costs a catalog lookup, so it only pays from a few statements up.
        if (rowCount < ARRAY_INSERT_MIN_ROWS) return null;
        const schema = this.getConfig().schema;
        const target = `${schema ? `${escapeIdentifier(schema, "pgsql")}.` : ""}${escapeIdentifier(table, "pgsql")}`;
        // Cast to the column's REAL type, as a VALUES placeholder would be; any other could round or reject differently.
        // Typmod -1 because format_type(bpchar, NULL) gives `character`, which as a cast means character(1).
        const result = await this.runQuery({
            query: `SELECT a.attname AS name, format_type(a.atttypid, -1) AS type FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped AND t.typtype IN ('b', 'e') AND t.typcategory <> 'A'`,
            params: [target],
        });
        const types = new Map((result.results ?? []).map(row => [String(row.name), String(row.type)]));
        if (!result.success || columns.some(column => !types.has(column))) return null;
        const query = `INSERT INTO ${target} (${columns.map(c => escapeIdentifier(c, "pgsql")).join(", ")}) `
            + `SELECT * FROM unnest(${columns.map((c, i) => `$${i + 1}::${types.get(c) ?? ""}[]`).join(", ")})`;
        return (rows) => isPlainTextBatch(rows) ? { query, params: columns.map((_, i) => rows.map(row => row[i])) } : null;
    }

    // The simple protocol takes several statements per message but no bound parameters.
    protected canScriptTransaction(queries: QueryWithParams[]): boolean {
        return queries.length > 0
            && queries.every(q => !q.params?.length && (q.uncounted || /^\s*(create|alter|drop|insert)\b/i.test(q.query)));
    }

    protected async executeTransactionScript(queries: QueryWithParams[], client: PoolClient): Promise<{ rows: DataRow[]; affectedRows: number; committed: boolean }> {
        // "\n;" so a statement ending in a line comment, or lacking its own semicolon, still terminates.
        const script = `START TRANSACTION;\n${queries.map(q => q.query).join("\n;\n")}\n;`;
        // Sent with its rows, a lost COMMIT couldn't be told from a lost INSERT, which is safe to retry (A15).
        // An all-DDL group runs once, so its COMMIT can travel with it.
        const writesRows = queries.some(q => /^\s*insert\b/i.test(q.query));
        const results = await client.query(writesRows ? script : `${script}\nCOMMIT;`) as unknown as PgResult<DataRow>[];
        let rows: DataRow[] = [];
        let affectedRows = 0;
        for (const [i, r] of results.entries()) {
            // The first result is START TRANSACTION's.
            if (i > 0 && queries[i - 1]?.uncounted) continue;
            if (r.rows.length) rows = rows.concat(r.rows);
            affectedRows += r.rowCount ?? r.rows.length;
        }
        return { rows, affectedRows, committed: !writesRows };
    }

    getCreateSchemaQuery(schemaName: string): QueryInput {
        return { query: `CREATE SCHEMA IF NOT EXISTS ${escapeIdentifier(schemaName, "pgsql")};`};
    }

    getCheckSchemaQuery(schemaName: string | string[]): QueryInput {
        if (Array.isArray(schemaName)) {
            return { query: `SELECT ${schemaName
                .map(
                    (db) =>
                        `(CASE WHEN EXISTS (SELECT NULL FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ${escapeLiteral(db, "pgsql")}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(db, "pgsql")}`
                )
                .join(", ")};`};
        }
        return { query: `SELECT (CASE WHEN EXISTS (SELECT NULL FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ${escapeLiteral(schemaName, "pgsql")}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(schemaName, "pgsql")};`};
    }

    getCreateTableQuery(table: string, headers: MetadataHeader): QueryInput[] {
            return PostgresTableQueryBuilder.getCreateTableQuery(table, headers, this.getConfig());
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

        // No COMMIT/BEGIN around the PK change: a failure after a mid-way COMMIT would leave the table with
        // no primary key (A9).
        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey && alterTableChanges.primaryKeyExistedBefore !== false) {
            queries.push(this.getDropPrimaryKeyQuery(table));
        }

        // Off by default (A10): the constraint stays and the load fails loud or diverts on the collision.
        if (alterTableChanges.noLongerUnique.length > 0 && this.getConfig().dropUniqueConstraints) {
            queries.push(...await this.getDropDuplicatedUniquesQueries(table, alterTableChanges.noLongerUnique));
        }
        const alterQueries = PostgresTableQueryBuilder.getAlterTableQuery(table, alterTableChanges, this.getConfig().schema, this.getConfig());
        queries.push(...alterQueries);

        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey) {
            queries.push(this.getAddPrimaryKeyQuery(table, alterTableChanges.primaryKeyChanges));
        }

        return queries;
    }

    getDropTableQuery(table: string): QueryInput {
        return PostgresTableQueryBuilder.getDropTableQuery(table, this.getConfig().schema);
    }

    getTableExistsQuery(schema: string, table: string): QueryInput {
        return PostgresTableQueryBuilder.getTableExistsQuery(schema, table);
    }

    getTableMetaDataQuery(schema: string, table: string): QueryInput {
        return PostgresTableQueryBuilder.getTableMetaDataQuery(schema, table);
    }

    getPrimaryKeysQuery(table: string): QueryInput {
        return PostgresIndexQueryBuilder.getPrimaryKeysQuery(table, this.getConfig().schema);
    }

    getForeignKeyConstraintsQuery(table: string): QueryInput {
        return PostgresIndexQueryBuilder.getForeignKeyConstraintsQuery(table, this.getConfig().schema);
    }

    getViewDependenciesQuery(table: string): QueryInput {
        return PostgresIndexQueryBuilder.getViewDependenciesQuery(table, this.getConfig().schema);
    }

    getDropPrimaryKeyQuery(table: string): QueryInput {
        return PostgresIndexQueryBuilder.getDropPrimaryKeyQuery(table, this.getConfig().schema);
    }

    getDropUniqueConstraintQuery(table: string, indexName: string): QueryInput {
        return PostgresIndexQueryBuilder.getDropUniqueConstraintQuery(table, indexName, this.getConfig().schema);
    }

    getAddPrimaryKeyQuery(table: string, primaryKeys: string[]): QueryInput {
        return PostgresIndexQueryBuilder.getAddPrimaryKeyQuery(table, primaryKeys, this.getConfig().schema);
    }

    getUniqueIndexesQuery(table: string, column_name?: string): QueryInput {
        return PostgresIndexQueryBuilder.getUniqueIndexesQuery(table, column_name, this.getConfig().schema);
    }

    getSplitTablesQuery(table: string): QueryInput {
        return PostgresTableQueryBuilder.getSplitTablesQuery(table, this.getConfig().schema);
    }

    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, insertInput?: "UPDATE"|"INSERT"): QueryInput {
        return PostgresInsertQueryBuilder.getInsertStatementQuery(tableOrInput, data, metaData, this.getConfig(), insertInput)
    }

    getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, insertInput?: "UPDATE"|"INSERT", pkFilter?: DataRow): QueryInput {
        return PostgresInsertQueryBuilder.getInsertFromStagingQuery(tableOrInput, metaData, this.getConfig(), insertInput, pkFilter)
    }

    getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, pkFilter?: DataRow): QueryInput {
        return PostgresInsertQueryBuilder.getInsertChangedRowsToHistoryQuery(tableOrInput, metaData, this.getConfig(), pkFilter)
    }

    getCreateTempTableQuery(table: string, stagingPrefix?: string): QueryInput {
        return PostgresTableQueryBuilder.getCreateTempTableQuery(table, this.getConfig().schema, stagingPrefix)
    }

    getConstraintConflictQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, stagingPrefix?: string): QueryInput {
        return PostgresIndexQueryBuilder.generateConstraintConflictBreakdownQuery(table, structure, this.getConfig().schema, stagingPrefix)
    }
}