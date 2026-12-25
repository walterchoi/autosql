import crypto from "crypto";
import type { Pool, PoolClient, QueryResult as PgResult } from "pg";
import type * as pg from "pg";
import { Database, isPlainTextBatch } from "./database";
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
import { normalizeResultKeys, isMetadataHeader } from "../helpers/utilities";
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
        // Synchronous, but wrapped so a throw here rejects like every other dialect's implementation.
        try {
            // eslint-disable-next-line @typescript-eslint/naming-convention -- a module/class reference, not data
            let Pg: typeof pg;
            try {
                // Lazy require, not a static import: pg is an OPTIONAL peer dependency — a static import
                // would force every consumer to install all three drivers.
                // eslint-disable-next-line @typescript-eslint/no-require-imports
                Pg = require("pg");
            } catch {
                throw new Error("Missing required dependency 'pg'. Please install it to use PgDatabase.");
            }

            // TLS passthrough. pg accepts `ssl: true` and an `ssl` object (ca/cert/key/rejectUnauthorized/
            // servername) directly, so pass through unchanged. Omitted → no `ssl` key (back-compat).
            const ssl = this.config.ssl;
            this.warnInsecureTlsAndTunnelConflict(ssl);
            const sshStream = this.config.sshStream;
            this.connection = new Pg.Pool({
                host: this.config.host,
                user: this.config.user,
                password: this.config.password,
                database: this.config.database,
                port: this.config.port || 5432,
                max: this.config.connectionLimit || 5,
                // Pin client encoding to UTF8 so multibyte text transfers intact regardless of the
                // client's locale-derived default (e.g. WIN1252 on Windows). Defense-in-depth only: does
                // NOT rescue malformed source bytes (see sanitizeInvalidChars for those).
                client_encoding: this.config.encoding || DIALECT_CONFIG.encoding || "UTF8",
                // `ssl: false` is treated the same as omitting it (plaintext) — only a truthy `ssl` is threaded.
                ...(ssl ? { ssl } : {}),
                stream: sshStream ? () => sshStream : undefined
            });
            return Promise.resolve();
        } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
        }
    }

    public getMaxConnections(): number {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- `as Pool` asserts a type the base class's `connection: unknown = null` doesn't guarantee; this.connection can genuinely be null before establishConnection() runs.
        return (this.connection as Pool)?.options?.max ?? 5;
    }

    protected getHeldSchemaLockCount(): number { return this.schemaLockConnections.size; }

    public async bulkLoadRows(table: string, columns: string[], rows: unknown[][]): Promise<QueryResult> {
        const start = new Date();
        if (!this.connection) await this.establishConnection();
        if (rows.length === 0) {
            return { start, end: new Date(), duration: 0, success: true, affectedRows: 0 };
        }
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- pg-copy-streams ships no TypeScript types; same optional-peer-dependency reasoning as the no-require-imports exception just below.
        let copyFrom: any;
        try {
            // Lazy require, not a static import: pg-copy-streams is an OPTIONAL peer dependency,
            // only needed for Postgres bulk loads.
            // eslint-disable-next-line @typescript-eslint/no-require-imports
            copyFrom = require("pg-copy-streams").from;
        } catch {
            throw new Error("Missing optional dependency 'pg-copy-streams' (required for bulkLoad on PostgreSQL).");
        }
        const schema = this.getConfig().schema;
        const schemaPrefix = schema ? `${escapeIdentifier(schema, "pgsql")}.` : "";
        const colList = columns.map(c => escapeIdentifier(c, "pgsql")).join(", ");
        // COPY runs on a single pinned client.
        const client = await (this.connection as Pool).connect();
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

    /**
     * Two int4 keys (from sha256) for the pg_advisory_lock(int4, int4) form — a 64-bit lock
     * space. A single 32-bit djb2 key made distinct tables collide onto the same advisory
     * lock and serialize against each other.
     */
    private getLockKey(table: string): [number, number] {
        const h = crypto.createHash("sha256").update(`autosql_schema__${table}`).digest();
        return [h.readInt32BE(0), h.readInt32BE(4)];
    }

    public async acquireSchemaLock(table: string, timeoutSeconds: number): Promise<void> {
        const [lockKey1, lockKey2] = this.getLockKey(table);
        if (!this.connection) await this.establishConnection();
        let client: PoolClient | undefined;
        try {
            client = await (this.connection as Pool).connect();
            const deadline = Date.now() + timeoutSeconds * 1000;
            let acquired = false;
            while (Date.now() < deadline) {
                const result = await client.query('SELECT pg_try_advisory_lock($1, $2) AS acquired', [lockKey1, lockKey2]);
                if (result.rows[0]?.acquired === true) {
                    acquired = true;
                    break;
                }
                await new Promise(r => setTimeout(r, 500));
            }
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
        const [lockKey1, lockKey2] = this.getLockKey(table);
        const client = this.schemaLockConnections.get(table);
        if (!client) return;
        // Drop the registration before awaiting so a concurrent acquire/release can't observe a
        // half-torn-down entry.
        this.schemaLockConnections.delete(table);
        try {
            await client.query('SELECT pg_advisory_unlock($1, $2)', [lockKey1, lockKey2]);
            client.release();
        } catch (error) {
            // Unlock failed: destroy the connection (release(true)) rather than return a lock-holding
            // one to the pool — Postgres releases session advisory locks on session end. Logged, not thrown.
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

    async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {
        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
    
        if (!isValidSingleQuery(query)) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
    
        if (!this.connection) {
            await this.establishConnection();
        }
    
        let client: PoolClient | null = null;
        try {
            client = await (this.connection as Pool).connect();
    
            if (
                query.trim().toLowerCase().startsWith("select") ||
                query.trim().toLowerCase().startsWith("insert") ||
                query.trim().toLowerCase().startsWith("update") ||
                query.trim().toLowerCase().startsWith("delete")
            ) {
                await client.query(`PREPARE validate_stmt AS ${query}`);
                await client.query(`DEALLOCATE validate_stmt`);
            } else {
                // DDL (CREATE/ALTER) can't be PREPAREd — validate inside a transaction and roll back.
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
        return (this.connection as Pool).connect();
    }

    protected releaseConnection(client: PoolClient): void {
        client.release();
    }

    protected destroyConnection(client: PoolClient): void {
        // release(true) removes the client from the pool (A24) — a client whose rollback failed is in an
        // aborted-transaction state and must not be handed to the next borrower.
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
            if (!conn) conn = await (this.connection as Pool).connect();
            const result = await conn.query(query, params);

            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- node-postgres only returns `.rows` for the extended protocol (params.length > 0); with no params it uses the simple protocol, and a multi-statement string can come back without `.rows`.
            const rows = result.rows || [];
            const affectedRows = result.rowCount ?? rows.length;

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

    public async getArrayInsertBuilder(table: string, columns: string[], rowCount: number): Promise<ArrayInsertBuilder | null> {
        // Costs a catalog lookup, so it only pays from a few statements up.
        if (rowCount < ARRAY_INSERT_MIN_ROWS) return null;
        const schema = this.getConfig().schema;
        const target = `${schema ? `${escapeIdentifier(schema, "pgsql")}.` : ""}${escapeIdentifier(table, "pgsql")}`;
        // The column's REAL type, never the inferred one: a VALUES placeholder is parsed as the column's
        // type, and casting to anything else could round or reject differently. Typmod -1 matters too:
        // format_type(bpchar, NULL) is `character`, which as a cast means character(1).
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

    // The simple protocol takes several statements per message but no bound parameters. Limited to DDL
    // and INSERT…SELECT, the shapes autosql generates in multi-statement groups.
    protected canScriptTransaction(queries: QueryWithParams[]): boolean {
        return queries.length > 0
            && queries.every(q => !q.params?.length && /^\s*(create|alter|drop|insert)\b/i.test(q.query));
    }

    protected async executeTransactionScript(queries: QueryWithParams[], client: PoolClient): Promise<{ rows: DataRow[]; affectedRows: number }> {
        // "\n;" so a statement ending in a line comment, or lacking its own semicolon, still terminates.
        const script = `START TRANSACTION;\n${queries.map(q => q.query).join("\n;\n")}\n;`;
        // A group that writes rows is retried after a lost connection, so its COMMIT must wait until the
        // rows are acknowledged: a server already holding it could commit alone and the retry would insert
        // again (A15). An all-DDL group runs exactly once, so its COMMIT can travel with it.
        const writesRows = queries.some(q => /^\s*insert\b/i.test(q.query));
        const results = await client.query(writesRows ? script : `${script}\nCOMMIT;`) as unknown as PgResult<DataRow>[];
        let rows: DataRow[] = [];
        let affectedRows = 0;
        for (const r of results) {
            if (r.rows.length) rows = rows.concat(r.rows);
            affectedRows += r.rowCount ?? r.rows.length;
        }
        if (writesRows) await this.commit(client);
        return { rows, affectedRows };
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
                    // Only cache the widened `primary` flag when the ALTER below actually runs — see
                    // the mysql.ts/sqlserver.ts twin of this comment.
                    if (alterPrimaryKey) applyPendingPrimaryKeyFlags(updatedMetaData, alterTableChanges.primaryKeyChanges);
                    this.updateTableMetadata(table, updatedMetaData, "metaData")
                } else {
                    alterTableChanges = alterTableChangesOrOldHeaders;
                }
        const queries: QueryInput[] = [];

        // R9: surface schema changes that are computed but blocked by the safe-default flags.
        if (!isStagingTable) this.warnBlockedSchemaChanges(table, alterTableChanges);

        // A9: no embedded COMMIT;/BEGIN; around the PK change. Postgres DDL is fully transactional, so
        // drop-PK + column alters + add-PK all run in the ONE transaction runTransaction provides.
        // Committing mid-way split it into three, so a failure after the first COMMIT durably left the
        // table with NO primary key while the caller got success:false.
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
                .filter(({ columns }) => columns.split(", ").some((col: string) => alterTableChanges.noLongerUnique.includes(col)))
                .map(({ index_name }) => `DROP INDEX IF EXISTS ${escapeIdentifier(index_name, "pgsql")}`);
        
                if (indexesToDrop.length > 0) {
                    queries.push({
                        query: indexesToDrop.join("; ") + ";",
                        params: []
                    });
                }
        }
        const alterQueries = PostgresTableQueryBuilder.getAlterTableQuery(table, alterTableChanges, this.getConfig().schema, this.getConfig());
        queries.push(...alterQueries);

        // Add new PK (if changed and allowed) — same transaction (A9).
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