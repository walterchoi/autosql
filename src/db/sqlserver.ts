import crypto from "crypto";
import { Database, isPlainTextBatch } from "./database";
import type { ArrayInsertBuilder } from "./database";
import type { MssqlModule, MssqlPool, MssqlTransaction } from "./mssqlTypes";
import { SQL_SERVER_PERMANENT_ERRORS } from "./permanentErrors/sqlserver";
import type { QueryInput, QueryWithParams, DatabaseConfig, AlterTableChanges, MetadataHeader, InsertInput, QueryResult, DataRow } from "../config/types";
import { SQL_SERVER_CONFIG } from "./config/sqlServerConfig";
import { isValidSingleQuery } from "./utils/validateQuery";
import { escapeIdentifier, escapeLiteral } from "./utils/escape";
import { compareMetaData, applyPendingPrimaryKeyFlags } from "../helpers/metadata";
import { SqlServerTableQueryBuilder } from "./queryBuilders/sqlserver/tableBuilder";
import { SqlServerIndexQueryBuilder } from "./queryBuilders/sqlserver/indexBuilder";
import { SqlServerInsertQueryBuilder } from "./queryBuilders/sqlserver/insertBuilder";
import { AutoSQLHandler } from "./autosql";
import { isMetadataHeader } from "../helpers/utilities";
import { SchemaLockTimeoutError } from "../errors";

const DIALECT_CONFIG = SQL_SERVER_CONFIG;

// The parameter type keeps objects out, which String() would turn into "[object Object]".
function stringifyScalar(v: string | number | boolean | bigint): string {
    return String(v);
}

// Text, so the server converts each cell exactly as it does an nvarchar parameter. Converting here shifted
// datetimes by the host's zone, rounded large numbers and turned times and bad values into NULL.
function sqlServerBulkCoerce(v: unknown): string | null {
    if (v === null || v === undefined) return null;
    if (typeof v === "string") return v;
    if (typeof v === "number" || typeof v === "boolean" || typeof v === "bigint") return stringifyScalar(v);
    throw new Error(`sqlServerBulkCoerce: unsupported value type "${typeof v}"; values must already be sqlized.`);
}

/** Below this a VALUES statement is as quick (its cost grows with the parameter count). */
const ARRAY_INSERT_MIN_ROWS = 10;

/** sp_executesql takes 2,100 parameters, two of which are the statement and its declarations. */
const MAX_RPC_PARAMETERS = 2098;

const NAME = String.raw`(?:\[(?:[^\]]|\]\])+\]\.)?\[(?:[^\]]|\]\])+\]`;
const TEXT = String.raw`N'(?:[^']|'')+'`;
/** Each is one statement and safe to repeat, so a transaction would add round trips without a guarantee. */
const REPEATABLE_STAGING_STATEMENTS = [
    new RegExp(String.raw`^\s*IF OBJECT_ID\(${TEXT}, 'U'\) IS NOT NULL DROP TABLE ${NAME};\s*$`),
    new RegExp(String.raw`^\s*IF OBJECT_ID\(${TEXT}, 'U'\) IS NULL SELECT \* INTO ${NAME} FROM ${NAME} WHERE 1=0;\s*$`),
    new RegExp(String.raw`^IF \(SELECT SUM\(rows\) FROM sys\.partitions WHERE object_id = OBJECT_ID\(${TEXT}\) AND index_id IN \(0, 1\)\) \* \(SELECT SUM\(rows\) FROM sys\.partitions WHERE object_id = OBJECT_ID\(${TEXT}\) AND index_id IN \(0, 1\)\) <= \d+ EXEC\(${TEXT}\) ELSE EXEC\(${TEXT}\);$`),
];

/** Unlike pg and mysql, a pinned client is an mssql `sql.Transaction`, not a pool connection. */
export class SqlServerDatabase extends Database {
    // `declare` emits no field, so it can't overwrite the `connection` the base constructor sets.
    protected declare connection: MssqlPool | null | undefined;
    // Set by establishDatabaseConnection, before anything can reach a pool or a transaction.
    private sql!: MssqlModule;
    private compatibilityLevel: Promise<number> | undefined;
    private schemaLockTx: Map<string, MssqlTransaction> = new Map();

    constructor(config: DatabaseConfig) {
        super(config);
        this.autoSQLHandler = new AutoSQLHandler(this);
    }

    private async getPool(): Promise<MssqlPool> {
        if (!this.connection) await this.establishConnection();
        if (!this.connection) throw new Error("SQL Server connection was not established.");
        return this.connection;
    }

    async establishDatabaseConnection(): Promise<void> {
        try {
            // Lazy require: a static import would force every consumer to install all three optional drivers.
            // eslint-disable-next-line @typescript-eslint/no-require-imports
            this.sql = require("mssql") as MssqlModule;
        } catch {
            throw new Error("Missing required dependency 'mssql'. Please install it to use SqlServerDatabase.");
        }
        const sslOptions = this.sqlServerTlsOptions();
        const pool = new this.sql.ConnectionPool({
            server: this.config.host || "localhost",
            port: this.config.port || 1433,
            user: this.config.user,
            password: this.config.password,
            database: this.config.database,
            ...(this.config.connectTimeoutMs !== undefined ? { connectionTimeout: this.config.connectTimeoutMs } : {}),
            pool: { max: this.config.connectionLimit || 5, min: 0, idleTimeoutMillis: 30000 },
            options: {
                ...sslOptions,
                enableArithAbort: true,
            },
        });
        pool.on("error", this.ignoreLostConnection);
        try {
            await pool.connect();
        } catch (error) {
            // Maps the error to its permanent code so the connect-retry loop stops on a bad login (A21).
            throw this.normalizeError(error);
        }
        this.connection = pool;
    }

    /** Omitting `ssl` means no forced TLS and a trusted self-signed cert, the local-dev default.
     * @internal Public only so the mapping can be unit tested. */
    // eslint-disable-next-line @typescript-eslint/no-explicit-any -- the mssql driver's own untyped options shape
    public sqlServerTlsOptions(): Record<string, any> {
        const ssl = this.config.ssl;
        if (!ssl) {
            return { encrypt: false, trustServerCertificate: true };
        }
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- same driver options shape
        const options: Record<string, any> = { encrypt: true };
        if (ssl === true) {
            options.trustServerCertificate = false; // verify against system CAs
            return options;
        }
        options.trustServerCertificate = ssl.rejectUnauthorized === false;
        this.warnInsecureTlsAndTunnelConflict(ssl);
        // eslint-disable-next-line @typescript-eslint/no-explicit-any -- same driver options shape
        const cc: Record<string, any> = {};
        if (ssl.ca) cc.ca = ssl.ca;
        if (ssl.cert) cc.cert = ssl.cert;
        if (ssl.key) cc.key = ssl.key;
        if (ssl.servername) cc.servername = ssl.servername;
        if (Object.keys(cc).length) options.cryptoCredentialsDetails = cc;
        return options;
    }

    public getMaxConnections(): number {
        return this.connection?.config?.pool?.max ?? this.config.connectionLimit ?? 5;
    }

    protected getHeldSchemaLockCount(): number { return this.schemaLockTx.size; }

    public async closeConnection(): Promise<{ success: boolean; error?: string }> {
        if (!this.connection) return { success: true };
        try {
            await this.connection.close();
            return { success: true };
        } catch (error) {
            return { success: false, error: error instanceof Error ? error.message : "Unknown error" };
        } finally {
            this.connection = undefined;
            this.config.sshClient = undefined;
            this.config.sshStream = undefined;
        }
    }

    public async bulkLoadRows(table: string, columns: string[], rows: unknown[][], header?: MetadataHeader): Promise<QueryResult> {
        // Throws on any failure; bulkLoadStaging catches it and falls back to INSERT (spec-4 §3.5).
        const start = new Date();
        const pool = await this.getPool();
        if (rows.length === 0) return { start, end: new Date(), duration: 0, success: true, affectedRows: 0 };
        if (!header) throw new Error("bulkLoadRows requires column metadata on SQL Server");

        const sql = this.sql;
        const schema = this.getConfig().schema;
        const qualified = `${schema ? `${escapeIdentifier(schema, "sqlserver")}.` : ""}${escapeIdentifier(table, "sqlserver")}`;
        const tvp = new sql.Table(qualified);
        tvp.create = false;
        const cells = rows.map(row => row.map(sqlServerBulkCoerce));
        columns.forEach((col, i) => {
            const width = cells.some(row => (row[i]?.length ?? 0) > 4000) ? sql.MAX : 4000;
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- col may not be a header key
            tvp.columns.add(col, sql.NVarChar(width), { nullable: header[col]?.allowNull !== false });
        });
        for (const row of cells) tvp.rows.add(...row);
        await new sql.Request(pool).bulk(tvp);
        const end = new Date();
        return { start, end, duration: end.getTime() - start.getTime(), success: true, affectedRows: rows.length };
    }

    protected async acquireConnection(): Promise<MssqlTransaction> {
        const pool = await this.getPool();
        // Not yet begun: startTransaction() does that.
        return new this.sql.Transaction(pool);
    }

    public async getArrayInsertBuilder(table: string, columns: string[], rowCount: number): Promise<ArrayInsertBuilder | null> {
        if (rowCount < ARRAY_INSERT_MIN_ROWS) return null;
        // OPENJSON needs database compatibility level 130 (SQL Server 2016) or later.
        this.compatibilityLevel ??= this.runQuery({ query: "SELECT compatibility_level AS level FROM sys.databases WHERE database_id = DB_ID()", params: [] })
            .then(r => Number(r.results?.[0]?.level ?? 0));
        if (await this.compatibilityLevel < 130) return null;
        const schema = this.getConfig().schema;
        const target = `${schema ? `${escapeIdentifier(schema, "sqlserver")}.` : ""}${escapeIdentifier(table, "sqlserver")}`;
        const head = `INSERT INTO ${target} (${columns.map(c => escapeIdentifier(c, "sqlserver")).join(", ")}) SELECT ${columns.map((_, i) => `c${i}`).join(", ")} FROM OPENJSON(@p0) WITH (`;
        // Cells stay nvarchar until the INSERT converts them, exactly as nvarchar parameters would be.
        // nvarchar(4000) reads a longer cell as NULL, hence the per-batch width.
        return (rows) => isPlainTextBatch(rows) ? {
            query: `${head}${columns.map((_, i) => `c${i} nvarchar(${rows.some(row => typeof row[i] === "string" && row[i].length > 4000) ? "max" : "4000"}) '$[${i}]'`).join(", ")})`,
            params: [JSON.stringify(rows)],
        } : null;
    }

    public getMaxRowsPerInsert(columnCount: number): number {
        return Math.max(1, Math.floor(MAX_RPC_PARAMETERS / Math.max(1, columnCount)));
    }

    // The acquired client is a Transaction that was never begun, so go straight to the pool.
    protected executeAutocommit(query: QueryInput): Promise<{ rows: DataRow[]; affectedRows: number }> {
        return this.executeQuery(query);
    }

    // T-SQL needs no semicolons, so separators can't prove a string is one statement; only known-safe shapes qualify.
    protected canAutocommit(queries: QueryWithParams[]): boolean {
        if (queries.length > 0 && queries.every(q => REPEATABLE_STAGING_STATEMENTS.some(re => re.test(q.query)))) return true;
        return super.canAutocommit(queries)
            && queries.every(({ query }) => !query.trim() || (/^\s*select\b/i.test(query)
                && !/\b(insert|update|delete|merge|into|exec|execute|create|alter|drop|truncate)\b/i.test(query)));
    }

    protected releaseConnection(_client: MssqlTransaction): void {
        // mssql releases the pooled connection itself on commit()/rollback().
    }

    private running = new WeakMap<object, { cancel: () => void }>();

    // mssql refuses to roll back while a request runs, so that has to be cancelled first.
    protected interrupt(client: MssqlTransaction): void { this.running.get(client)?.cancel(); }

    protected destroyConnection(_client: MssqlTransaction): void {
        // mssql exposes no per-client handle to destroy; the pool manages connection health (A24).
    }

    public async startTransaction(client: MssqlTransaction | undefined): Promise<void> {
        if (!client) throw new Error("startTransaction requires a pinned connection; use runTransaction().");
        await this.begin(client);
    }

    public async commit(client: MssqlTransaction | undefined): Promise<void> {
        if (!client) throw new Error("commit requires a pinned connection; use runTransaction().");
        await client.commit();
    }

    public async rollback(client: MssqlTransaction | undefined): Promise<void> {
        if (!client) throw new Error("rollback requires a pinned connection; use runTransaction().");
        await client.rollback();
    }

    public getDialectConfig() {
        return DIALECT_CONFIG;
    }

    protected getPermanentErrors(): Promise<string[]> {
        return Promise.resolve(SQL_SERVER_PERMANENT_ERRORS);
    }

    protected isServerRefusal(error: unknown): boolean {
        // A commit error keeps the server's number on originalError. EABORT and ENOTBEGUN mean COMMIT was never sent.
        const { number, code, originalError } = error as { number?: unknown; code?: unknown; originalError?: { number?: unknown } };
        return typeof number === "number" || typeof originalError?.number === "number" || code === "EABORT" || code === "ENOTBEGUN";
    }

    async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {
        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
        if (!isValidSingleQuery(query, "sqlserver")) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
        // Each SET needs a batch of its own: SQL Server applies PARSEONLY while parsing, so ON and OFF in one batch
        // cancel out and the statement runs. The transaction keeps all three on one connection, and is rolled back.
        const tx = await this.acquireConnection();
        await this.begin(tx);
        const send = (sql: string) => new this.sql.Request(tx).batch(sql);
        try {
            await send("SET PARSEONLY ON;");
            try {
                await send(query);
            } finally {
                await send("SET PARSEONLY OFF;");
            }
            return { success: true };
        } catch (error) {
            this.error(`SQL Server testQuery failed: ${error instanceof Error ? error.message : String(error)}`);
            throw this.normalizeError(error);
        } finally {
            await tx.rollback().catch(() => {});
        }
    }

    /** mssql puts the real error number on err.number, but the retry logic matches on err.code.
     * Connect-time failures have no number and already carry "ELOGIN" on err.code. */
    private normalizeError(error: unknown): unknown {
        if (typeof error === "object" && error !== null && "number" in error && error.number !== undefined) {
            try { (error as { code?: string }).code = stringifyScalar(error.number as number); } catch { /* frozen error; ignore */ }
        }
        // A slow query has the same code, but is a RequestError.
        const { name, code } = (error ?? {}) as { name?: string; code?: string };
        return this.connectError(error, name === "ConnectionError" && code === "ETIMEOUT");
    }

    // A pool connection is opened by the first statement on it, which is BEGIN.
    private async begin(tx: MssqlTransaction): Promise<void> {
        try { await tx.begin(); } catch (error) { throw this.normalizeError(error); }
    }

    protected async executeQuery(queryOrParams: QueryInput, client?: MssqlTransaction): Promise<{ rows: DataRow[]; affectedRows: number }> {
        const pool = await this.getPool();

        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
        const params = typeof queryOrParams === "string" ? [] : queryOrParams.params || [];

        const request = client ? new this.sql.Request(client) : pool.request();
        if (client) this.running.set(client, request as unknown as { cancel: () => void });
        // By default a string is declared at its own length, so each batch would recompile; one fixed width reuses the plan.
        params.forEach((value: unknown, i: number) => {
            if (value === null || value === undefined || (typeof value === "string" && value.length <= 4000)) {
                request.input(`p${i}`, this.sql.NVarChar(4000), value);
            } else {
                request.input(`p${i}`, value);
            }
        });

        try {
            // The guarded DDL blocks need .batch(), but it inlines parameters as DECLARE/SET text and defeats the plan cache,
            // so parameterised queries use .query() up to its limit.
            const result = params.length > 0 && params.length <= MAX_RPC_PARAMETERS ? await request.query(query) : await request.batch(query);
            const rows = result.recordset || [];
            const affectedRows = Array.isArray(result.rowsAffected)
                ? result.rowsAffected.reduce((a: number, b: number) => a + b, 0)
                : (result.rowsAffected ?? rows.length);
            return { rows, affectedRows };
        } catch (error) {
            throw this.normalizeError(error);
        }
    }

    private getLockResource(table: string): string {
        // sp_getapplock's @Resource is limited to 255 characters.
        const h = crypto.createHash("sha256").update(`autosql_schema__${table}`).digest("hex");
        return `autosql_schema_${h.slice(0, 32)}`;
    }

    public async acquireSchemaLock(table: string, timeoutSeconds: number): Promise<void> {
        const pool = await this.getPool();
        const resource = this.getLockResource(table);
        const tx = new this.sql.Transaction(pool);
        await this.begin(tx);
        try {
            const request = new this.sql.Request(tx);
            request.input("res", this.sql.NVarChar(255), resource);
            request.input("timeout", this.sql.Int, timeoutSeconds * 1000);
            // sp_getapplock reports its status (below 0 is failure) as a RETURN value, not an output parameter.
            const result = await request.query(
                "DECLARE @code int; " +
                "EXEC @code = sp_getapplock @Resource = @res, @LockMode = 'Exclusive', " +
                "@LockOwner = 'Transaction', @LockTimeout = @timeout; " +
                "SELECT @code AS code;"
            );
            const code = Number(result.recordset?.[0]?.code ?? 0);
            if (typeof code === "number" && code < 0) {
                await tx.rollback().catch(() => {});
                throw new SchemaLockTimeoutError(
                    `Could not acquire schema lock for table '${table}' within ${timeoutSeconds}s (sp_getapplock code ${code}).`
                );
            }
            const stale = this.schemaLockTx.get(table);
            if (stale && stale !== tx) await stale.rollback().catch(() => {});
            this.schemaLockTx.set(table, tx);
        } catch (error) {
            if (this.schemaLockTx.get(table) !== tx) await tx.rollback().catch(() => {});
            throw error;
        }
    }

    public async releaseSchemaLock(table: string): Promise<void> {
        const tx = this.schemaLockTx.get(table);
        if (!tx) return;
        try {
            // Committing the holding transaction releases the Transaction-scoped applock.
            await tx.commit();
        } catch {
            await tx.rollback().catch(() => {});
        } finally {
            this.schemaLockTx.delete(table);
        }
    }

    getCreateSchemaQuery(schemaName: string): QueryInput {
        const s = escapeLiteral(schemaName, "sqlserver");
        // CREATE SCHEMA must be the first statement in its batch, hence the EXEC.
        return {
            query: `IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ${s}) EXEC(${escapeLiteral(`CREATE SCHEMA ${escapeIdentifier(schemaName, "sqlserver")}`, "sqlserver")});`,
            params: [],
        };
    }

    getCheckSchemaQuery(schemaName: string | string[]): QueryInput {
        if (Array.isArray(schemaName)) {
            return {
                query: `SELECT ${schemaName
                    .map((db) => `(CASE WHEN EXISTS (SELECT 1 FROM sys.schemas WHERE name = ${escapeLiteral(db, "sqlserver")}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(db, "sqlserver")}`)
                    .join(", ")};`,
                params: [],
            };
        }
        return {
            query: `SELECT (CASE WHEN EXISTS (SELECT 1 FROM sys.schemas WHERE name = ${escapeLiteral(schemaName, "sqlserver")}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(schemaName, "sqlserver")};`,
            params: [],
        };
    }

    getCreateTableQuery(table: string, headers: MetadataHeader): QueryInput[] {
        return SqlServerTableQueryBuilder.getCreateTableQuery(table, headers, this.getConfig());
    }

    async getAlterTableQuery(table: string, alterTableChangesOrOldHeaders: AlterTableChanges | MetadataHeader, newHeaders?: MetadataHeader): Promise<QueryInput[]> {
        let alterTableChanges: AlterTableChanges;
        let updatedMetaData: MetadataHeader;
        const stagingPrefix = this.getConfig().stagingPrefix ?? "temp_staging__";
        const isStagingTable = table.startsWith(stagingPrefix);
        const alterPrimaryKey = (this.config.updatePrimaryKey ?? false) && !isStagingTable;

        if (isMetadataHeader(alterTableChangesOrOldHeaders)) {
            if (!newHeaders) throw new Error("Missing new headers for ALTER TABLE query");
            ({ changes: alterTableChanges, updatedMetaData } = compareMetaData(alterTableChangesOrOldHeaders, newHeaders, this.getDialectConfig(), this.config.logger));
            // Only when the ALTER below runs: a blocked key change flagged primary in memory would make the next upsert
            // target a constraint the live table doesn't have.
            if (alterPrimaryKey) applyPendingPrimaryKeyFlags(updatedMetaData, alterTableChanges.primaryKeyChanges);
            this.updateTableMetadata(table, updatedMetaData, "metaData");
        } else {
            alterTableChanges = alterTableChangesOrOldHeaders;
        }
        const queries: QueryInput[] = [];

        if (!isStagingTable) this.warnBlockedSchemaChanges(table, alterTableChanges);

        // The old key must go before the column changes, and the new one after them.
        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey && alterTableChanges.primaryKeyExistedBefore !== false) {
            queries.push(this.getDropPrimaryKeyQuery(table));
        }

        // Off by default (A10): the constraint stays and the load fails loud or diverts on the collision.
        if (alterTableChanges.noLongerUnique.length > 0 && this.getConfig().dropUniqueConstraints) {
            queries.push(...await this.getDropDuplicatedUniquesQueries(table, alterTableChanges.noLongerUnique));
        }

        const lockedKeys = Object.keys(alterTableChanges.modifyColumns).filter(column => alterTableChanges.modifyColumns[column].primary);
        if (lockedKeys.length > 0 && !isStagingTable && !(alterPrimaryKey && alterTableChanges.primaryKeyChanges.length > 0)) {
            throw new Error(SqlServerTableQueryBuilder.explainLockedKey(table, lockedKeys.map(column => ({ column, definition: alterTableChanges.modifyColumns[column] })), this.getConfig().schema));
        }
        const alterQueries = SqlServerTableQueryBuilder.getAlterTableQuery(table, alterTableChanges, this.getConfig().schema, this.getConfig());
        queries.push(...alterQueries);

        if (alterTableChanges.primaryKeyChanges.length > 0 && alterPrimaryKey) {
            queries.push(this.getAddPrimaryKeyQuery(table, alterTableChanges.primaryKeyChanges));
        }

        return queries;
    }

    getDropTableQuery(table: string): QueryInput {
        return SqlServerTableQueryBuilder.getDropTableQuery(table, this.getConfig().schema);
    }

    getTableExistsQuery(schema: string, table: string): QueryInput {
        return SqlServerTableQueryBuilder.getTableExistsQuery(schema, table);
    }

    getTableMetaDataQuery(schema: string, table: string): QueryInput {
        return SqlServerTableQueryBuilder.getTableMetaDataQuery(schema, table);
    }

    getPrimaryKeysQuery(table: string): QueryInput {
        return SqlServerIndexQueryBuilder.getPrimaryKeysQuery(table, this.getConfig().schema);
    }

    getForeignKeyConstraintsQuery(table: string): QueryInput {
        return SqlServerIndexQueryBuilder.getForeignKeyConstraintsQuery(table, this.getConfig().schema);
    }

    getViewDependenciesQuery(table: string): QueryInput {
        return SqlServerIndexQueryBuilder.getViewDependenciesQuery(table, this.getConfig().schema);
    }

    getDropPrimaryKeyQuery(table: string): QueryInput {
        return SqlServerIndexQueryBuilder.getDropPrimaryKeyQuery(table, this.getConfig().schema);
    }

    getDropUniqueConstraintQuery(table: string, indexName: string): QueryInput {
        return SqlServerIndexQueryBuilder.getDropUniqueConstraintQuery(table, indexName, this.getConfig().schema);
    }

    getAddPrimaryKeyQuery(table: string, primaryKeys: string[]): QueryInput {
        return SqlServerIndexQueryBuilder.getAddPrimaryKeyQuery(table, primaryKeys, this.getConfig().schema);
    }

    getUniqueIndexesQuery(table: string, column_name?: string): QueryInput {
        return SqlServerIndexQueryBuilder.getUniqueIndexesQuery(table, column_name, this.getConfig().schema);
    }

    getSplitTablesQuery(table: string): QueryInput {
        return SqlServerTableQueryBuilder.getSplitTablesQuery(table, this.getConfig().schema);
    }

    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, insertInput?: "UPDATE" | "INSERT"): QueryInput {
        return SqlServerInsertQueryBuilder.getInsertStatementQuery(tableOrInput, data, metaData, this.getConfig(), insertInput);
    }

    getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, insertInput?: "UPDATE" | "INSERT", pkFilter?: DataRow): QueryInput {
        return SqlServerInsertQueryBuilder.getInsertFromStagingQuery(tableOrInput, metaData, this.getConfig(), insertInput, pkFilter);
    }

    getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, pkFilter?: DataRow): QueryInput {
        return SqlServerInsertQueryBuilder.getInsertChangedRowsToHistoryQuery(tableOrInput, metaData, this.getConfig(), pkFilter);
    }

    getCreateTempTableQuery(table: string, stagingPrefix?: string): QueryInput {
        return SqlServerTableQueryBuilder.getCreateTempTableQuery(table, this.getConfig().schema, stagingPrefix);
    }

    getConstraintConflictQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, stagingPrefix?: string): QueryInput {
        return SqlServerIndexQueryBuilder.generateConstraintConflictBreakdownQuery(table, structure, this.getConfig().schema, stagingPrefix);
    }
}
