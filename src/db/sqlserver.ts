import crypto from "crypto";
import { Database, isPlainTextBatch } from "./database";
import type { ArrayInsertBuilder } from "./database";
import type { MssqlModule, MssqlPool, MssqlTransaction, MssqlType } from "./mssqlTypes";
import { SQL_SERVER_PERMANENT_ERRORS } from "./permanentErrors/sqlserver";
import type { QueryInput, QueryWithParams, ColumnDefinition, DatabaseConfig, AlterTableChanges, MetadataHeader, InsertInput, QueryResult, DataRow } from "../config/types";
import { SQL_SERVER_CONFIG } from "./config/sqlServerConfig";
import { isValidSingleQuery } from "./utils/validateQuery";
import { escapeIdentifier, escapeLiteral } from "./utils/escape";
import { compareMetaData, applyPendingPrimaryKeyFlags } from "../helpers/metadata";
import { SqlServerTableQueryBuilder } from "./queryBuilders/sqlserver/tableBuilder";
import { SqlServerIndexQueryBuilder } from "./queryBuilders/sqlserver/indexBuilder";
import { SqlServerInsertQueryBuilder } from "./queryBuilders/sqlserver/insertBuilder";
import { AutoSQLHandler } from "./autosql";
import { normalizeResultKeys, isMetadataHeader } from "../helpers/utilities";
import { SchemaLockTimeoutError } from "../errors";

const DIALECT_CONFIG = SQL_SERVER_CONFIG;

// Unrecognised types fall back to NVARCHAR(MAX).
function sqlServerBulkType(sql: MssqlModule, meta: ColumnDefinition): MssqlType {
    const t = (meta.type || "").toLowerCase();
    const len = typeof meta.length === "number" ? meta.length : undefined;
    const dec = typeof meta.decimal === "number" ? meta.decimal : undefined;
    switch (t) {
        case "int": case "integer": case "mediumint": return sql.Int;
        case "bigint": return sql.BigInt;
        case "smallint": case "tinyint": return sql.SmallInt;
        case "float": case "double": return sql.Float;
        case "decimal": return sql.Decimal(len ?? 18, dec ?? 2);
        case "boolean": return sql.Bit;
        case "date": return sql.Date;
        case "time": return sql.Time;
        case "datetime": case "timestamp": case "datetimetz": case "datetimeoffset": return sql.DateTime2;
        case "varchar": return (len && len <= 4000) ? sql.NVarChar(len) : sql.NVarChar(sql.MAX);
        default: return sql.NVarChar(sql.MAX);
    }
}

// The parameter type keeps objects out, which String() would turn into "[object Object]".
function stringifyScalar(v: string | number | boolean | bigint | Date): string {
    return String(v);
}

// Unparseable numbers and dates become null.
function sqlServerBulkCoerce(v: unknown, meta: ColumnDefinition): number | boolean | Date | string | null {
    if (v === null || v === undefined) return null;
    if (typeof v !== "string" && typeof v !== "number" && typeof v !== "boolean" && !(v instanceof Date)) {
        throw new Error(`sqlServerBulkCoerce: unsupported value type "${typeof v}" — values must already be sqlized to a string/number/boolean/Date.`);
    }
    const t = (meta.type || "").toLowerCase();
    if (["int", "integer", "mediumint", "bigint", "smallint", "tinyint", "float", "double", "decimal"].includes(t)) {
        if (v === "") return null;
        const n = Number(v);
        return Number.isNaN(n) ? null : n;
    }
    if (t === "boolean") {
        if (v === "") return null;
        return v === true || v === 1 || v === "1" || stringifyScalar(v).toLowerCase() === "true";
    }
    if (["date", "time", "datetime", "timestamp", "datetimetz", "datetimeoffset"].includes(t)) {
        if (v === "") return null;
        if (v instanceof Date) return v;
        // The cast hides booleans, which Date accepts too: true becomes 1ms past the epoch.
        const d = new Date(v as string | number);
        return isNaN(d.getTime()) ? null : d;
    }
    return stringifyScalar(v);
}

/** Below this a VALUES statement is as quick (its cost grows with the parameter count). */
const ARRAY_INSERT_MIN_ROWS = 10;

/** sp_executesql takes 2,100 parameters, two of which are the statement and its declarations. */
const MAX_RPC_PARAMETERS = 2098;

const NAME = String.raw`(?:\[(?:[^\]]|\]\])+\]\.)?\[(?:[^\]]|\]\])+\]`;
const TEXT = String.raw`'(?:[^']|'')+'`;
/** Each is one statement and safe to repeat, so a transaction would add round trips without a guarantee. */
const REPEATABLE_STAGING_STATEMENTS = [
    new RegExp(String.raw`^\s*IF OBJECT_ID\(${TEXT}, 'U'\) IS NOT NULL DROP TABLE ${NAME};\s*$`),
    new RegExp(String.raw`^\s*IF OBJECT_ID\(${TEXT}, 'U'\) IS NULL SELECT \* INTO ${NAME} FROM ${NAME} WHERE 1=0;\s*$`),
    new RegExp(String.raw`^IF \(SELECT SUM\(rows\) FROM sys\.partitions WHERE object_id = OBJECT_ID\(${TEXT}\) AND index_id IN \(0, 1\)\) \* \(SELECT SUM\(rows\) FROM sys\.partitions WHERE object_id = OBJECT_ID\(${TEXT}\) AND index_id IN \(0, 1\)\) <= \d+ EXEC\(N${TEXT}\) ELSE EXEC\(N${TEXT}\);$`),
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
            pool: { max: this.config.connectionLimit || 5, min: 0, idleTimeoutMillis: 30000 },
            options: {
                ...sslOptions,
                enableArithAbort: true,
            },
        });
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
        for (const col of columns) {
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a caller's column may not be in the header
            const meta = header[col] || { type: "varchar" };
            tvp.columns.add(col, sqlServerBulkType(sql, meta), { nullable: meta.allowNull !== false });
        }
        for (const row of rows) {
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- same unmapped-column case
            tvp.rows.add(...row.map((v, i) => sqlServerBulkCoerce(v, header[columns[i]] || { type: "varchar" })));
        }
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

    protected destroyConnection(_client: MssqlTransaction): void {
        // mssql exposes no per-client handle to destroy; the pool manages connection health (A24).
    }

    public async startTransaction(client: MssqlTransaction | undefined): Promise<void> {
        if (!client) throw new Error("startTransaction requires a pinned connection; use runTransaction().");
        await client.begin();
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

    async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {
        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
        if (!isValidSingleQuery(query)) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
        const pool = await this.getPool();

        // PARSEONLY checks syntax without executing.
        const request = pool.request();
        try {
            await request.batch(`SET PARSEONLY ON; ${query}; SET PARSEONLY OFF;`);
            return { success: true };
        } catch (error) {
            this.error(`SQL Server testQuery failed: ${error instanceof Error ? error.message : String(error)}`);
            throw this.normalizeError(error);
        }
    }

    /** mssql puts the real error number on err.number, but the retry logic matches on err.code.
     * Connect-time failures have no number and already carry "ELOGIN" on err.code. */
    private normalizeError(error: unknown): unknown {
        if (typeof error === "object" && error !== null && "number" in error && error.number !== undefined) {
            try { (error as { code?: string }).code = stringifyScalar(error.number as number); } catch { /* frozen error; ignore */ }
        }
        return error;
    }

    protected async executeQuery(queryOrParams: QueryInput, client?: MssqlTransaction): Promise<{ rows: DataRow[]; affectedRows: number }> {
        const pool = await this.getPool();

        const query = typeof queryOrParams === "string" ? queryOrParams : queryOrParams.query;
        const params = typeof queryOrParams === "string" ? [] : queryOrParams.params || [];

        const request = client ? new this.sql.Request(client) : pool.request();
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
        await tx.begin();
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
            query: `IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = ${s}) EXEC('CREATE SCHEMA ${escapeIdentifier(schemaName, "sqlserver")}');`,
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
            const uniqueIndexesResult = await this.runQuery(this.getUniqueIndexesQuery(table));
            if (!uniqueIndexesResult.success || !uniqueIndexesResult.results) {
                throw new Error(`Failed to fetch unique indexes for table ${table}: ${uniqueIndexesResult.error ?? "unknown error"}`);
            }
            const schema = this.getConfig().schema;
            const schemaPrefix = schema ? `${escapeIdentifier(schema, "sqlserver")}.` : "";
            const indexesToDrop = uniqueIndexesResult.results
                .map((row) => normalizeResultKeys(row))
                .filter((row) => row.columns)
                .filter(({ columns }) => (columns as string).split(", ").some((col: string) => alterTableChanges.noLongerUnique.includes(col)))
                .map(({ index_name }) => `DROP INDEX ${escapeIdentifier(index_name as string, "sqlserver")} ON ${schemaPrefix}${escapeIdentifier(table, "sqlserver")}`);
            if (indexesToDrop.length > 0) {
                queries.push({ query: indexesToDrop.join("; ") + ";", params: [] });
            }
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
