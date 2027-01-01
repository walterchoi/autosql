import type { QueryBuilders } from "./queryBuilders/shared/queryBuilders";
import { escapeIdentifier, escapeLiteral } from "./utils/escape";
import { AsyncLocalStorage } from 'async_hooks';
import { connect } from 'net';
import type { Socket } from 'net';
import { isValidSingleQuery } from './utils/validateQuery';
import type { QueryInput, QueryWithParams, DatabaseConfig, DateOrder, DialectConfig, AlterTableChanges, MetadataHeader, QueryResult, InsertInput, DataRow } from '../config/types';
import { isText } from '../config/groupings';
import { generateSafeConstraintName, isMetadataHeader, normalizeResultKeys, validateConfig, parseDatabaseMetaData } from '../helpers/utilities';
import { DEFAULTS, MAX_QUERY_ATTEMPTS } from "../config/defaults";
import { applyPendingPrimaryKeyFlags, compareMetaData } from "../helpers/metadata";
import type { AutoSQLHandler } from "./autosql";
import { setSSH } from '../helpers/ssh';
import { ABORTED, COMMIT_UNKNOWN, CONNECT_TIMEOUT, ConnectTimeoutError, LoadAbortedError, QueryAbortedError, SchemaLockTimeoutError, errorMessage } from '../errors';
import { LoadReport } from '../helpers/loadReport';
import { QueryStream, assertStreamOptions, limitRows, unlessGivenUp } from '../helpers/queryStream';
import type { QueryStreamOptions, ReadProgress, ServerLimits } from '../helpers/queryStream';

export function asQuery(query: QueryInput): QueryWithParams {
    return typeof query === "string" ? { query, params: [] } : query;
}

export interface AlterPlan { table: string; changes: AlterTableChanges; dropIndexes: QueryInput[]; isStagingTable: boolean; changesKey: boolean; }

/** mysql2 `code`, Postgres SQLSTATE, or SQL Server error number. */
export function driverErrorCode(err: unknown): string | undefined {
    if (typeof err !== "object" || err === null || !("code" in err)) return undefined;
    const code = err.code;
    if (typeof code === "string") return code !== "" ? code : undefined;
    if (typeof code === "number") return String(code);
    return undefined;
}

export function errorWithCode(message: string, code: string | undefined, cause?: unknown): Error {
    return Object.assign(new Error(message, cause === undefined ? undefined : { cause }), code === undefined ? {} : { code });
}

/** Anything unrecognised counts as a write: a wrong guess then fails a load instead of storing its rows twice. */
function canReplay(query: QueryWithParams): boolean {
    return query.replaySafe === true
        || /^\s*(select|create|alter|drop|truncate|rename)\b/i.test(query.query)
        || !/\b(insert|merge|replace|update|delete|call|exec|execute)\b/i.test(query.query);
}

function commitUnknownMessage(cause: string): string {
    return `The connection was lost before the database confirmed the write (${cause}), so the rows may or may not be stored. They were not sent again, because that could store them twice. Check the table before retrying.`;
}

/** Per key column: wraps an expression so that it compares the way the table's own column does. */
export type KeyComparisons = Record<string, (expression: string) => string>;

export type ArrayInsertBuilder = (rows: unknown[][]) => QueryInput | null;

/** True when every cell is null or a string that survives JSON and array encoding unchanged. */
export function isPlainTextBatch(rows: unknown[][]): boolean {
    return rows.every(row => row.every(cell => cell === null || (typeof cell === "string" && !cell.includes("\0") && cell.isWellFormed())));
}

export abstract class Database {
    protected connection: unknown = null;
    protected config: DatabaseConfig;
    public autoSQLHandler!: AutoSQLHandler;
    protected abstract getPermanentErrors(): Promise<string[]>;
    /** Whether the server itself refused, which settles that nothing was committed. False when in doubt. */
    protected abstract isServerRefusal(error: unknown): boolean;
    protected abstract readonly builders: QueryBuilders;
    // Per operation, so concurrent calls with different schemas don't race on shared config.
    private schemaContext = new AsyncLocalStorage<string>();
    // Per operation, so one load's detected separators don't leak into another's.
    private separatorContext = new AsyncLocalStorage<{ thousands: string; decimal: string }>();

    private reportContext = new AsyncLocalStorage<LoadReport>();
    private signalContext = new AsyncLocalStorage<AbortSignal | undefined>();
    private dateOrderContext = new AsyncLocalStorage<Record<string, DateOrder | null>>();

    constructor(config: DatabaseConfig) {
        this.config = validateConfig(config);
    }

    public getConfig() {
        const ctxSchema = this.schemaContext.getStore();
        const ctxSep = this.separatorContext.getStore();
        const columnDateOrders = this.dateOrderContext.getStore();
        const report = this.reportContext.getStore();
        if (ctxSchema === undefined && ctxSep === undefined && columnDateOrders === undefined && report === undefined) return this.config;
        const cfg = { ...this.config };
        // Helpers warn through the config's logger, so the report has to listen there too.
        if (report !== undefined) cfg.logger = { ...cfg.logger, warn: msg => { this.warn(msg); } };
        if (ctxSchema !== undefined) cfg.schema = ctxSchema;
        if (columnDateOrders !== undefined) cfg.columnDateOrders = columnDateOrders;
        if (ctxSep !== undefined) {
            cfg.thousandsSeparator = ctxSep.thousands;
            cfg.decimalSeparator = ctxSep.decimal;
        }
        return cfg;
    }

    public runWithSchema<T>(schema: string | undefined, fn: () => T): T {
        if (!schema) return fn();
        return this.schemaContext.run(schema, fn);
    }

    public runWithReport<T>(fn: (report: LoadReport) => T): T {
        const report = new LoadReport();
        return this.reportContext.run(report, () => fn(report));
    }

    public getReport(): LoadReport | undefined { return this.reportContext.getStore(); }

    public runWithSignal<T>(signal: AbortSignal | undefined, fn: () => T): T {
        return this.signalContext.run(signal, fn);
    }

    /** Asks the server to stop the statement running on `client`. Closing the connection instead would leave the statement
     * running, with its locks, until the server next writes to it. */
    protected abstract interrupt(client: unknown): void;

    /** On a connection of its own, and past the signal that caused it. */
    protected cancelStatement(query: string): void {
        void this.runWithSignal(undefined, () => this.runQuery({ query, params: [] }, 1));
    }

    private async abortable<T>(client: unknown, run: () => Promise<T>): Promise<T> {
        const signal = this.signalContext.getStore();
        if (!signal) return run();
        if (signal.aborted) throw new LoadAbortedError();
        const running = run();
        return new Promise<T>((resolve, reject) => {
            let fallback: NodeJS.Timeout | undefined;
            const stop = () => {
                this.interrupt(client);
                // Without the right to cancel, or a free connection to do it on, closing this one is all that's left.
                fallback = setTimeout(() => { this.destroyConnection(client); reject(new LoadAbortedError()); }, 2000);
            };
            signal.addEventListener("abort", stop, { once: true });
            // MySQL's SLEEP, among others, returns normally when cancelled, so success isn't enough to go on.
            running.then(value => { if (signal.aborted) reject(new LoadAbortedError()); else resolve(value); },
                (error: unknown) => { reject(signal.aborted ? new LoadAbortedError() : error as Error); })
                .finally(() => { clearTimeout(fallback); signal.removeEventListener("abort", stop); });
        });
    }

    /** A socket to `dialAddress`, set up as the drivers set up their own. */
    protected dial(defaultPort: number): Socket {
        return connect({ host: this.config.dialAddress, port: this.config.port || defaultPort, noDelay: true, keepAlive: true });
    }

    /** Only with `connectTimeoutMs`, so callers without it keep seeing the driver's own error. */
    protected connectError(error: unknown, timedOut: boolean): unknown {
        const limit = this.config.connectTimeoutMs;
        return timedOut && limit !== undefined ? new ConnectTimeoutError(limit, error) : error;
    }

    /** Drivers report a dropped idle connection as an "error" event, and Node ends the process if nothing listens for it. */
    protected ignoreLostConnection = (error: unknown): void => {
        this.warn(`A pooled database connection was lost: ${this.describe(error)} The next query opens a new one.`);
    };

    /** The database's own text can quote row values ("Duplicate entry 'ann@x.com'"). */
    protected describe(error: unknown): string {
        if (!this.config.redactErrors || error instanceof LoadAbortedError || error instanceof ConnectTimeoutError) return errorMessage(error);
        return `Database error ${driverErrorCode(error) ?? "without a code"}. Its message is hidden because redactErrors is on.`;
    }

    public runWithDateOrders<T>(orders: Record<string, DateOrder | null>, fn: () => T): T {
        return this.dateOrderContext.run(orders, fn);
    }

    public runWithSeparators<T>(separators: { thousands: string; decimal: string } | undefined, fn: () => T): T {
        if (!separators) return fn();
        return this.separatorContext.run(separators, fn);
    }

    public updateTableMetadata(table: string, metaData: MetadataHeader, type: "metaData" | "existingMetaData" = "metaData"): void {
        if (!this.config[type]) {
            this.config[type] = {};
        }

        this.config[type][table] = {
            ...this.config[type][table],
            ...metaData
        };
    }

    /** Where names without a schema go. Undefined on MySQL, where it is `database`. Throws if the database can't be reached. */
    public defaultSchema(): Promise<string | undefined> { return Promise.resolve(undefined); }

    public updateSchema(schema: string | undefined): void {
        this.config.schema = schema;
    }

    public log(msg: string): void { this.config.logger?.log?.(msg); }
    public warn(msg: string): void {
        this.reportContext.getStore()?.warn(msg);
        this.config.logger?.warn?.(msg);
    }
    public error(msg: string): void { this.config.logger?.error?.(msg); }

    /** Only single-column uniques: a repeated value breaks those for certain, but not a composite one. */
    protected async getDropDuplicatedUniquesQueries(table: string, columns: string[]): Promise<QueryInput[]> {
        const result = await this.runQuery(this.getUniqueIndexesQuery(table));
        if (!result.success || !result.results) {
            throw errorWithCode(`Failed to fetch unique indexes for table ${table}: ${result.error ?? "unknown error"}`, result.errorCode);
        }
        return result.results
            .map(row => normalizeResultKeys(row))
            .filter(row => columns.includes(row.columns as string))
            .map(row => this.getDropUniqueConstraintQuery(table, row.index_name as string));
    }

    /** autosql indexed the column while its values were short. Once they aren't, the database refuses the column or its rows.
     * Only indexes it named itself: one made by hand is not ours to drop. */
    private async getDropOutgrownIndexesQueries(table: string, changes: AlterTableChanges): Promise<QueryInput[]> {
        const limit = this.config.maxKeyLength ?? DEFAULTS.maxKeyLength;
        const outgrown = Object.entries(changes.modifyColumns).filter(([, { type, length }]) =>
            isText(type ?? "") && (type !== "varchar" || (length ?? 0) >= limit)).map(([column]) => column);
        if (outgrown.length === 0) return [];
        const found = await this.runQuery(this.builders.index.getUniqueIndexesQuery(table, undefined, this.getConfig().schema, false));
        if (!found.success) throw errorWithCode(`Failed to read the indexes of ${table}: ${found.error ?? "unknown error"}`, found.errorCode);
        const indexes = new Set((found.results ?? []).map(row => normalizeResultKeys(row)).map(row => `${String(row.index_name)}|${String(row.columns)}`));
        return outgrown.flatMap(column => {
            const name = generateSafeConstraintName(table, column, "index");
            if (!indexes.has(`${name}|${column}`)) return [];
            this.warn(`Dropping autosql's index on '${column}' in '${table}': its text is now too long to index.`);
            return [this.getDropUniqueConstraintQuery(table, name)];
        });
    }

    /** Otherwise a change held back by an opt-in flag that defaults to false would go unnoticed (R9). */
    protected warnBlockedSchemaChanges(table: string, changes: AlterTableChanges): void {
        if (changes.dropColumns.length && !this.config.deleteColumns) {
            this.warn(`Schema change not applied to '${table}': ${changes.dropColumns.length} column(s) would be dropped (${changes.dropColumns.join(", ")}) but 'deleteColumns' is off. Set deleteColumns: true to apply the drop, or leave it off to keep the columns.`);
        }
        if (changes.primaryKeyChanges.length && !this.config.updatePrimaryKey) {
            this.warn(`Schema change not applied to '${table}': a primary-key change is pending (${changes.primaryKeyChanges.join(", ")}) but 'updatePrimaryKey' is off. Set updatePrimaryKey: true to apply it.`);
        }
        if (changes.noLongerUnique.length && !this.config.dropUniqueConstraints) {
            this.warn(`Schema change not applied to '${table}': ${changes.noLongerUnique.length} column(s) (${changes.noLongerUnique.join(", ")}) now contain duplicate values that would require DROPPING their UNIQUE constraint, but 'dropUniqueConstraints' is off. The constraint is KEPT (the load may then fail on the duplicate rows); set dropUniqueConstraints: true to relax it.`);
        }
    }

    /** Only MySQL splits 3-byte `utf8` from 4-byte `utf8mb4`, so the base does nothing (R8). */
    public getCharsetUpgradeQueries(_table: string): Promise<QueryInput[]> {
        return Promise.resolve([]);
    }

    static create(config: DatabaseConfig): Database {
        const dialects: Record<string, new (config: DatabaseConfig) => Database> = {
            mysql: MySQLDatabase,
            pgsql: PostgresDatabase,
            sqlserver: SqlServerDatabase
        };

        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a plain-JS caller can omit sqlDialect
        const dialect = config.sqlDialect?.toLowerCase();
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- this is the runtime check for an unsupported dialect
        if (!dialects[dialect]) {
            throw new Error(`Unsupported SQL dialect: ${dialect}`);
        }

        return new dialects[dialect](config);
    }

    public getDialect() {
        return this.config.sqlDialect
    }

    public abstract getDialectConfig(): DialectConfig;

    public abstract establishDatabaseConnection(): Promise<void>;
    /** Checks a statement's syntax without leaving anything changed. */
    public async testQuery(queryOrParams: QueryInput): Promise<{ success: true }> {
        const { query } = asQuery(queryOrParams);
        if (!isValidSingleQuery(query, this.config.sqlDialect)) {
            throw new Error("Each query in the transaction must be a single statement.");
        }
        try {
            await this.checkSyntax(query);
            return { success: true };
        } catch (error) {
            this.error(`testQuery failed (${this.config.sqlDialect}): ${errorMessage(error)}`);
            throw error;
        }
    }
    protected abstract checkSyntax(query: string): Promise<void>;
    // With `client`, the query runs on that connection and does not release it: the transaction owner does.
    protected abstract executeQuery(queryOrParams: QueryInput, client?: unknown): Promise<{ rows: DataRow[]; affectedRows: number }>;
    // One pinned connection, because a transaction's statements must all run on it.
    protected abstract acquireConnection(): Promise<unknown>;
    protected abstract releaseConnection(client: unknown): void;
    // For a failed ROLLBACK: the next borrower must not get a connection in an aborted transaction (A24).
    protected abstract destroyConnection(client: unknown): void;

    public async establishConnection(): Promise<void> {
        let attempts = 0;
        const maxAttempts = MAX_QUERY_ATTEMPTS;
        let lastError: unknown;

        while (attempts < maxAttempts) {
            try {
                if (this.config.sshConfig) {
                    const { stream, sshClient } = await setSSH(this.config.sshConfig, this.config.logger);
                    this.config.sshStream = stream;
                    this.config.sshClient = sshClient;
                }
                await this.establishDatabaseConnection();
                return;
            } catch (error) {
                lastError = error;
                this.error(`Database connection attempt ${attempts + 1} failed: ${errorMessage(error)}`);

                // Otherwise each failed attempt leaks an SSH connection.
                if (this.config.sshClient) {
                    try { this.config.sshClient.end(); } catch { /* already closed / never connected */ }
                    this.config.sshClient = undefined;
                    this.config.sshStream = undefined;
                }

                const permanentErrors = await this.getPermanentErrors();
                if (permanentErrors.includes(driverErrorCode(error) ?? "")) {
                    this.error("Permanent error detected. Aborting retry.");
                    throw error;
                }

                attempts++;
                if (attempts < maxAttempts) {
                    await new Promise((res) => setTimeout(res, 1000));
                }
            }
        }

        if (lastError instanceof ConnectTimeoutError) throw lastError;
        throw errorWithCode(`Database connection failed after multiple attempts. Last error: ${this.describe(lastError)}`, driverErrorCode(lastError), lastError);
    }

    public async testConnection(): Promise<boolean> {
        try {
            const result = await this.runQuery({ query: "SELECT 1 AS solution;"});
            return result.success;
        } catch (error) {
            this.error(`Test connection failed: ${errorMessage(error)}`);
            return false;
        }
    }

    public async checkSchemaExists(schemaName: string | string[]): Promise<Record<string, boolean>> {
        const query = this.getCheckSchemaQuery(schemaName);
        const result = await this.runQuery(query);

        // A failed query can't tell whether the schema exists, and `false` could make a caller re-create it.
        if (!result.success) {
            throw errorWithCode(`checkSchemaExists: could not determine schema existence — ${result.error ?? "unknown error"}`, result.errorCode);
        }

        const resultsArray = result.results ?? [];

        if (Array.isArray(schemaName)) {
            return schemaName.reduce<Record<string, boolean>>((acc, db) => {
                acc[db] = resultsArray[0]?.[db] === 1;
                return acc;
            }, {});
        }

        return { [schemaName]: resultsArray[0]?.[schemaName] === 1 };
    }

    /** Throws with the driver code on `error.code`, so missing rights don't surface later as "schema not found". */
    public async createSchema(schemaName: string): Promise<Record<string, boolean>> {
        let result: QueryResult;
        try {
            result = await this.runQuery(this.getCreateSchemaQuery(schemaName));
        } catch (error) {
            throw errorWithCode(`Failed to create schema "${schemaName}": ${errorMessage(error)}`, driverErrorCode(error));
        }
        // runQuery reports a SQL error as success:false instead of throwing.
        if (!result.success) {
            const err: Error & { code?: string } = new Error(`Failed to create schema "${schemaName}": ${result.error ?? "unknown error"}${result.errorCode ? ` [${result.errorCode}]` : ""}`);
            if (result.errorCode) err.code = result.errorCode;
            throw err;
        }
        // Deprecated: `success` is kept for callers of the old `{ success: true }` return.
        return { [schemaName]: true, success: true };
    }

    public createTableQuery(table: string, headers: MetadataHeader): QueryInput[] {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a plain-JS caller can pass null headers
        if (!table || !headers || Object.keys(headers).length === 0) {
            throw new Error("Invalid table configuration: table name and headers are required.");
        }

        return this.getCreateTableQuery(table, headers);
    }

    public async alterTableQuery(table: string, oldHeaders: MetadataHeader, newHeaders: MetadataHeader): Promise<QueryInput[]> {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a plain-JS caller can pass null headers
        if (!table || !oldHeaders || !newHeaders) {
            throw new Error("Invalid table configuration: table name and headers are required.");
        }
    
        return this.getAlterTableQuery(table, oldHeaders, newHeaders);
    }

    public dropTableQuery(table: string): QueryInput {
        if (!table) {
            throw new Error("Invalid table configuration: table name is required.");
        }
    
        return this.getDropTableQuery(table);
    }

    // Without a pinned connection the statements could land on different ones and not be atomic.
    public async startTransaction(client: unknown): Promise<void> {
        if (!client) throw new Error("startTransaction requires a pinned connection; use runTransaction() for atomic transactions.");
        await this.executeQuery("START TRANSACTION;", client);
    }

    public async commit(client: unknown): Promise<void> {
        if (!client) throw new Error("commit requires a pinned connection; use runTransaction().");
        await this.executeQuery("COMMIT;", client);
    }

    public async rollback(client: unknown): Promise<void> {
        if (!client) throw new Error("rollback requires a pinned connection; use runTransaction().");
        await this.executeQuery("ROLLBACK;", client);
    }

    public async closeConnection(): Promise<{ success: boolean; error?: string }> {
        if (!this.connection)  return { success: true };

        try {
            const conn = this.connection as { end?: () => Promise<void> } | null;
            if (typeof conn?.end === "function") {
                await conn.end(); // only MySQL/PostgreSQL expose this
            }
            if (this.config.sshClient) {
                this.config.sshClient.end();
            }
            return { success: true };
        } catch (error) {
            return { success: false, error: error instanceof Error ? error.message : "Unknown error" };
        } finally {
            this.connection = undefined;        
            this.config.sshClient = undefined;
            this.config.sshStream = undefined;
        }
    }
    
    public async runQuery(queryOrParams: QueryInput, maxAttemptsOverride?: number): Promise<QueryResult> {
        // Non-idempotent callers pass 1: a retry after a dropped connection could insert the row twice (A15).
        const maxAttempts = maxAttemptsOverride ?? MAX_QUERY_ATTEMPTS;
        let attempts = 0;
        let _error: unknown;
        const start = new Date();
        let end: Date;

        const query = asQuery(queryOrParams);

        if (!isValidSingleQuery(query.query, this.config.sqlDialect)) {
            return { start, end: new Date(), duration: 0, success: false, error: "Multiple SQL statements detected. Use transactions instead." };
        }

        while (attempts < maxAttempts) {
            if (this.signalContext.getStore()?.aborted) {
                return { start, end: new Date(), duration: 0, success: false, error: new LoadAbortedError().message, errorCode: ABORTED };
            }
            try {
                const { rows, affectedRows } = await this.executeQuery(query);

                end = new Date();
                return {
                    start,
                    end,
                    duration: end.getTime() - start.getTime(),
                    affectedRows,
                    success: true,
                    results: rows
                };

            } catch (error) {
                const permanentErrors = await this.getPermanentErrors();
                const code = driverErrorCode(error);
                if (code !== undefined && permanentErrors.includes(code)) {
                    end = new Date();
                    return { start, end, duration: end.getTime() - start.getTime(), success: false, error: this.describe(error), errorCode: code };
                }
    
                attempts++;
                // Still no connection means establishConnection made its own three tries.
                if (error instanceof ConnectTimeoutError && !this.connection) attempts = maxAttempts;
                if (attempts < maxAttempts) {
                    await new Promise(res => setTimeout(res, 1000));
                } else {
                    _error = error;
                }
            }
        }
    
        end = new Date();
        return { start, end, duration: end.getTime() - start.getTime(), success: false, error: _error === undefined ? undefined : this.describe(_error), errorCode: driverErrorCode(_error) };
    }

    /** Reads a result in batches, without holding all of it in memory. In a read-only transaction, which SQL Server doesn't have:
     * there it is rolled back instead. Uses one connection until the loop ends, `break` included. */
    public queryStream(query: string, options: QueryStreamOptions = {}): QueryStream {
        assertStreamOptions(options, this.config.sqlDialect);
        if (!isValidSingleQuery(query, this.config.sqlDialect)) throw new Error("queryStream: only one SQL statement can be read.");
        return new QueryStream(progress => this.readInBatches({ query, params: options.params ?? [] }, options, progress));
    }

    private async *readInBatches(query: QueryWithParams, options: QueryStreamOptions, progress: ReadProgress): AsyncGenerator<DataRow[], void, undefined> {
        const deadline = options.timeoutMs === undefined ? undefined : AbortSignal.timeout(options.timeoutMs);
        const signal = AbortSignal.any([options.signal, deadline].filter(s => s !== undefined));
        const stopped = () => new QueryAbortedError(deadline?.aborted && !options.signal?.aborted ? options.timeoutMs : undefined);
        const throwIfStopped = () => { if (signal.aborted) throw stopped(); };
        throwIfStopped();

        const client = await this.beginRead(signal, stopped);
        let fallback: NodeJS.Timeout | undefined;
        // mysql2 says nothing to a query whose connection is closed here, so waiting for it would never end.
        let giveUp: (error: Error) => void = () => undefined;
        const gaveUp = new Promise<never>((_, reject) => { giveUp = reject; });
        gaveUp.catch(() => undefined);
        const stop = () => {
            this.interrupt(client);
            // As in abortable(): closing the connection is what's left if the server can't be asked, or doesn't answer.
            fallback = setTimeout(() => { this.destroyConnection(client); giveUp(new QueryAbortedError()); }, 2000);
        };
        signal.addEventListener("abort", stop, { once: true });
        const rows = this.readRows(client, query, options.batchSize ?? 1000);
        let clean = false;
        let restore: (() => Promise<void>) | undefined;
        try {
            if ([options.statementTimeoutMs, options.lockTimeoutMs, options.idleTimeoutMs, options.timeZone, ...Object.values(options.pgSettings ?? {}) as unknown[]].some(limit => limit !== undefined)) {
                restore = await Promise.race([this.setServerLimits(client, options), gaveUp]);
            }
            for await (const batch of unlessGivenUp(limitRows(rows, options, progress), gaveUp)) {
                throwIfStopped();
                yield batch;
                throwIfStopped();
            }
            throwIfStopped();
            clean = true;
        } catch (error) {
            throwIfStopped();
            throw errorWithCode(this.describe(error), driverErrorCode(error), this.config.redactErrors ? undefined : error);
        } finally {
            signal.removeEventListener("abort", stop);
            clearTimeout(fallback);
            await this.endRead(client, clean && !progress.truncated, restore);
        }
    }

    /** A connection whose read transaction failed to start, or is no longer waited for. */
    protected abandonRead(client: unknown, _starting: Promise<void> | undefined): void {
        this.destroyConnection(client);
    }

    /** Only connecting is tried again: once rows have been handed over, a second try would repeat them. A `signal` ends the wait at any
     * point: a connection whose transaction is being started is closed, and one still logging in is closed once it is open. */
    private async beginRead(signal: AbortSignal, stopped: () => Error): Promise<unknown> {
        let abort: () => void = () => undefined;
        const aborted = new Promise<never>((_, reject) => { abort = () => { reject(stopped()); }; });
        aborted.catch(() => undefined);
        signal.addEventListener("abort", abort, { once: true });
        try {
            for (let attempt = 1; ; attempt++) {
                let client: unknown;
                let starting: Promise<void> | undefined;
                let abandoned = false;
                // One that arrives after we've given up is closed, not left checked out.
                const opening = this.acquireConnection().then(opened => { if (abandoned) this.destroyConnection(opened); return opened; });
                try {
                    client = await Promise.race([opening, aborted]);
                    starting = this.startReadOnly(client);
                    starting.catch(() => undefined);
                    await Promise.race([starting, aborted]);
                    return client;
                } catch (error) {
                    abandoned = true;
                    opening.catch(() => undefined);
                    if (client) this.abandonRead(client, starting);
                    if (signal.aborted) throw stopped();
                    const permanent = (await this.getPermanentErrors()).includes(driverErrorCode(error) ?? "");
                    const connectedNever = error instanceof ConnectTimeoutError && !this.connection;
                    if (permanent || connectedNever || attempt >= MAX_QUERY_ATTEMPTS) {
                        throw errorWithCode(this.describe(error), driverErrorCode(error), this.config.redactErrors ? undefined : error);
                    }
                    await Promise.race([new Promise(resolve => setTimeout(resolve, 1000)), aborted]);
                }
            }
        } finally {
            signal.removeEventListener("abort", abort);
        }
    }

    private async endRead(client: unknown, readToEnd: boolean, restore?: () => Promise<void>): Promise<void> {
        try {
            if (!readToEnd) await this.discardRead(client);
            await restore?.();
            await this.rollback(client);
        } catch {
            this.destroyConnection(client);
            return;
        }
        this.releaseConnection(client);
    }

    protected async startReadOnly(client: unknown): Promise<void> {
        await this.executeQuery("START TRANSACTION READ ONLY;", client);
    }

    /** Inside the read transaction. Returns what puts the connection back as it was, if the rollback doesn't. */
    protected abstract setServerLimits(client: unknown, limits: ServerLimits): Promise<(() => Promise<void>) | undefined>;

    /** `fetchSize` is a hint. */
    protected abstract readRows(client: unknown, query: QueryWithParams, fetchSize: number): AsyncGenerator<DataRow, void, undefined>;

    /** Ends a read that stopped early. Throws if the connection can't be used again, and it is then closed. */
    protected abstract discardRead(client: unknown): Promise<void>;

    /** A lone INSERT/UPDATE must not qualify: runTransaction retries, so without COMMIT it could apply twice (A15). */
    protected canAutocommit(queries: QueryWithParams[]): boolean {
        // Every pending change can be blocked by its opt-in flag, which leaves nothing to commit.
        if (queries.every(q => !q.query.trim())) return true;
        return queries.length === 1
            && /^\s*(select|create|alter|drop|truncate|rename)\b/i.test(queries[0].query)
            && isValidSingleQuery(queries[0].query, this.config.sqlDialect);
    }

    protected executeAutocommit(query: QueryInput, client: unknown): Promise<{ rows: DataRow[]; affectedRows: number }> {
        return this.executeQuery(query, client);
    }

    /** Whether START to COMMIT can go to the server as one message. */
    protected canScriptTransaction(_queries: QueryWithParams[]): boolean { return false; }

    /** SQL to compare a stream's text keys with the table's. Only MySQL refuses to compare differing collations. */
    public getKeyComparisons(_table: string, _keys: string[]): Promise<KeyComparisons> { return Promise.resolve({}); }

    /** `committed: false` leaves the COMMIT to runTransaction. */
    protected executeTransactionScript(_queries: QueryWithParams[], _client: unknown): Promise<{ rows: DataRow[]; affectedRows: number; committed: boolean }> {
        return Promise.reject(new Error("executeTransactionScript is not supported by this dialect."));
    }

    public async runTransaction(queriesOrStrings: QueryInput[]): Promise<QueryResult> {
        const start = new Date();
        // Connect errors must come back as a QueryResult: callers rely on this never rejecting.
        try {
            if (!this.connection) {
                await this.establishConnection();
            }
        } catch (error) {
            const end = new Date();
            return { start, end, duration: end.getTime() - start.getTime(), success: false, error: errorMessage(error), errorCode: driverErrorCode(error) };
        }
        let end: Date;
        let _error: unknown;

        const queries = queriesOrStrings.map(asQuery);

        // A deadlock aborts the whole transaction, so retry all of it.
        // Except with DDL: MySQL commits before each DDL, so a retry would re-apply DML that already landed.
        const containsDDL = queries.some(q => /^\s*(create|alter|drop|truncate|rename)\b/i.test(q.query || ""));
        const maxAttempts = containsDDL ? 1 : MAX_QUERY_ATTEMPTS;
        const autocommit = this.canAutocommit(queries);
        const scripted = !autocommit && this.canScriptTransaction(queries);
        const replayable = queries.every(canReplay);
        let commitUnknown = false;

        for (let attempt = 1; attempt <= maxAttempts; attempt++) {
            let client: unknown;
            let rollbackFailed = false;
            let results: DataRow[] = [];
            let totalAffectedRows = 0;
            let commitSent = false;
            try {
                // Inside the try: pool exhaustion or an acquire timeout must also become a QueryResult, not a rejection (A16).
                client = await this.acquireConnection();
                if (scripted) {
                    let committed: boolean;
                    ({ rows: results, affectedRows: totalAffectedRows, committed } = await this.abortable(client, () => this.executeTransactionScript(queries, client)));
                    if (!committed) {
                        commitSent = true;
                        await this.commit(client);
                    }
                } else {
                    if (!autocommit) await this.startTransaction(client);

                    for (const query of queries) {
                        if (!query.query.trim()) continue;
                        const { rows, affectedRows } = autocommit
                            ? await this.abortable(client, () => this.executeAutocommit(query, client))
                            : await this.abortable(client, () => this.executeQuery(query, client));
                        if (query.uncounted) continue;
                        results = results.concat(rows);
                        totalAffectedRows += affectedRows || 0;
                    }

                    if (!autocommit) {
                        commitSent = true;
                        await this.commit(client);
                    }
                }
                end = new Date();
                return {
                    start,
                    end,
                    duration: end.getTime() - start.getTime(),
                    affectedRows: totalAffectedRows || results.length,
                    success: true,
                    results
                };
            } catch (error) {
                this.error(`Transaction error (attempt ${attempt}/${maxAttempts}): ${this.describe(error)}`);
                if (client && !autocommit) {
                    try {
                        await this.rollback(client);
                    } catch (rollbackError) {
                        rollbackFailed = true;
                        this.error(`Rollback failed: ${errorMessage(rollbackError)}`);
                    }
                }

                const lostCommit = commitSent && !this.isServerRefusal(error);
                // Sticky: a later attempt failing outright says nothing about whether the first one landed.
                commitUnknown ||= lostCommit && !queries.every(q => /^\s*(create|alter|drop|truncate|rename)\b/i.test(q.query));
                const permanentErrors = await this.getPermanentErrors();
                const code = driverErrorCode(error);
                const permanent = !lostCommit && code !== undefined && (code === ABORTED || permanentErrors.includes(code));
                if (permanent || (lostCommit && !replayable) || attempt >= maxAttempts) {
                    _error = error;
                    break;
                }
                await new Promise(res => setTimeout(res, 1000));
            } finally {
                if (client) {
                    // After a failed rollback the connection is still dirty, so don't return it to the pool (A24).
                    if (rollbackFailed) this.destroyConnection(client);
                    else this.releaseConnection(client);
                }
            }
        }

        end = new Date();
        return {
            start,
            end,
            duration: end.getTime() - start.getTime(),
            success: false,
            error: commitUnknown ? commitUnknownMessage(this.describe(_error)) : _error === undefined ? undefined : this.describe(_error),
            errorCode: commitUnknown ? COMMIT_UNKNOWN : driverErrorCode(_error)
        };
    }

    /** For the per-row fallback: one attempt and no BEGIN/COMMIT, so a lost reply leaves the row's fate unknown. */
    public async runWriteOnce(query: QueryWithParams): Promise<QueryResult> {
        const start = new Date();
        const failed = (error: string, errorCode?: string): QueryResult => {
            const end = new Date();
            return { start, end, duration: end.getTime() - start.getTime(), success: false, error, errorCode };
        };
        let client: unknown;
        try {
            client = await this.acquireConnection();
        } catch (error) {
            return failed(this.describe(error), driverErrorCode(error));
        }
        let lost = false;
        try {
            if (this.signalContext.getStore()?.aborted) throw new LoadAbortedError();
            const { rows, affectedRows } = await this.executeAutocommit(query, client);
            const end = new Date();
            return { start, end, duration: end.getTime() - start.getTime(), affectedRows, success: true, results: rows };
        } catch (error) {
            lost = !(error instanceof LoadAbortedError || error instanceof ConnectTimeoutError) && !this.isServerRefusal(error);
            return lost && !canReplay(query)
                ? failed(commitUnknownMessage(this.describe(error)), COMMIT_UNKNOWN)
                : failed(this.describe(error), driverErrorCode(error));
        } finally {
            if (lost) this.destroyConnection(client);
            else this.releaseConnection(client);
        }
    }

    public async runTransactionsWithConcurrency(queryGroups: QueryInput[][]): Promise<QueryResult[]> {
        // Callers expect one result per group, so a connect failure must not reject.
        try {
            if (!this.connection) {
                await this.establishConnection();
            }
        } catch (error) {
            const now = new Date();
            const msg = errorMessage(error);
            return queryGroups.map(() => ({ start: now, end: now, duration: 0, success: false, error: msg, errorCode: driverErrorCode(error) }));
        }
        const results: QueryResult[] = [];
        const running: Promise<void>[] = [];
        // Held schema locks pin connections, so using the full pool size would over-subscribe it (A25b).
        const poolSize = Math.max(1, this.getMaxConnections() - this.getHeldSchemaLockCount())

        let index = 0;
      
        const runNext = async () => {
          const i = index++;
          if (i >= queryGroups.length) return;
      
          this.log(`Running transaction for group #${i + 1}`);
          try {
            const result = await this.runTransaction(queryGroups[i]);
            results[i] = result;
          } catch (error) {
            results[i] = {
              start: new Date(),
              end: new Date(),
              duration: 0,
              success: false,
              error: errorMessage(error) || "Unknown error",
              errorCode: driverErrorCode(error)
            };
          }
      
          await runNext();
        };
      
        for (let i = 0; i < Math.min(poolSize, queryGroups.length); i++) {
          running.push(runNext());
        }
      
        await Promise.all(running);
      
        return results;
    }

    public async getTableMetaData(schema: string, table: string): Promise<MetadataHeader | null> {
        try {
            if (!this.connection) throw new Error("Database connection not established.");
    
            const existsQueryInput = this.getTableExistsQuery(schema, table);
            const exists = await this.runQuery(existsQueryInput);
            // runQuery doesn't throw, so a failed probe would otherwise pass silently as an absent table (A19).
            // The COUNT(*) key's casing varies by dialect, hence the first value below.
            if (!exists.success) {
                throw errorWithCode(`Failed to check whether ${schema}.${table} exists: ${exists.error ?? "unknown error"}`, exists.errorCode);
            }
            const countRow = exists.results?.[0];
            const tableExists = countRow ? Number(Object.values(countRow)[0] ?? 0) > 0 : false;
            if (!tableExists) return null;

            const metaQuery = this.getTableMetaDataQuery(schema, table);
            const result = await this.runQuery(metaQuery);
            if (!result.success || !result.results) {
                throw errorWithCode(`Failed to fetch metadata: ${result.error ?? "unknown error"}`, result.errorCode);
            }
    
            const parsedMetadata = parseDatabaseMetaData(result.results, this.getDialectConfig());
    
            if (!parsedMetadata) return null;
            if (typeof parsedMetadata === "object" && !Array.isArray(parsedMetadata)) {
                return parsedMetadata as MetadataHeader;
            }
    
            throw new Error("Unexpected metadata format: Multiple tables returned for a single-table query.");
        } catch (error) {
            this.error(`Error fetching table metadata: ${errorMessage(error)}`);
            // Null means there is no such table, and the caller would go on to create one.
            if (driverErrorCode(error) === CONNECT_TIMEOUT) throw error;
            return null;
        }
    }
    
    public abstract getCreateSchemaQuery(schemaName: string): QueryInput;
    /** The condition that finds a schema by its name, given as a literal. */
    protected schemaLookup(name: string): string {
        return `SELECT NULL FROM INFORMATION_SCHEMA.SCHEMATA WHERE SCHEMA_NAME = ${name}`;
    }

    public getCheckSchemaQuery(schemaName: string | string[]): QueryInput {
        const dialect = this.config.sqlDialect;
        const checks = [schemaName].flat().map(name =>
            `(CASE WHEN EXISTS (${this.schemaLookup(escapeLiteral(name, dialect))}) THEN 1 ELSE 0 END) AS ${escapeIdentifier(name, dialect)}`);
        return { query: `SELECT ${checks.join(", ")};`, params: [] };
    }

    /** Reads what the server needs to say before a table with these columns is written. */
    public prepareCreate(_headers: MetadataHeader): Promise<void> {
        return Promise.resolve();
    }

    public getCreateTableQuery(table: string, headers: MetadataHeader): QueryInput[] {
        return this.builders.table.getCreateTableQuery(table, headers, this.getConfig());
    }
    public getDropTableQuery(table: string): QueryInput { return this.builders.table.getDropTableQuery(table, this.getConfig().schema); }
    public getTableExistsQuery(schema: string, table: string): QueryInput { return this.builders.table.getTableExistsQuery(schema, table); }
    public getTableMetaDataQuery(schema: string, table: string): QueryInput { return this.builders.table.getTableMetaDataQuery(schema, table); }
    public getSplitTablesQuery(table: string): QueryInput { return this.builders.table.getSplitTablesQuery(table, this.getConfig().schema); }
    public getCreateTempTableQuery(table: string, stagingPrefix?: string): QueryInput {
        return this.builders.table.getCreateTempTableQuery(table, this.getConfig().schema, stagingPrefix);
    }

    public getPrimaryKeysQuery(table: string): QueryInput { return this.builders.index.getPrimaryKeysQuery(table, this.getConfig().schema); }
    public getForeignKeyConstraintsQuery(table: string): QueryInput { return this.builders.index.getForeignKeyConstraintsQuery(table, this.getConfig().schema); }
    public getViewDependenciesQuery(table: string): QueryInput { return this.builders.index.getViewDependenciesQuery(table, this.getConfig().schema); }
    public getDropPrimaryKeyQuery(table: string): QueryInput { return this.builders.index.getDropPrimaryKeyQuery(table, this.getConfig().schema); }
    public getAddPrimaryKeyQuery(table: string, primaryKeys: string[]): QueryInput {
        return this.builders.index.getAddPrimaryKeyQuery(table, primaryKeys, this.getConfig().schema);
    }
    public getDropUniqueConstraintQuery(table: string, indexName: string): QueryInput {
        return this.builders.index.getDropUniqueConstraintQuery(table, indexName, this.getConfig().schema);
    }
    public getUniqueIndexesQuery(table: string, column_name?: string): QueryInput {
        return this.builders.index.getUniqueIndexesQuery(table, column_name, this.getConfig().schema);
    }
    public getConstraintConflictQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, stagingPrefix?: string): QueryInput {
        return this.builders.index.generateConstraintConflictBreakdownQuery(table, structure, this.getConfig().schema, stagingPrefix);
    }

    public getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, insertType?: "UPDATE" | "INSERT"): QueryInput {
        return this.builders.insert.getInsertStatementQuery(tableOrInput, data, metaData, this.getConfig(), insertType);
    }
    /** `pkFilter` scopes the merge to one key, so it can share a transaction with that key's before-image. */
    public getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, insertType?: "UPDATE" | "INSERT", pkFilter?: DataRow): QueryInput {
        return this.builders.insert.getInsertFromStagingQuery(tableOrInput, metaData, this.getConfig(), insertType, pkFilter);
    }
    public getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, pkFilter?: DataRow): QueryInput {
        return this.builders.insert.getInsertChangedRowsToHistoryQuery(tableOrInput, metaData, this.getConfig(), pkFilter);
    }

    public async getAlterTableQuery(table: string, alterTableChangesOrOldHeaders: AlterTableChanges | MetadataHeader, newHeaders?: MetadataHeader): Promise<QueryInput[]> {
        // Staging tables are cloned without keys, so DROP/ADD PRIMARY KEY against one would fail.
        const isStagingTable = table.startsWith(this.getConfig().stagingPrefix ?? DEFAULTS.stagingPrefix);
        const mayChangeKey = (this.config.updatePrimaryKey ?? false) && !isStagingTable;
        let changes: AlterTableChanges;
        if (isMetadataHeader(alterTableChangesOrOldHeaders)) {
            if (!newHeaders) throw new Error("Missing new headers for ALTER TABLE query");
            const compared = compareMetaData(alterTableChangesOrOldHeaders, newHeaders, this.getDialectConfig(), this.config.logger);
            changes = compared.changes;
            // Only when the ALTER below runs: a blocked key change flagged primary in memory would make the next upsert
            // target a constraint the live table doesn't have.
            if (mayChangeKey) applyPendingPrimaryKeyFlags(compared.updatedMetaData, changes.primaryKeyChanges);
            this.updateTableMetadata(table, compared.updatedMetaData, "metaData");
        } else {
            changes = alterTableChangesOrOldHeaders;
        }

        if (!isStagingTable) this.warnBlockedSchemaChanges(table, changes);

        // Off by default (A10): the constraint stays and the load fails loud or diverts on the collision.
        const dropUniques = changes.noLongerUnique.length > 0 && this.getConfig().dropUniqueConstraints
            ? await this.getDropDuplicatedUniquesQueries(table, changes.noLongerUnique) : [];
        const dropIndexes = isStagingTable ? [] : await this.getDropOutgrownIndexesQueries(table, changes);
        return this.orderAlterQueries({ table, changes, dropIndexes: [...dropUniques, ...dropIndexes], isStagingTable, changesKey: mayChangeKey && changes.primaryKeyChanges.length > 0 });
    }

    /** The old key goes before the column changes, and the new one comes after them. No COMMIT in between: a failure after one
     * would leave the table with no primary key (A9). */
    protected orderAlterQueries({ table, changes, dropIndexes, changesKey }: AlterPlan): QueryInput[] | Promise<QueryInput[]> {
        return [
            ...(changesKey && changes.primaryKeyExistedBefore !== false ? [this.getDropPrimaryKeyQuery(table)] : []),
            ...dropIndexes,
            ...this.builders.table.getAlterTableQuery(table, changes, this.getConfig().schema, this.getConfig()),
            ...(changesKey ? [this.getAddPrimaryKeyQuery(table, changes.primaryKeyChanges)] : []),
        ];
    }

    public abstract getMaxConnections(): number;

    /** Whether a page of rows can be sent as arrays, instead of as one parameter for each value. */
    public takesArrays(): Promise<boolean> { return Promise.resolve(false); }

    /** Null when arrays can't give exactly the same result as the VALUES form. Only for plain INSERTs into staging. */
    public getArrayInsertBuilder(_table: string, _columns: string[], _rowCount: number): Promise<ArrayInsertBuilder | null> {
        return Promise.resolve(null);
    }

    /** Driver parameter limits, which override `insertStack`. */
    public getMaxRowsPerInsert(_columnCount: number): number { return Infinity; }

    /** Each held lock pins a connection that `runTransactionsWithConcurrency` must not count as free (A25b). */
    protected getHeldSchemaLockCount(): number { return 0; }

    /** Shared so the dialects' warnings can't drift apart. validateConfig already refuses `sshConfig` on SQL Server. */
    protected warnInsecureTlsAndTunnelConflict(ssl: unknown): void {
        if (ssl && typeof ssl === "object" && (ssl as { rejectUnauthorized?: boolean }).rejectUnauthorized === false) {
            this.config.logger?.warn?.("autosql: ssl.rejectUnauthorized is false — TLS certificate verification is DISABLED (use only for dev/self-signed).");
        }
        if (ssl && (this.config.sshConfig || this.config.sshStream)) {
            this.config.logger?.warn?.("autosql: both `ssl` and `sshConfig` are set — pick one encrypted path (direct TLS OR an SSH tunnel); TLS over an SSH stream is not a supported combination.");
        }
    }

    protected schemaLockTimeout(table: string, seconds: number): SchemaLockTimeoutError {
        return new SchemaLockTimeoutError(`Could not acquire schema lock for table '${table}' within ${seconds}s. `
            + `Another process may be modifying this table's schema. Increase schemaLockTimeout or retry later.`);
    }

    /** A connection that may still hold the lock is destroyed, not pooled: the server frees session locks when it closes. */
    protected async unlockSchema<T extends { release(): void }>(connections: Map<string, T>, table: string, unlock: (client: T) => Promise<unknown>): Promise<void> {
        const client = connections.get(table);
        if (!client) return;
        // Unregister before awaiting so a concurrent acquire/release can't see a half-torn-down entry.
        connections.delete(table);
        try {
            await unlock(client);
            client.release();
        } catch (error) {
            this.warn(`releaseSchemaLock: failed to release schema lock for '${table}'; destroying the connection so a lock-holding connection is not returned to the pool — ${errorMessage(error)}`);
            this.destroyConnection(client);
        }
    }

    /** Releases a stale entry first, or its pooled connection would leak. */
    protected registerSchemaLockConnection<T extends { release(): void }>(connections: Map<string, T>, table: string, client: T): void {
        const stale = connections.get(table);
        if (stale && stale !== client) stale.release();
        connections.set(table, client);
    }

    /** Releases `client` only if the map doesn't hold it, meaning the lock was never registered. */
    protected releaseSchemaLockConnectionOnError<T extends { release(): void }>(connections: Map<string, T>, table: string, client: T | undefined): void {
        if (client && connections.get(table) !== client) client.release();
    }

    /** Throws on failure so the caller can fall back to INSERT. Each row's values follow the order of `columns`. */
    public abstract bulkLoadRows(table: string, columns: string[], rows: unknown[][], header?: MetadataHeader): Promise<QueryResult>;

    /** Held until `releaseSchemaLock`, pinning a pool connection the whole time. */
    public abstract acquireSchemaLock(table: string, timeoutSeconds: number): Promise<void>;

    /** Safe to call when none is held. */
    public abstract releaseSchemaLock(table: string): Promise<void>;

    get autoSQL() {
        return this.autoSQLHandler.autoSQL.bind(this.autoSQLHandler);
    }

    get preview() {
        return this.autoSQLHandler.preview.bind(this.autoSQLHandler);
    }

    get autoCreateTable() {
        return this.autoSQLHandler.autoCreateTable.bind(this.autoSQLHandler);
    }

    get autoAlterTable() {
        return this.autoSQLHandler.autoAlterTable.bind(this.autoSQLHandler);
    }

    get fetchTableMetadata() {
        return this.autoSQLHandler.fetchTableMetadata.bind(this.autoSQLHandler);
    }

    get splitTableData() {
        return this.autoSQLHandler.splitTableData.bind(this.autoSQLHandler);
    }

    get autoInsertData() {
        return this.autoSQLHandler.autoInsertData.bind(this.autoSQLHandler);
    }

    get handleMetadata() {
        return this.autoSQLHandler.handleMetadata.bind(this.autoSQLHandler);
    }

    get autoConfigureTable() {
        return this.autoSQLHandler.autoConfigureTable.bind(this.autoSQLHandler);
    }

    get autoSQLChunked() {
        return this.autoSQLHandler.autoSQLChunked.bind(this.autoSQLHandler);
    }

    get openStream() {
        return this.autoSQLHandler.openStream.bind(this.autoSQLHandler);
    }
}

import { MySQLDatabase } from "./mysql";
import { PostgresDatabase } from "./pgsql";
import { SqlServerDatabase } from "./sqlserver";

export { MySQLDatabase, PostgresDatabase, SqlServerDatabase };