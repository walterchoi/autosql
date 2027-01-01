import { SSL_UNSUPPORTED } from "../errors";
import crypto from "crypto";
import type { Pool, PoolClient, QueryResult as PgResult, Submittable } from "pg";
import type * as pg from "pg";
import { Database, asQuery, driverErrorCode, errorWithCode, isPlainTextBatch } from "./database";
import type { ArrayInsertBuilder } from "./database";
import { PGSQL_PERMANENT_ERRORS } from './permanentErrors/pgsql';
import type { QueryInput, QueryWithParams, DatabaseConfig, QueryResult, DataRow } from "../config/types";
import { PGSQL_CONFIG } from "./config/pgsqlConfig";
import { escapeIdentifier, qualify } from './utils/escape';
import { PostgresTableQueryBuilder } from "./queryBuilders/pgsql/tableBuilder";
import { PostgresIndexQueryBuilder } from "./queryBuilders/pgsql/indexBuilder";
import { PostgresInsertQueryBuilder } from "./queryBuilders/pgsql/insertBuilder";
import { AutoSQLHandler } from "./autosql";
import { serializeRowsToCopyText } from "../helpers/bulkLoad";
import { rowBytes } from "../helpers/queryStream";
import type { ServerLimits } from "../helpers/queryStream";
const DIALECT_CONFIG = PGSQL_CONFIG

const ARRAY_INSERT_MIN_ROWS = 300;

const FETCH_BYTES = 8 * 1024 * 1024;

export class PostgresDatabase extends Database {
    /** The protocol counts a statement's bound values in 16 bits. */
    public getMaxRowsPerInsert(columnCount: number): number {
        return Math.max(1, Math.floor(65_535 / Math.max(1, columnCount)));
    }

    protected readonly builders = { table: PostgresTableQueryBuilder, index: PostgresIndexQueryBuilder, insert: PostgresInsertQueryBuilder };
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

            const { dialAddress, host } = this.config;
            // pg takes the name for TLS from `host`, unless it is told.
            const ssl = this.config.ssl && dialAddress && dialAddress !== host
                ? { servername: host, ...(this.config.ssl === true ? {} : this.config.ssl) } : this.config.ssl;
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
                host: dialAddress ?? host,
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
            pool.on("connect", client => {
                // The first error is the reason; a plain "connection terminated" follows it.
                client.on("error", error => { if (!this.lost.has(client)) this.lost.set(client, error); });
            });
            this.connection = pool;
            return Promise.resolve();
        } catch (error) {
            return Promise.reject(error instanceof Error ? error : new Error(String(error)));
        }
    }

    private async checkout(): Promise<PoolClient> {
        if (!this.connection) await this.establishConnection();
        try {
            return await (this.connection as Pool).connect();
        } catch (error) {
            // pg gives this one no code.
            if (error instanceof Error && error.message === "The server does not support SSL connections") Object.assign(error, { code: SSL_UNSUPPORTED });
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
        const colList = columns.map(c => escapeIdentifier(c, "pgsql")).join(", ");
        // COPY needs one client for the whole stream.
        const client = await this.checkout();
        try {
            const stream: NodeJS.WritableStream = client.query(
                copyFrom(`COPY ${qualify(table, "pgsql", schema)} (${colList}) FROM STDIN`)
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
                throw this.schemaLockTimeout(table, timeoutSeconds);
            }
            this.registerSchemaLockConnection(this.schemaLockConnections, table, client);
        } catch (error) {
            this.releaseSchemaLockConnectionOnError(this.schemaLockConnections, table, client);
            throw error;
        }
    }

    public async releaseSchemaLock(table: string): Promise<void> {
        await this.unlockSchema(this.schemaLockConnections, table, client => client.query('SELECT pg_advisory_unlock($1, $2)', this.getLockKey(table)));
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

    protected async checkSyntax(query: string): Promise<void> {
        const client = await this.checkout();
        try {
            if (/^\s*(select|insert|update|delete)/i.test(query)) {
                await client.query(`PREPARE validate_stmt AS ${query}`);
                await client.query(`DEALLOCATE validate_stmt`);
            } else {
                // DDL can't be PREPAREd, so run it in a transaction and roll back.
                await client.query("BEGIN;");
                await client.query(query);
            }
        } finally {
            await client.query("ROLLBACK;").catch(() => undefined);
            client.release();
        }
    }

    protected acquireConnection(): Promise<PoolClient> { return this.checkout(); }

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
        const { query, params = [] } = asQuery(queryOrParams);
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

    protected async setServerLimits(client: PoolClient, { statementTimeoutMs, lockTimeoutMs, idleTimeoutMs, timeZone, pgSettings }: ServerLimits): Promise<undefined> {
        const settings = Object.entries({ statement_timeout: statementTimeoutMs, lock_timeout: lockTimeoutMs, idle_in_transaction_session_timeout: idleTimeoutMs, TimeZone: timeZone, ...pgSettings })
            .filter(([, value]) => value !== undefined);
        // `true` keeps each to this transaction, like SET LOCAL.
        await client.query(`SELECT ${settings.map((_, i) => `set_config($${i * 2 + 1}, $${i * 2 + 2}, true)`).join(", ")}`, settings.flatMap(([name, value]) => [name, String(value)]));
    }

    protected async *readRows(client: PoolClient, { query, params = [] }: QueryWithParams, fetchSize: number): AsyncGenerator<DataRow, void, undefined> {
        // With parameters or not, the server refuses a second statement in the extended protocol.
        await client.query({ text: `DECLARE _autosql_read NO SCROLL CURSOR FOR ${query}`, values: params, queryMode: "extended" } as pg.QueryConfig);
        // A fetch arrives whole, so its size follows the width of the rows seen so far.
        let next = Math.min(fetchSize, 50);
        for (;;) {
            // The server says why it closed the connection, such as idleTimeoutMs, before the next fetch finds it closed.
            const { rows } = await client.query<DataRow>(`FETCH ${next} FROM _autosql_read`).catch((error: unknown) => { throw this.lost.get(client) ?? error; });
            yield* rows;
            if (rows.length < next) return;
            const width = Math.max(1, ...rows.slice(-50).map(rowBytes));
            next = Math.max(1, Math.min(fetchSize, Math.floor(FETCH_BYTES / width)));
        }
    }

    // Rolling back closes the cursor.
    protected discardRead(): Promise<void> { return Promise.resolve(); }

    private currentSchema: string | undefined;
    private lost = new WeakMap<object, Error>();

    public async defaultSchema(): Promise<string | undefined> {
        if (this.currentSchema === undefined) {
            const found = await this.runQuery("SELECT current_schema() AS name");
            if (!found.success) throw errorWithCode(found.error ?? "unknown error", found.errorCode);
            this.currentSchema = (found.results?.[0]?.name as string | null | undefined) ?? undefined;
        }
        return this.currentSchema;
    }

    public takesArrays(): Promise<boolean> { return Promise.resolve(true); }

    public async getArrayInsertBuilder(table: string, columns: string[], rowCount: number): Promise<ArrayInsertBuilder | null> {
        // Costs a catalog lookup, so it only pays from a few statements up.
        if (rowCount < ARRAY_INSERT_MIN_ROWS) return null;
        const schema = this.getConfig().schema;
        const target = qualify(table, "pgsql", schema);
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
}
