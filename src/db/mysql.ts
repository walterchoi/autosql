import crypto from "crypto";
import { Readable } from "stream";
import type { ResultSetHeader, FieldPacket, PoolConnection, Pool, RowDataPacket } from "mysql2/promise";
import type * as mysql2 from "mysql2/promise";
import { Database, asQuery, driverErrorCode, errorWithCode } from "./database";
import type { AlterPlan, KeyComparisons } from "./database";
import { explainRefusedUpsert } from "./queryBuilders/mysql/upsertTail";
import { MYSQL_PERMANENT_ERRORS } from './permanentErrors/mysql';
import type { QueryInput, QueryWithParams, DatabaseConfig, QueryResult, DataRow, MetadataHeader } from "../config/types";
import { unlessGivenUp } from "../helpers/queryStream";
import type { ServerLimits } from "../helpers/queryStream";
import { serializeRowsToCopyText } from "../helpers/bulkLoad";
import { MYSQL_CONFIG } from "./config/mysqlConfig";
import { isValidSingleQuery } from './utils/validateQuery';
import { assertSafeTypeToken, escapeIdentifier, qualify } from './utils/escape';
import { MySQLTableQueryBuilder, isRequiredTime, withOptionalTimes } from "./queryBuilders/mysql/tableBuilder";
import { MySQLIndexQueryBuilder } from "./queryBuilders/mysql/indexBuilder";
import { columnsToRelax } from "./queryBuilders/shared/insertBuilderShared";
import { MySQLInsertQueryBuilder } from "./queryBuilders/mysql/insertBuilder";
import { errorMessage } from "../errors";
import { AutoSQLHandler } from "./autosql";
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
    protected readonly builders = { table: MySQLTableQueryBuilder, index: MySQLIndexQueryBuilder, insert: MySQLInsertQueryBuilder };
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
                // mysql2 rejects `ssl: true`, and unless asked accepts a trusted certificate that belongs to another host.
                ...(ssl ? { ssl: ssl === true ? { verifyIdentity: true } : { ...ssl, verifyIdentity: ssl.verifyIdentity ?? true } } : {}),
                ...(this.config.allowPublicKeyRetrieval !== undefined ? { allowPublicKeyRetrieval: this.config.allowPublicKeyRetrieval } : {}),
                ...(this.config.sshStream ? { stream: this.config.sshStream } : this.config.dialAddress ? { stream: () => this.dial(3306) } : {})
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
        if (!this.connection) await this.establishConnection();
        try {
            return await (this.connection as Pool).getConnection();
        } catch (error) {
            const code = driverErrorCode(error);
            // By message: mysql2 replaces Node's code with its own for every TLS failure.
            if (errorMessage(error).includes("does not match certificate's altnames")) {
                throw errorWithCode(`${errorMessage(error)} Set \`host\` to a name on the certificate (add \`dialAddress\` to connect to an IP address).`, "ERR_TLS_CERT_ALTNAME_INVALID", error);
            }
            throw this.connectError(error, code === "ETIMEDOUT");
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
        if (rows.length === 0) {
            return { start, end: new Date(), duration: 0, success: true, affectedRows: 0 };
        }
        const schema = this.getConfig().schema;
        const colList = columns.map(c => escapeIdentifier(c, "mysql")).join(", ");
        const body = serializeRowsToCopyText(rows);
        const client = await this.checkout();
        try {
            // Must match serializeRowsToCopyText's format; utf8mb4 so 4-byte characters load intact.
            const sql =
                `LOAD DATA LOCAL INFILE 'autosql-bulk' INTO TABLE ${qualify(table, "mysql", schema)} ` +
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
        let client: PoolConnection | undefined;
        try {
            client = await this.checkout();
            const [rows] = await client.query<RowDataPacket[]>('SELECT GET_LOCK(?, ?) AS acquired', [lockKey, timeoutSeconds]);
            const acquired: unknown = rows[0]?.acquired;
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
        await this.unlockSchema(this.schemaLockConnections, table, client => client.query('SELECT RELEASE_LOCK(?)', [MySQLDatabase.schemaLockKey(table)]));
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

    /** MySQL with explicit_defaults_for_timestamp off gives a required TIMESTAMP a default of its own, and refuses the one it gives a
     * second: such a column is created optional there, so a missing time is null. MariaDB takes the default autosql writes. */
    private makesUpTimes?: boolean;

    public async prepareCreate(headers: MetadataHeader): Promise<void> {
        if (Object.entries(headers).some(([name, column]) => isRequiredTime(name, column))) await this.readTimestampSetting();
    }

    private async readTimestampSetting(): Promise<boolean> {
        if (this.makesUpTimes === undefined) {
            // SHOW, because reading a variable that a later server has dropped is an error.
            const found = await this.runQuery("SHOW VARIABLES WHERE Variable_name IN ('explicit_defaults_for_timestamp', 'version')");
            if (!found.success) throw errorWithCode(`Failed to read the server's timestamp setting: ${found.error ?? "unknown error"}`, found.errorCode);
            const values = Object.fromEntries((found.results ?? []).map(row => [String(row.Variable_name), String(row.Value)]));
            this.makesUpTimes = values.explicit_defaults_for_timestamp === "OFF" && !/mariadb/i.test(values.version);
        }
        return this.makesUpTimes;
    }

    public getCreateTableQuery(table: string, headers: MetadataHeader): QueryInput[] {
        return super.getCreateTableQuery(table, this.makesUpTimes ? withOptionalTimes(headers) : headers);
    }

    protected async checkSyntax(query: string): Promise<void> {
        const client = await this.checkout();
        try {
            // PREPARE validates syntax without executing.
            await client.query(`PREPARE stmt FROM ?`, [query]);
            await client.query(`DEALLOCATE PREPARE stmt`);
        } finally {
            client.release();
        }
    }

    protected acquireConnection(): Promise<PoolConnection> { return this.checkout(); }

    protected releaseConnection(client: PoolConnection): void {
        client.release();
    }

    protected interrupt(client: PoolConnection): void { this.cancelStatement(`KILL QUERY ${client.threadId}`); }

    protected destroyConnection(client: PoolConnection): void {
        // Never return it to the pool: after a failed rollback the connection may be dirty (A24).
        try { client.destroy(); } catch { /* already broken */ }
    }

    protected async executeQuery(queryOrParams: QueryInput, client?: PoolConnection): Promise<{ rows: DataRow[]; affectedRows: number }> {
        const pinned = !!client;
        let conn: PoolConnection | null = client ?? null;
        const { query, params = [] } = asQuery(queryOrParams);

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

    /** These outlive the transaction, and the connection goes back to the pool. */
    protected async setServerLimits(client: PoolConnection, { statementTimeoutMs, lockTimeoutMs, idleTimeoutMs, timeZone }: ServerLimits): Promise<() => Promise<void>> {
        const { rows: [{ version }] } = await this.executeQuery("SELECT VERSION() AS version", client);
        const mariaDb = /mariadb/i.test(String(version));
        const seconds = (ms: number | undefined) => ms === undefined ? undefined : Math.ceil(ms / 1000);
        const wanted = Object.entries({
            ...(mariaDb ? { max_statement_time: statementTimeoutMs === undefined ? undefined : statementTimeoutMs / 1000 } : { max_execution_time: statementTimeoutMs }),
            // For the table itself, and for its rows if the query locks them.
            lock_wait_timeout: seconds(lockTimeoutMs),
            innodb_lock_wait_timeout: seconds(lockTimeoutMs),
            net_write_timeout: seconds(idleTimeoutMs),
            // Named zones, UTC included, need tables that many servers never loaded.
            time_zone: timeZone !== undefined && /^(utc|etc\/utc|gmt|z)$/i.test(timeZone) ? "+00:00" : timeZone,
        }).filter((setting): setting is [string, string | number] => setting[1] !== undefined);
        const names = wanted.map(([name]) => name);
        const { rows: [before] } = await this.executeQuery(`SELECT ${names.map(name => `@@SESSION.${name} AS ${name}`).join(", ")}`, client);
        // In one statement, all of them are set or none.
        const set = async (values: unknown[]) => { await this.executeQuery({ query: `SET ${names.map(name => `SESSION ${name} = ?`).join(", ")}`, params: values }, client); };
        await set(wanted.map(([, value]) => value));
        return () => set(names.map((name): unknown => name === "time_zone" ? before[name] : Number(before[name])));
    }

    protected async *readRows(client: PoolConnection, { query, params = [] }: QueryWithParams): AsyncGenerator<DataRow, void, undefined> {
        // Only the callback connection underneath can stream. It stops reading the socket while nobody takes rows.
        const raw = (client as unknown as { connection: { stream: NodeJS.EventEmitter; query(sql: string, values: unknown[]): { stream(options: object): AsyncIterable<DataRow> } } }).connection;
        // mysql2 doesn't tell a query being read that the server hung up, so the read would wait for ever.
        let hungUp: () => void = () => undefined;
        const lost = new Promise<never>((_, reject) => {
            hungUp = () => { reject(errorWithCode("The server closed the connection during the read. It does so when you take longer between batches than idleTimeoutMs, or than its own net_write_timeout.", "PROTOCOL_CONNECTION_LOST")); };
        });
        lost.catch(() => undefined);
        const socket = raw.stream;
        socket.once("close", hungUp);
        async function* rows(): AsyncGenerator<DataRow, void, undefined> { yield* raw.query(query, params).stream({ highWaterMark: 100 }); }
        try {
            yield* unlessGivenUp(rows(), lost);
        } catch (error) {
            // MariaDB's number for statementTimeoutMs, which mysql2 has no name for.
            if (error instanceof Error && (error as { errno?: number }).errno === 1969) throw Object.assign(error, { code: "ER_STATEMENT_TIMEOUT" });
            throw error;
        } finally {
            socket.removeListener("close", hungUp);
        }
    }

    // The server keeps sending the rest of the result, and the protocol has no way to refuse it.
    protected discardRead(): Promise<void> { return Promise.reject(new Error("The rest of the result was not read.")); }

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

    protected async orderAlterQueries({ table, changes, dropIndexes, changesKey }: AlterPlan): Promise<QueryInput[]> {
        const queries = [...dropIndexes, ...this.builders.table.getAlterTableQuery(table, changes, this.getConfig().schema, this.getConfig())];
        const relaxed = columnsToRelax(changes, this.getConfig());
        if (relaxed.length > 0) {
            const found = await this.runQuery(MySQLTableQueryBuilder.getColumnDefinitionsQuery(this.getConfig().schema ?? this.getConfig().database ?? "", table));
            if (!found.success) throw errorWithCode(`Failed to read column definitions of ${table}: ${found.error ?? "unknown error"}`, found.errorCode);
            // A generated column is never supplied, so a load without it isn't missing anything.
            const definitions = (found.results ?? []).filter(d => relaxed.includes(String(d.name)) && !/(VIRTUAL|STORED) GENERATED/i.test(String(d.extra)));
            if (definitions.length > 0) queries.push(MySQLTableQueryBuilder.getDropNotNullQuery(table, definitions, this.getConfig().schema, changes.dropColumns, await this.readTimestampSetting()));
        }
        if (changesKey) {
            const add = this.getAddPrimaryKeyQuery(table, changes.primaryKeyChanges) as QueryWithParams;
            // One statement, because MySQL can't roll back DDL: a refused new key would leave the table without any.
            // `DROP PRIMARY KEY` has no `IF EXISTS` and errors on a table with no key.
            queries.push(changes.primaryKeyExistedBefore === false ? add : { ...add, query: add.query.replace(" ADD PRIMARY KEY ", " DROP PRIMARY KEY, ADD PRIMARY KEY ") });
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
        return [{
            query: `ALTER TABLE ${qualify(table, "mysql", schema)} CONVERT TO CHARACTER SET ${targetCharset} COLLATE ${targetCollate};`,
            params: [],
        }];
    }

}