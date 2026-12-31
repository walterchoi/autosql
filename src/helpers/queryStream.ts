import type { DataRow, supportedDialects } from "../config/types";

export interface QueryStreamOptions {
    params?: unknown[];
    /** Rows in each batch, default 1000. A batch also ends once it holds about 8 MB. */
    batchSize?: number;
    /** Stop after this many rows, and set `truncated`. */
    maxRows?: number;
    /** Stop before the rows read exceed about this many bytes, and set `truncated`. The first row is always returned. */
    maxBytes?: number;
    /** For the whole read, including the time your own code takes between batches. */
    timeoutMs?: number;
    signal?: AbortSignal;
    /** Kept by the server, so it still ends the query if this process dies. On Postgres it limits each batch, so set `timeoutMs` too.
     * Not on SQL Server, which has no such limit. */
    statementTimeoutMs?: number;
    /** How long the server waits for a lock. MySQL and MariaDB count whole seconds, rounded up. */
    lockTimeoutMs?: number;
    /** How long the server waits for you between batches. Not on SQL Server. */
    idleTimeoutMs?: number;
    /** The session's time zone, such as `UTC` or `+10:00`. Not on SQL Server, whose sessions have none. */
    timeZone?: string;
    /** Postgres only: how values are written as text, which a server or a login can have changed. */
    pgSettings?: PgReadSettings;
}

export interface PgReadSettings {
    /** 1 or more gives floats their exact value, the default since Postgres 12. */
    extra_float_digits?: number;
    IntervalStyle?: "postgres" | "postgres_verbose" | "sql_standard" | "iso_8601";
    /** Such as `ISO, YMD`. Only `ISO` is taken: the driver misreads dates in the other styles. */
    DateStyle?: "ISO" | "ISO, YMD" | "ISO, MDY" | "ISO, DMY";
    bytea_output?: "hex" | "escape";
}

const PG_SETTINGS: { [name in keyof Required<PgReadSettings>]: (string | number)[] } = {
    extra_float_digits: [0, 1, 2, 3],
    IntervalStyle: ["postgres", "postgres_verbose", "sql_standard", "iso_8601"],
    DateStyle: ["ISO", "ISO, YMD", "ISO, MDY", "ISO, DMY"],
    bytea_output: ["hex", "escape"],
};

/** The options that the server itself keeps to. */
export type ServerLimits = Pick<QueryStreamOptions, "statementTimeoutMs" | "lockTimeoutMs" | "idleTimeoutMs" | "timeZone" | "pgSettings">;

const MAX_SERVER_MS = 2_147_483_647;

export interface ReadProgress { rowCount: number; byteCount: number; truncated: boolean; }

/** `for await` gives arrays of rows. The counts are final once the loop ends. It can be read once. */
export class QueryStream implements AsyncIterable<DataRow[]>, Readonly<ReadProgress> {
    private progress: ReadProgress = { rowCount: 0, byteCount: 0, truncated: false };
    private started = false;

    constructor(private readonly read: (progress: ReadProgress) => AsyncGenerator<DataRow[], void, undefined>) {}

    get rowCount(): number { return this.progress.rowCount; }
    get byteCount(): number { return this.progress.byteCount; }
    /** True if `maxRows` or `maxBytes` left rows out. */
    get truncated(): boolean { return this.progress.truncated; }

    [Symbol.asyncIterator](): AsyncGenerator<DataRow[], void, undefined> {
        if (this.started) throw new Error("A query stream can only be read once. Call queryStream() again.");
        this.started = true;
        return this.read(this.progress);
    }
}

export function assertStreamOptions(options: QueryStreamOptions, dialect?: supportedDialects): void {
    for (const name of ["batchSize", "maxRows", "maxBytes", "timeoutMs", "statementTimeoutMs", "lockTimeoutMs", "idleTimeoutMs"] as const) {
        const value = options[name];
        if (value !== undefined && (!Number.isInteger(value) || value < 1)) throw new Error(`queryStream: ${name} must be a positive whole number.`);
    }
    for (const name of ["statementTimeoutMs", "lockTimeoutMs", "idleTimeoutMs"] as const) {
        if ((options[name] ?? 0) > MAX_SERVER_MS) throw new Error(`queryStream: ${name} can't be more than ${MAX_SERVER_MS}.`);
    }
    if (options.timeZone !== undefined && !/^[A-Za-z0-9_+\-:/]{1,64}$/.test(options.timeZone)) throw new Error("queryStream: timeZone must be a name such as 'UTC' or an offset such as '+10:00'.");
    for (const [name, value] of Object.entries(options.pgSettings ?? {}) as [keyof PgReadSettings, string | number | undefined][]) {
        if (dialect !== undefined && dialect !== "pgsql") throw new Error("queryStream: pgSettings is for Postgres only.");
        // Never any setting: a caller could pass on a name such as `role`.
        const allowed = Object.hasOwn(PG_SETTINGS, name) ? PG_SETTINGS[name] : undefined;
        if (!allowed) throw new Error(`queryStream: pgSettings takes ${Object.keys(PG_SETTINGS).join(", ")}, not ${name}.`);
        if (value !== undefined && !allowed.includes(value)) throw new Error(`queryStream: pgSettings.${name} must be one of ${allowed.join(" / ")}.`);
    }
    // Ignoring one would leave the caller believing that the server is protected.
    for (const name of ["statementTimeoutMs", "idleTimeoutMs", "timeZone"] as const) {
        if (dialect === "sqlserver" && options[name] !== undefined) throw new Error(`queryStream: SQL Server has no ${name}.${name === "timeZone" ? "" : " Use timeoutMs, which cancels the query from here."}`);
    }
}

/** Roughly what a row costs in memory. Long text and binary make up nearly all of it. */
export function rowBytes(row: DataRow): number {
    let bytes = 0;
    for (const value of Object.values(row) as unknown[]) {
        if (typeof value === "string") bytes += Buffer.byteLength(value);
        else if (Buffer.isBuffer(value)) bytes += value.length;
        else if (value !== null && typeof value === "object" && !(value instanceof Date)) bytes += Buffer.byteLength(JSON.stringify(value));
        else bytes += 8;
    }
    return bytes;
}

const BATCH_BYTES = 8 * 1024 * 1024;

/** Regroups rows into batches and applies the limits. */
export async function* limitRows(rows: AsyncIterable<DataRow>, options: QueryStreamOptions, progress: ReadProgress): AsyncGenerator<DataRow[], void, undefined> {
    const { batchSize = 1000, maxRows = Infinity, maxBytes = Infinity } = options;
    let batch: DataRow[] = [], batchBytes = 0;
    for await (const row of rows) {
        const bytes = rowBytes(row);
        if (progress.rowCount >= maxRows || (progress.rowCount > 0 && progress.byteCount + bytes > maxBytes)) {
            progress.truncated = true;
            break;
        }
        batch.push(row);
        batchBytes += bytes;
        progress.rowCount++;
        progress.byteCount += bytes;
        if (batch.length >= batchSize || batchBytes >= BATCH_BYTES) {
            yield batch;
            batch = [];
            batchBytes = 0;
        }
    }
    if (batch.length > 0) yield batch;
}

/** Ends with `gaveUp`'s error even if the next batch never comes. */
export async function* unlessGivenUp<T>(batches: AsyncGenerator<T, void, undefined>, gaveUp: Promise<never>): AsyncGenerator<T, void, undefined> {
    let waiting = false;
    try {
        for (;;) {
            waiting = true;
            const next = await Promise.race([batches.next(), gaveUp]);
            waiting = false;
            if (next.done) return;
            yield next.value;
        }
    } finally {
        // While a batch is still awaited, return() would wait for it too.
        const ended = batches.return();
        if (waiting) ended.catch(() => undefined); else await ended;
    }
}
