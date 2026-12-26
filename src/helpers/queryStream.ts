import type { DataRow } from "../config/types";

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
}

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

export function assertStreamOptions(options: QueryStreamOptions): void {
    for (const name of ["batchSize", "maxRows", "maxBytes", "timeoutMs"] as const) {
        const value = options[name];
        if (value !== undefined && (!Number.isInteger(value) || value < 1)) throw new Error(`queryStream: ${name} must be a positive whole number.`);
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
