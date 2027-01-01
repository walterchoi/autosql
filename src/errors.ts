/** Takes a bare `unknown`: no-base-to-string rejects String() on the type callers have narrowed to. */
export function errorMessage(error: unknown): string {
    return error instanceof Error ? error.message : String(error);
}

/** The connection dropped during COMMIT, so the rows may or may not be stored. Only a keyed upsert is retried by itself. */
export const COMMIT_UNKNOWN = 'AUTOSQL_COMMIT_UNKNOWN';

/** The caller's `signal` fired before the load was committed. */
export const ABORTED = 'AUTOSQL_ABORTED';

/** Postgres only: `ssl` was asked for and the server offers none. MySQL's driver has its own code, `HANDSHAKE_NO_SSL_SUPPORT`. */
export const SSL_UNSUPPORTED = 'AUTOSQL_SSL_UNSUPPORTED';

/** No connection within `connectTimeoutMs`. Nothing was sent, so the call is safe to repeat. */
export const CONNECT_TIMEOUT = 'AUTOSQL_CONNECT_TIMEOUT';

/** `cause` is the driver's own error. */
export class ConnectTimeoutError extends Error {
    readonly code = CONNECT_TIMEOUT;
    constructor(ms: number, cause: unknown) {
        super(`Could not connect to the database within ${ms} ms (connectTimeoutMs). Check the host, the port and any firewall in between.`, { cause });
        this.name = 'ConnectTimeoutError';
    }
}

export class LoadAbortedError extends Error {
    readonly code = ABORTED;
    constructor() {
        super('The load was aborted by its signal. Rows not yet committed were rolled back.');
        this.name = 'LoadAbortedError';
    }
}

/** A `queryStream` stopped by its `signal` or `timeoutMs`. */
export class QueryAbortedError extends Error {
    readonly code = ABORTED;
    constructor(timeoutMs?: number) {
        super(timeoutMs === undefined ? 'The query was stopped by its signal.' : `The query was stopped because it took longer than ${timeoutMs} ms (timeoutMs).`);
        this.name = 'QueryAbortedError';
    }
}

/** With `onKeyCollision: 'error'`. Carries no key value, which may be personal data. */
export class KeyCollisionError extends Error {
    readonly code = 'AUTOSQL_KEY_COLLISION';
    constructor(table: string, clashes: number) {
        super(`${clashes} key(s) going into '${table}' differ from another key only in case, accents or trailing spaces. The database treats them as the same key, so one row would replace the other. Nothing was written.`);
        this.name = 'KeyCollisionError';
    }
}

/** No row has a value for part of the table's key. Nothing was written. */
export class MissingKeyError extends Error {
    readonly code = 'AUTOSQL_MISSING_KEY';
    constructor(message: string) {
        super(message);
        this.name = 'MissingKeyError';
    }
}

/** A date such as 03/04/2026 that could be day first or month first, or that doesn't fit `dateOrder`. */
export class DateOrderError extends Error {
    readonly code = 'AUTOSQL_DATE_ORDER';
    constructor(message: string, readonly columns: string[] = []) {
        super(message);
        this.name = 'DateOrderError';
    }
}

/** Some rows couldn't be stored, and there was nowhere else to put them. **The other rows are stored.** */
export class RowsRefusedError extends Error {
    readonly code = 'AUTOSQL_ROWS_REFUSED';
    /** `affectedRows`: counted by the database, as for a load that succeeds. */
    constructor(message: string, readonly refusedRows: number, public affectedRows: number) {
        super(message);
        this.name = 'RowsRefusedError';
    }
}

/** What a failed load did store. */
export function savedBeforeFailure(error: unknown): { affectedRows: number; refusedRows?: number; dateColumns?: string[] } {
    if (error instanceof DateOrderError) return { affectedRows: 0, dateColumns: error.columns };
    if (error instanceof RowsRefusedError) return { affectedRows: error.affectedRows, refusedRows: error.refusedRows };
    const { affectedRows } = (error ?? {}) as { affectedRows?: unknown };
    return { affectedRows: typeof affectedRows === "number" ? affectedRows : 0 };
}

/** Another writer holds the lock for this table. Retry, or raise `schemaLockTimeout`. */
export class SchemaLockTimeoutError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'SchemaLockTimeoutError';
    }
}

/** Only thrown with `strictDriftDetection: true`; otherwise drift is a warning. */
export class SchemaDriftError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'SchemaDriftError';
    }
}

const KEY_ERROR_INDEX_PREVIEW = 10;

function describeRowIndexes(rowIndexes: number[]): string {
    const shown = rowIndexes.slice(0, KEY_ERROR_INDEX_PREVIEW).join(", ");
    return rowIndexes.length > KEY_ERROR_INDEX_PREVIEW ? `${shown}, … (${rowIndexes.length} rows)` : shown;
}

/** Carries no key value, which may be personal data. `rowIndexes` index the array passed to that call.
 * `autoSQL` returns it as `QueryResult.keyError` instead of throwing. */
export class DuplicateKeyError extends Error {
    readonly code = 'AUTOSQL_DUPLICATE_KEY';
    constructor(readonly keyColumns: string[], readonly rowIndexes: number[]) {
        super(`${rowIndexes.length} rows share a duplicate primary key on column(s) ${keyColumns.join(", ")} (row indexes ${describeRowIndexes(rowIndexes)}). Key values are not shown.`);
        this.name = 'DuplicateKeyError';
    }
}

/** Carries no key value, which may be personal data. `rowIndexes` index the array passed to that call.
 * `autoSQL` returns it as `QueryResult.keyError` instead of throwing. */
export class NullKeyError extends Error {
    readonly code = 'AUTOSQL_NULL_KEY';
    constructor(readonly keyColumns: string[], readonly rowIndexes: number[]) {
        super(`${rowIndexes.length} rows have a null or blank value in primary-key column(s) ${keyColumns.join(", ")} (row indexes ${describeRowIndexes(rowIndexes)}). Values are not shown.`);
        this.name = 'NullKeyError';
    }
}
