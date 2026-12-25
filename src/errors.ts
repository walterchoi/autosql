/** The connection dropped during COMMIT, so the rows may or may not be stored. Only a keyed upsert is retried by itself. */
export const COMMIT_UNKNOWN = 'AUTOSQL_COMMIT_UNKNOWN';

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
