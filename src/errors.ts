/**
 * `useSchemaLock: true` and the per-table advisory lock wasn't acquired within `schemaLockTimeout`:
 * another writer holds it for schema inference or DDL on the same table. Retry, or raise the timeout.
 */
export class SchemaLockTimeoutError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'SchemaLockTimeoutError';
    }
}

/**
 * `strictDriftDetection: true` and the live schema checksum does not match the last one recorded in
 * the schema history table.
 */
export class SchemaDriftError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'SchemaDriftError';
    }
}


/** How many row indexes a key-validation message spells out before it summarises the rest. */
const KEY_ERROR_INDEX_PREVIEW = 10;

function describeRowIndexes(rowIndexes: number[]): string {
    const shown = rowIndexes.slice(0, KEY_ERROR_INDEX_PREVIEW).join(", ");
    return rowIndexes.length > KEY_ERROR_INDEX_PREVIEW ? `${shown}, … (${rowIndexes.length} rows)` : shown;
}

/**
 * `onDuplicateKey: 'error'` and two rows of ONE `autoSQL` call (or one stream `write()` chunk) share
 * the same primary-key value. Carries the key column names and the offending row indexes only, never
 * a key value (values can be personal data). `rowIndexes` is every row that shares its key with
 * another row, ascending, indexed into the array the caller passed. `code` is also copied onto
 * `QueryResult.errorCode`, because `autoSQL` reports failures as a result rather than throwing.
 */
export class DuplicateKeyError extends Error {
    readonly code = 'AUTOSQL_DUPLICATE_KEY';
    constructor(readonly keyColumns: string[], readonly rowIndexes: number[]) {
        super(`${rowIndexes.length} rows share a duplicate primary key on column(s) ${keyColumns.join(", ")} (row indexes ${describeRowIndexes(rowIndexes)}). Key values are not shown.`);
        this.name = 'DuplicateKeyError';
    }
}

/**
 * `onNullKey: 'error'` and a row has a null, undefined, blank or `'null'` / `'\N'` value in a primary-key
 * column. Names the key columns and row indexes only, never a value. `code` is also copied onto
 * `QueryResult.errorCode`, because `autoSQL` reports failures as a result rather than throwing.
 */
export class NullKeyError extends Error {
    readonly code = 'AUTOSQL_NULL_KEY';
    constructor(readonly keyColumns: string[], readonly rowIndexes: number[]) {
        super(`${rowIndexes.length} rows have a null or blank value in primary-key column(s) ${keyColumns.join(", ")} (row indexes ${describeRowIndexes(rowIndexes)}). Values are not shown.`);
        this.name = 'NullKeyError';
    }
}
