import type { DataRow, DialectConfig, DatabaseConfig, MetadataHeader } from "../config/types";
import { DuplicateKeyError, NullKeyError } from "../errors";
import { sqlize } from "./utilities";

/** The cell values autosql's inference and `sqlize` already treat as NULL. */
export function isNullishKeyCell(value: unknown): boolean {
    return value === null || value === undefined || value === '' || value === '\\N' || value === 'null';
}

/**
 * One cell's comparable form. Staging and parameter binding both stringify, so `1` and `'1'` land as
 * the same key and must compare equal here (a raw JSON compare would miss that collision).
 */
function keyCell(value: unknown): string {
    if (value instanceof Date) return value.toISOString();
    if (typeof value === "string" || typeof value === "number" || typeof value === "boolean" || typeof value === "bigint") return String(value);
    return JSON.stringify(value);
}

/** Resolve a row's key cells, through `normalize` (e.g. `sqlize`) when given. */
function keyCells(row: DataRow, keyColumns: string[], normalize?: (column: string, value: unknown) => unknown): unknown[] {
    return keyColumns.map((col): unknown => normalize ? normalize(col, row[col]) : row[col]);
}

/** Indexes of rows with a nullish value in any key column, ascending. */
export function findNullKeyRows(rows: DataRow[], keyColumns: string[], normalize?: (column: string, value: unknown) => unknown): number[] {
    const out: number[] = [];
    rows.forEach((row, i) => {
        if (keyCells(row, keyColumns, normalize).some(isNullishKeyCell)) out.push(i);
    });
    return out;
}

/**
 * Indexes of every row that shares its key with another row, ascending. A row with a nullish key cell
 * is never a duplicate (NULL is not equal to NULL; `onNullKey` is the check for those).
 */
export function findDuplicateKeyRows(rows: DataRow[], keyColumns: string[], normalize?: (column: string, value: unknown) => unknown): number[] {
    const firstSeen = new Map<string, number>();
    const duplicated = new Set<number>();
    rows.forEach((row, i) => {
        const cells = keyCells(row, keyColumns, normalize);
        if (cells.some(isNullishKeyCell)) return;
        // JSON-encode the tuple so a separator inside a value can't make two keys look alike.
        const key = JSON.stringify(cells.map(keyCell));
        const first = firstSeen.get(key);
        if (first === undefined) {
            firstSeen.set(key, i);
        } else {
            duplicated.add(first);
            duplicated.add(i);
        }
    });
    return [...duplicated].sort((a, b) => a - b);
}

export interface KeyChecks {
    onDuplicateKey?: 'last_wins' | 'error';
    onNullKey?: 'driver' | 'error';
}

/**
 * Throw `NullKeyError` / `DuplicateKeyError` for the enabled checks. The null check runs first: a
 * blank key is the more fundamental defect, and blanks are never counted as duplicates. Does no work
 * (no pass over the rows) when both checks are off or there is no key.
 */
export function assertKeyIntegrity(rows: DataRow[], keyColumns: string[], checks: KeyChecks, normalize?: (column: string, value: unknown) => unknown): void {
    if (keyColumns.length === 0) return;
    if (checks.onNullKey === 'error') {
        const nulls = findNullKeyRows(rows, keyColumns, normalize);
        if (nulls.length > 0) throw new NullKeyError(keyColumns, nulls);
    }
    if (checks.onDuplicateKey === 'error') {
        const dupes = findDuplicateKeyRows(rows, keyColumns, normalize);
        if (dupes.length > 0) throw new DuplicateKeyError(keyColumns, dupes);
    }
}

/**
 * The key columns a one-shot load will upsert on, with `normalize` set up to read each cell the way
 * the driver will receive it (`sqlize` under the column's resolved type). An auto-increment column
 * is DB-generated, so it is not a key the caller supplies. Key columns that no row of this load
 * carries at all (a defaulted or generated key) are left out rather than reported as all-null.
 */
export function resolveLoadKey(metaData: MetadataHeader, rows: DataRow[], dialectConfig: DialectConfig, config: DatabaseConfig): { keyColumns: string[]; normalize: (column: string, value: unknown) => unknown } {
    const present = new Set<string>();
    for (const row of rows) for (const k in row) present.add(k);
    const keyColumns = Object.entries(metaData)
        .filter(([name, def]) => def.primary === true && def.autoIncrement !== true && present.has(name))
        .map(([name]) => name);
    const normalize = (column: string, value: unknown): unknown => {
        if (isNullishKeyCell(value)) return null;
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- column comes from the caller's key list, which is built from metaData today, but the signature doesn't prove it.
        return sqlize(value, metaData[column]?.type ?? null, dialectConfig, config);
    };
    return { keyColumns, normalize };
}
