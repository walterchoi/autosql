import type { DataRow, DialectConfig, DatabaseConfig, InsertInput, MetadataHeader } from "../config/types";
import { DEFAULTS } from "../config/defaults";
import { isKeyedUpsert, primaryKeysOf } from "../db/queryBuilders/shared/insertBuilderShared";
import { DuplicateKeyError, NullKeyError } from "../errors";
import { isNullValue, sqlize } from "./utilities";
import { GROUPINGS } from "../config/groupings";
import { toIsoDate } from "./dateOrder";

/** Null for what is stored as null, which `nullValues` can change: with `[]` an empty text is a key like any other. */
export function nullOrCell(value: unknown, config?: DatabaseConfig): unknown {
    return isNullValue(value, config) ? null : value;
}

/** Staging and parameter binding both stringify, so `1` and `'1'` land as the same key and must compare equal here. */
function keyCell(value: unknown): string {
    if (value instanceof Date) return value.toISOString();
    if (typeof value === "string" || typeof value === "number" || typeof value === "boolean" || typeof value === "bigint") return String(value);
    return JSON.stringify(value);
}

function keyCells(row: DataRow, keyColumns: string[], normalize?: (column: string, value: unknown) => unknown): unknown[] {
    return keyColumns.map((col): unknown => normalize ? normalize(col, row[col]) : nullOrCell(row[col]));
}

export function findNullKeyRows(rows: DataRow[], keyColumns: string[], normalize?: (column: string, value: unknown) => unknown): number[] {
    const out: number[] = [];
    rows.forEach((row, i) => {
        if (keyCells(row, keyColumns, normalize).some(cell => cell === null || cell === undefined)) out.push(i);
    });
    return out;
}

/** Rows with a nullish key cell are never duplicates, since NULL is not equal to NULL; `onNullKey` covers those. */
export function findDuplicateKeyRows(rows: DataRow[], keyColumns: string[], normalize?: (column: string, value: unknown) => unknown): number[] {
    const firstSeen = new Map<string, number>();
    const duplicated = new Set<number>();
    rows.forEach((row, i) => {
        const cells = keyCells(row, keyColumns, normalize);
        if (cells.some(cell => cell === null || cell === undefined)) return;
        // JSON-encoded so a separator inside a value can't make two keys look alike.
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

/** One row per key, as `onDuplicateKey: 'last_wins'` promises: Postgres and SQL Server refuse a key that comes twice in one statement.
 * With `combine`, a field that the last row lacks keeps the value sent before it. */
export function keepLastOfEachKey(rows: DataRow[], keyColumns: string[], normalize: (column: string, value: unknown) => unknown, combine: boolean): DataRow[] {
    const kept: DataRow[] = [];
    const places = new Map<string, number>();
    for (const row of rows) {
        const cells = keyCells(row, keyColumns, normalize);
        const key = cells.some(cell => cell === null || cell === undefined) ? null : JSON.stringify(cells.map(keyCell));
        const place = key === null ? undefined : places.get(key);
        if (place === undefined) {
            if (key !== null) places.set(key, kept.length);
            kept.push(row);
        } else {
            kept[place] = combine ? { ...kept[place], ...Object.fromEntries(Object.entries(row).filter(([, value]) => value !== undefined)) } : row;
        }
    }
    return kept.length === rows.length ? rows : kept;
}

export interface KeyChecks {
    onDuplicateKey?: 'last_wins' | 'error';
    onNullKey?: 'driver' | 'error';
}

/** Nulls are checked first: blank keys are never counted as duplicates. */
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

/** Omits auto-increment keys and key columns absent from every row: the database fills those, so they are not null keys.
 * `normalize` reads each cell the way the driver will receive it. */
export function resolveLoadKey(metaData: MetadataHeader, rows: DataRow[], dialectConfig: DialectConfig, config: DatabaseConfig): { keyColumns: string[]; normalize: (column: string, value: unknown) => unknown } {
    const present = new Set<string>();
    for (const row of rows) for (const k in row) present.add(k);
    const keyColumns = Object.entries(metaData)
        .filter(([name, def]) => def.primary === true && def.autoIncrement !== true && present.has(name))
        .map(([name]) => name);
    const normalize = (column: string, value: unknown): unknown => {
        if (isNullValue(value, config)) return null;
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the signature doesn't prove column is in metaData.
        const type = metaData[column]?.type ?? null;
        if (type !== null && type !== "time" && GROUPINGS.dateGroup.includes(type)) value = toIsoDate(value, column, config);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the signature doesn't prove column is in metaData.
        return sqlize(value, type, dialectConfig, config, metaData[column]?.fractionDigits);
    };
    return { keyColumns, normalize };
}

/** The same input when no key repeats. `keyColumns` is the key that was compared. */
export function withoutRepeatedKeys(input: InsertInput, dialectConfig: DialectConfig, config: DatabaseConfig): { input: InsertInput; keyColumns: string[] } {
    const header = input.comparedMetaData?.updatedMetaData ?? input.metaData;
    if (!isKeyedUpsert(input.insertType ?? config.insertType ?? DEFAULTS.insertType, header, config)) return { input, keyColumns: [] };
    const { keyColumns, normalize } = resolveLoadKey(header, input.data, dialectConfig, config);
    // The database fills in the rest of such a key, so these rows needn't be the same one.
    if (keyColumns.length !== primaryKeysOf(header).length) return { input, keyColumns };
    const data = keepLastOfEachKey(input.data, keyColumns, normalize, config.absentFields !== "null");
    return { input: data === input.data ? input : { ...input, data }, keyColumns };
}
