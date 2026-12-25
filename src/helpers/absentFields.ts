import type { DatabaseConfig, DataRow, MetadataHeader } from "../config/types";
import { insertColumns, isKeyedUpsert, primaryKeysOf, updatableColumns } from "../db/queryBuilders/shared/insertBuilderShared";

/** Staging-only text column: '1' at a column's position in `absentColumns` means the row didn't have that field. */
export const ABSENT_MARKER = "_autosql_absent";

/** Columns whose stored value a row without them must keep. autosql supplies the value of the rest. */
function keepableColumns(header: MetadataHeader, config: DatabaseConfig): string[] {
    return updatableColumns(insertColumns(header, config), header, primaryKeysOf(header))
        .filter(column => header[column].calculatedDefault === undefined && header[column].default === undefined);
}

const absentIn = (rows: DataRow[], columns: string[]) => columns.filter(column => rows.some(row => row[column] === undefined));
const keyOf = (row: DataRow, keys: string[]) => JSON.stringify(keys.map(key => String(row[key])));
const supplied = (row: DataRow): DataRow => Object.fromEntries(Object.entries(row).filter(([, value]) => value !== undefined));

/** One row per key: the last value sent for each field wins. */
export function mergeRepeatedKeys(rows: DataRow[], keys: string[]): DataRow[] {
    const byKey = new Map<string, DataRow>();
    for (const row of rows) byKey.set(keyOf(row, keys), { ...byKey.get(keyOf(row, keys)), ...supplied(row) });
    return [...byKey.values()];
}

/** `absentColumns` is empty for a complete load, which then runs the same statements as before. */
export function prepareAbsentFields(data: DataRow[], header: MetadataHeader, insertType: "UPDATE" | "INSERT", config: DatabaseConfig): { data: DataRow[]; absentColumns: string[]; repeatedKeys: boolean } {
    const columns = keepableColumns(header, config);
    if (config.absentFields === "null" || !isKeyedUpsert(insertType, header, config)) return { data, absentColumns: [], repeatedKeys: false };
    if (absentIn(data, columns).length === 0) return { data, absentColumns: [], repeatedKeys: false };

    // Gaps are filled from the table as it was before the load, so a value sent earlier in this load must be carried over.
    const keys = primaryKeysOf(header);
    const seen = new Map<string, DataRow>();
    let repeatedKeys = false;
    const filled = data.map(row => {
        const key = keyOf(row, keys);
        const earlier = seen.get(key);
        if (earlier) repeatedKeys = true;
        const merged = earlier ? { ...earlier, ...supplied(row) } : row;
        seen.set(key, merged);
        return merged;
    });
    return { data: filled, absentColumns: absentIn(filled, columns), repeatedKeys };
}

export function markAbsentFields(rows: DataRow[], absentColumns: string[]): DataRow[] {
    return rows.map(row => ({ ...row, [ABSENT_MARKER]: absentColumns.map(column => row[column] === undefined ? "1" : "0").join("") }));
}

export function withoutColumns(header: MetadataHeader, columns: string[]): MetadataHeader {
    return Object.fromEntries(Object.entries(header).filter(([column]) => !columns.includes(column)));
}

/** Rows that lack the same fields share a statement. Fewest fields first, so a repeated key's fuller row lands last. */
export function groupByAbsentFields(rows: DataRow[], absentColumns: string[]): { absent: string[]; rows: DataRow[] }[] {
    const groups = new Map<string, { absent: string[]; rows: DataRow[] }>();
    for (const row of rows) {
        const absent = absentIn([row], absentColumns);
        const id = JSON.stringify(absent);
        const group = groups.get(id);
        if (group) group.rows.push(row);
        else groups.set(id, { absent, rows: [row] });
    }
    return [...groups.values()].sort((a, b) => b.absent.length - a.absent.length);
}

/** The columns to write for a single row. */
export function headerForRow(header: MetadataHeader, row: DataRow, insertType: "UPDATE" | "INSERT", config: DatabaseConfig): MetadataHeader {
    return withoutColumns(header, prepareAbsentFields([row], header, insertType, config).absentColumns);
}
