import type { DatabaseConfig, DataRow, MetadataHeader } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { isStrongKey } from "./keyNames";
import { unsettledDates } from "./dateOrder";
import { keepBlankColumns } from "./metadata";

// SQL Server allows 900 bytes in a clustered key, and nvarchar takes two per character.
const SQL_SERVER_KEY_CHARACTERS = 450;

/** Settles what inference can't know by itself: whether the table exists, and what it looks like. */
export function fitToTable(inferred: MetadataHeader, data: DataRow[], existing: MetadataHeader | null | undefined, config: DatabaseConfig, primaryKey?: string[], table?: string): MetadataHeader {
    if (!existing) return fitNewTable(inferred, data, config, primaryKey ?? config.primaryKey);

    for (const [column, order] of Object.entries(config.columnDateOrders ?? {})) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the table may lack the column
        const type = existing[column]?.type ?? "";
        if (order === null && type !== "time" && GROUPINGS.dateGroup.includes(type)) throw new Error(unsettledDates(column));
    }
    for (const column of Object.keys(existing).filter(name => existing[name].primary && existing[name].type === "decimal")) {
        if (looksDecimal(data, column)) {
            config.logger?.warn?.(`Primary key "${column}" is a number in the table, so text such as '1.1' and '1.10' counts as the same key. Make the column text if they are different.`);
        }
    }
    const kept = keepBlankColumns(inferred, data, existing, config);
    const keys = Object.keys(existing).filter(column => existing[column].primary);
    if (keys.length === 0 || (primaryKey ?? config.primaryKey)?.length) return kept;

    // dwh_created_at marks a table autosql made, whose key it may have guessed.
    if ("dwh_created_at" in existing && config.insertType !== "INSERT" && !keys.some(key => existing[key].autoIncrement || isStrongKey(key, table))) {
        config.logger?.warn?.(`Rows with the same ${keys.join(" + ")} replace each other in '${table ?? "this table"}'. If you didn't choose that key, autosql guessed it, and nothing in its name says it identifies a row. Pass primaryKey to confirm or correct it.`);
    }
    // One load can't show that the table's key is wrong, so it isn't guessed again.
    if (config.updatePrimaryKey) return kept;
    return Object.fromEntries(Object.entries(kept).map(([column, definition]) => [column, { ...definition, primary: keys.includes(column) }]));
}

const looksDecimal = (data: DataRow[], column: string) =>
    data.some(row => typeof row[column] === "string" && row[column].includes("."));

function fitNewTable(inferred: MetadataHeader, data: DataRow[], config: DatabaseConfig, primaryKey?: string[]): MetadataHeader {
    const result = { ...inferred };
    for (const column of primaryKey ?? []) {
        // As a number, '1.10' would replace '1.1'.
        if (column in result && result[column].type === "decimal" && looksDecimal(data, column)) {
            const length = data.reduce((max, row) => Math.max(max, String(row[column]).length), 0);
            result[column] = { ...result[column], type: "varchar", length, decimal: 0 };
        }
    }
    if (config.sqlDialect !== "sqlserver") return result;

    // SQL Server can't widen a key column later, so it needs room from the start.
    const keys = Object.keys(result).filter(column => result[column].primary && !result[column].autoIncrement);
    const textKeys = keys.filter(column => result[column].type === "varchar");
    for (const column of keys) {
        if (["tinyint", "smallint", "int"].includes(result[column].type ?? "")) result[column] = { ...result[column], type: "bigint" };
    }
    for (const column of textKeys) {
        const room = Math.min(255, Math.floor(SQL_SERVER_KEY_CHARACTERS / textKeys.length));
        result[column] = { ...result[column], length: Math.max(result[column].length ?? 0, room) };
    }
    return result;
}
