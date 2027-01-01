import { primaryKeysOf } from "../db/queryBuilders/shared/insertBuilderShared";
import type { DatabaseConfig, DataRow, MetadataHeader } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { chooseKey, suggestKey, withKey } from "./chooseKey";
import { identifiesRow } from "./keyNames";
import { isImpossibleDate, isUnreadDate, unsettledDates } from "./dateOrder";
import { DateOrderError, MissingKeyError } from "../errors";
import { keepBlankColumns } from "./metadata";

// SQL Server allows 900 bytes in a clustered key, and nvarchar takes two per character.
const SQL_SERVER_KEY_CHARACTERS = 450;

/** Left to inference such a value is text, and turns the column into text with it. Where the type is declared or sampled instead,
 * the database would read it by its own rules. */
export function assertDatesReadable(existing: MetadataHeader, data: DataRow[]): void {
    const dates = Object.keys(existing).filter(column => existing[column].type !== "time" && GROUPINGS.dateGroup.includes(existing[column].type ?? ""));
    const unread = dates.filter(column => data.some(row => isUnreadDate(row[column])));
    if (unread.length > 0) throw new DateOrderError(`Column ${unread.map(column => `"${column}"`).join(" and ")} should hold dates, and this load has one autosql can't read: a two digit year, or a time that isn't one. None of these rows were written. Send dates as YYYY-MM-DD.`, unread);
    const impossible = dates.filter(column => data.some(row => isImpossibleDate(row[column])));
    if (impossible.length > 0) throw new DateOrderError(`Column ${impossible.map(column => `"${column}"`).join(" and ")} should hold dates, and this load has one that doesn't exist, such as 31 April. None of these rows were written. Correct it, or send it empty.`, impossible);
}

/** Settles what inference can't know by itself: whether the table exists, and what it looks like.
 * `isSample`: `data` lacks some rows of the load, so it can't show that values are unique. */
export function fitToTable(inferred: MetadataHeader, data: DataRow[], existing: MetadataHeader | null | undefined, config: DatabaseConfig, primaryKey?: string[], table?: string, isSample = false): MetadataHeader {
    const suggest = () => isSample ? [] : suggestKey(inferred, data, config);
    const declared = primaryKey ?? config.primaryKey;
    const given = declared ?? [];
    // An empty list says that nothing identifies a row, so there is nothing to guess or to warn about.
    const noKey = declared?.length === 0;
    // Asking for combinations accepts the guess as it is.
    const trustGuess = given.length > 0 || config.preferCompositeKeys === true;
    if (!existing) {
        const key = noKey ? [] : trustGuess ? primaryKeysOf(inferred) : chooseKey(inferred, data, config, table);
        if (key.length === 0 && !noKey) warnKeyless(suggest, config, table);
        return fitNewTable(withKey(inferred, key), data, config, given);
    }

    const unsettled = Object.entries(config.columnDateOrders ?? {}).filter(([column, order]) => {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the table may lack the column
        const type = existing[column]?.type ?? "";
        return order === null && type !== "time" && GROUPINGS.dateGroup.includes(type);
    }).map(([column]) => column);
    if (unsettled.length > 0) throw new DateOrderError(unsettledDates(unsettled), unsettled);
    assertDatesReadable(existing, data);
    for (const column of Object.keys(existing).filter(name => existing[name].primary && existing[name].type === "decimal")) {
        if (looksDecimal(data, column)) {
            config.logger?.warn?.(`Primary key "${column}" is a number in the table, so text such as '1.1' and '1.10' counts as the same key. Make the column text if they are different.`);
        }
    }
    const kept = keepBlankColumns(inferred, data, existing, config);
    assertKeySupplied(inferred, existing, table);
    if (given.length > 0) return kept;
    const keys = primaryKeysOf(existing);
    if (noKey && config.insertType !== "INSERT" && keys.some(key => !existing[key].autoIncrement)) {
        config.logger?.warn?.(`'${table ?? "This table"}' already has the primary key ${keys.join(" + ")}, so rows with the same key still replace each other. primaryKey: [] only applies when autosql creates the table.`);
    }
    if (keys.length === 0 && !noKey && "dwh_created_at" in existing) warnKeyless(suggest, config, table);

    const empty = keys.filter(key => !existing[key].autoIncrement && data.some(row => (row[key] ?? null) === null));
    if (empty.length > 0) {
        config.logger?.warn?.(`${empty.map(key => `"${key}"`).join(" and ")} ${empty.length > 1 ? "are" : "is"} part of the primary key of '${table ?? "this table"}', but some rows have no value for it, and a key can't be empty. If it doesn't identify a row, create the table again with the right primaryKey.`);
    }
    // dwh_created_at marks a table autosql made, whose key it may have guessed.
    if ("dwh_created_at" in existing && config.insertType !== "INSERT" && keys.length > 0 && !keys.some(key => existing[key].autoIncrement) && !identifiesRow(keys, table)) {
        config.logger?.warn?.(`Rows with the same ${keys.join(" + ")} replace each other in '${table ?? "this table"}'. If you didn't choose that key, autosql guessed it, and nothing in its name says it identifies a row. Pass primaryKey to confirm or correct it.`);
    }
    // One load can't show that the table's key is wrong, so it isn't guessed again.
    // Nor is a missing key added: stored rows may already repeat it.
    if (!config.updatePrimaryKey || keys.length === 0 || noKey) return withKey(kept, keys);
    if (trustGuess) return kept;
    // A key that already identifies a row stays, and so does one that autosql didn't make: somebody chose it.
    const settled = !("dwh_created_at" in existing) || identifiesRow(keys, table);
    return withKey(kept, settled ? keys : [...keys, ...chooseKey(kept, data, config, table, true)]);
}

/** Matching on what is left of the key would update other rows, such as the same order id in every account. */
export function assertKeySupplied(sent: MetadataHeader, existing: MetadataHeader, table?: string): void {
    const missing = primaryKeysOf(existing).filter(key => {
        const { autoIncrement, default: value, ddlDefault } = existing[key];
        return !(key in sent) && !autoIncrement && value === undefined && (ddlDefault ?? null) === null;
    });
    if (missing.length > 0) throw new MissingKeyError(`${missing.map(key => `"${key}"`).join(" and ")} ${missing.length > 1 ? "are" : "is"} part of the primary key of '${table ?? "this table"}', but no row in this load has a value for it. Nothing was written. Send it, or create the table again with the right primaryKey.`);
}

function warnKeyless(suggest: () => string[], config: DatabaseConfig, table?: string): void {
    if (!config.logger?.warn || config.autoIndexing === false || config.surrogateKey || config.insertType === "INSERT") return;
    const suggested = suggest();
    const advice = suggested.length > 0
        ? `If ${suggested.join(" + ")} identifies a row, pass primaryKey: ${JSON.stringify(suggested)}. Rows with the same values then replace each other, so don't if two of them can both be right, such as two sales on one day`
        : "If you know which columns identify a row, pass them as primaryKey";
    config.logger.warn(`'${table ?? "This table"}' has no primary key, because no column surely identifies a row. Its rows are added and never updated, so a corrected row, or one sent again, can be stored beside the old one. ${advice}. If the table already exists, remove its repeated rows first and set updatePrimaryKey: true.`);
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
