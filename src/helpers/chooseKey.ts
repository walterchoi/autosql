import { primaryKeysOf } from "../db/queryBuilders/shared/insertBuilderShared";
import type { DatabaseConfig, DataRow, MetadataHeader } from "../config/types";
import { DEFAULTS } from "../config/defaults";
import { GROUPINGS } from "../config/groupings";
import { LIST_POSITION, identifiesRow, isLineId, isLineNumber, isMeasure, isOwnerId, isParentId, isPlaceId, strongKeyRank } from "./keyNames";
import { createUniquenessChecker } from "./keySearch";
import { guessedKey } from "./keys";

// What an index can hold, in characters at the widest encoding: 900 bytes on SQL Server, 3072 on MySQL, about 2700 on Postgres.
const KEY_ROOM = { mysql: 767, pgsql: 675, sqlserver: 450 };

/** The columns that surely identify a row, or none: a wrong key overwrites rows, while no key only keeps both.
 * `widening` is for a table that exists, where an id that never varies in this load isn't worth a new key. */
export function chooseKey(header: MetadataHeader, data: DataRow[], config: DatabaseConfig, table?: string, widening = false): string[] {
    const minRows = config.minRowsForKeyInference ?? DEFAULTS.minRowsForKeyInference;
    if (config.autoIndexing === false || data.length === 0 || data.length < minRows) return [];

    const columns = Object.keys(header).filter(column => !header[column].calculated && !header[column].autoIncrement && !config.excludeKeyCandidates?.includes(column)).sort();
    const rank = (column: string) => strongKeyRank(column, table);
    const ranked = columns.filter(column => rank(column) > 0).sort((a, b) => rank(a) - rank(b));
    const strong = ranked.filter(column => rank(column) < 4 || rank(ranked[0]) === 4);
    const constant = (column: string) => data.every(row => row[column] === data[0][column]);
    // A row that can do without a parent has an id that stands alone.
    const parents = columns.filter(column => isParentId(column, table) && !header[column].allowNull);
    // Without these, another account's or order's rows, or the next file's, could overwrite this one's.
    const needed = columns.filter(column => isOwnerId(column, table) || parents.includes(column) || (!widening && isPlaceId(column, table) && constant(column)));
    const line = lineColumn(columns, header, strong);

    // With one line per order, order_id looks unique until an order has a second line. In a child table, an own id is the line's.
    const candidates = strong.map(own => line !== undefined && parents.length === 0 ? [own, line] : [own]);
    if (line !== undefined && parents.length > 0) candidates.push([line]);
    return firstUsable(candidates.map(own => [...new Set([...own, ...needed])]), header, data, config);
}

/** What to put forward for a keyless table, which only its owner can confirm. In a report that is the date and every dimension:
 * never applied by itself, because two sales of a product on one day look just like a report's row and its correction. */
export function suggestKey(header: MetadataHeader, data: DataRow[], config: DatabaseConfig): string[] {
    const columns = Object.keys(header);
    const ofType = (...types: string[]) => columns.filter(column => types.includes(header[column].type ?? ""));
    const isDimension = (column: string) => header[column].type === "boolean" || isLineNumber(column) || !isMeasure(column, header[column]);
    const dates = ofType("date"), dimensions = columns.filter(isDimension);
    const measures = columns.filter(column => !isDimension(column) && !GROUPINGS.dateGroup.includes(header[column].type ?? ""));
    if (dates.length !== 1 || dimensions.length === 0 || measures.length === 0 || GROUPINGS.dateGroup.some(type => type !== "date" && ofType(type).length > 0)) {
        const guessed = guessedKey(header);
        return guessed.some(column => measures.includes(column)) ? [] : guessed;
    }

    const key = [...dates, ...dimensions];
    const excluded = key.some(column => config.excludeKeyCandidates?.includes(column));
    // Without a dimension that doesn't fit, rows that differ only there would replace each other.
    const fits = !header[dates[0]].allowNull && dimensions.every(column => fitsKey(column, header, config)) && keyLength(key, header) <= KEY_ROOM[config.sqlDialect];
    return !excluded && fits && uniquenessIn(data, key, config)(key) ? key : [];
}

/** Nested rows: the parent's key, plus what tells the items of a list apart. An object has only its parent: with its own id
 * too, a visit whose doctor changes would keep both. */
export function keyNestedRows(header: MetadataHeader, data: DataRow[], existing: MetadataHeader | null, config: DatabaseConfig, parentKey: string[], table: string, isList: boolean): MetadataHeader {
    if (config.autoIndexing === false) return header;
    const current = primaryKeysOf(existing ?? {});
    if (existing && (!isList || (current.length > parentKey.length && identifiesRow(current.filter(column => !parentKey.includes(column)).concat(parentKey), table)))) return withKey(header, current);

    const key = existing ? [] : isList ? listItemKey(header, data, config, parentKey, table) : firstUsable([parentKey], header, data, config);
    return key.length > 0 ? withKey(header, key) : header;
}

/** What tells the items of a list apart, or none. */
export function listItemKey(header: MetadataHeader, data: DataRow[], config: DatabaseConfig, parentKey: string[], table: string): string[] {
    const columns = Object.keys(header).filter(column => !parentKey.includes(column) && !config.excludeKeyCandidates?.includes(column)).sort();
    const strong = columns.filter(column => strongKeyRank(column, table) > 0).sort((a, b) => strongKeyRank(a, table) - strongKeyRank(b, table));
    const line = lineColumn(columns, header, strong);
    return firstUsable([...strong, ...(line === undefined ? [] : [line])].map(column => [...parentKey, column]), header, data, config);
}

function lineColumn(columns: string[], header: MetadataHeader, strong: string[]): string | undefined {
    if (columns.includes(LIST_POSITION)) return LIST_POSITION;
    const others = columns.filter(column => !strong.includes(column));
    return others.find(isLineId) ?? others.find(column => isLineNumber(column) && GROUPINGS.intGroup.includes(header[column].type ?? ""));
}

function firstUsable(keys: string[][], header: MetadataHeader, data: DataRow[], config: DatabaseConfig): string[] {
    const isUnique = uniquenessIn(data, [...new Set(keys.flat())], config);
    return keys.find(key => key.every(column => fitsKey(column, header, config)) && keyLength(key, header) <= KEY_ROOM[config.sqlDialect] && isUnique(key)) ?? [];
}

const uniquenessIn = (data: DataRow[], columns: string[], config: DatabaseConfig) =>
    createUniquenessChecker(config.sqlDialect === "pgsql" ? data : data.map(row => foldText(row, columns)));

function fitsKey(column: string, header: MetadataHeader, config: DatabaseConfig): boolean {
    const { type, length, decimal, allowNull } = header[column];
    if (allowNull) return false;
    if (type === "varchar") return (length ?? 0) < (config.maxKeyLength ?? DEFAULTS.maxKeyLength);
    return GROUPINGS.intGroup.includes(type ?? "") && type !== "decimal" && !decimal;
}

const keyLength = (key: string[], header: MetadataHeader) =>
    key.reduce((sum, column) => sum + (header[column].type === "varchar" ? header[column].length ?? 0 : 8), 0);

// MySQL and SQL Server usually take ABC and abc, or a trailing space, for the same key.
const foldText = (row: DataRow, columns: string[]): DataRow => Object.fromEntries(columns.map(column => {
    const value: unknown = row[column];
    return [column, typeof value === "string" ? value.normalize("NFKD").replace(/\p{M}/gu, "").toLowerCase().trimEnd() : value];
}));

export function withKey(header: MetadataHeader, keys: string[]): MetadataHeader {
    return Object.fromEntries(Object.entries(header).map(([column, definition]) => [column, { ...definition, primary: keys.includes(column) }]));
}
