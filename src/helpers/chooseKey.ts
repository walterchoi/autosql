import type { DatabaseConfig, DataRow, MetadataHeader } from "../config/types";
import { DEFAULTS } from "../config/defaults";
import { GROUPINGS } from "../config/groupings";
import { isIdName, isOwnerId, strongKeyRank } from "./keyNames";
import { createUniquenessChecker } from "./keys";

// What an index can hold, in characters at the widest encoding: 900 bytes on SQL Server, 3072 on MySQL, about 2700 on Postgres.
const KEY_ROOM = { mysql: 767, pgsql: 675, sqlserver: 450 };

/** The columns that surely identify a row, or none: a wrong key overwrites rows, while no key only keeps both.
 * `widening` is for a table that exists, where an id that never varies in this load isn't worth a new key. */
export function chooseKey(header: MetadataHeader, data: DataRow[], config: DatabaseConfig, table?: string, widening = false): string[] {
    const minRows = config.minRowsForKeyInference ?? DEFAULTS.minRowsForKeyInference;
    if (config.autoIndexing === false || data.length === 0 || data.length < minRows) return [];

    const columns = Object.keys(header).filter(column => !header[column].calculated && !header[column].autoIncrement).sort();
    const strong = columns.filter(column => strongKeyRank(column, table) > 0)
        .sort((a, b) => strongKeyRank(a, table) - strongKeyRank(b, table));
    const constant = (column: string) => data.every(row => row[column] === data[0][column]);
    // Without these, another account's rows, or the next file's, could overwrite this one's.
    const needed = columns.filter(column => isOwnerId(column, table) || (!widening && isIdName(column) && constant(column)));

    const isUnique = createUniquenessChecker(config.sqlDialect === "pgsql" ? data : data.map(row => foldText(row, [...strong, ...needed])));
    for (const own of strong) {
        const key = [own, ...needed.filter(column => column !== own)];
        if (key.every(column => fitsKey(column, header, config)) && keyLength(key, header) <= KEY_ROOM[config.sqlDialect] && isUnique(key)) return key;
    }
    return [];
}

function fitsKey(column: string, header: MetadataHeader, config: DatabaseConfig): boolean {
    const { type, length, decimal, allowNull } = header[column];
    if (allowNull || (config.excludeKeyCandidates ?? []).includes(column)) return false;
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

export const keysOf = (header: MetadataHeader): string[] => Object.keys(header).filter(column => header[column].primary);

export function withKey(header: MetadataHeader, keys: string[]): MetadataHeader {
    return Object.fromEntries(Object.entries(header).map(([column, definition]) => [column, { ...definition, primary: keys.includes(column) }]));
}
