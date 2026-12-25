import type { DatabaseConfig, DataRow, InsertInput, MetadataHeader, QueryWithParams } from "../config/types";
import { escapeIdentifier } from "../db/utils/escape";
import { insertColumns } from "../db/queryBuilders/shared/insertBuilderShared";
import { keysOf } from "./chooseKey";
import { strongKeyRank } from "./keyNames";
import { MANAGED_COLUMNS } from "./timestamps";
import { getTempTableName } from "./utilities";

const TIMED = ["datetime", "datetimetz", "timestamp", "timestamptz"];
const headerOf = (input: InsertInput): MetadataHeader => input.comparedMetaData?.updatedMetaData ?? input.metaData;

function hasTimeOfDay(value: unknown): boolean {
    if (value instanceof Date) return value.getTime() % 86_400_000 !== 0 && value.getHours() + value.getMinutes() + value.getSeconds() + value.getMilliseconds() !== 0;
    return typeof value === "string" && /[1-9]/.test(/\d[T ](\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?)/.exec(value)?.[1] ?? "");
}

/** The column that tells a row sent again from a new one that looks the same: an own id, or a moment in time.
 * It must be indexed, because every stored row with the same value is read. */
export function findRepeatColumn(input: InsertInput, config: DatabaseConfig): string | null {
    const header = headerOf(input);
    const isNew = !input.comparedMetaData || Object.keys(input.comparedMetaData.changes.addColumns).length === Object.keys(header).length;
    if ((input.insertType ?? config.insertType ?? "UPDATE") !== "UPDATE" || keysOf(header).length > 0 || isNew) return null;
    const usable = Object.keys(header).filter(column => !MANAGED_COLUMNS.includes(column) && (header[column].index || header[column].unique)).sort();
    const ids = usable.filter(column => strongKeyRank(column, input.table) > 0).sort((a, b) => strongKeyRank(a, input.table) - strongKeyRank(b, input.table));
    return ids.at(0) ?? usable.find(column => TIMED.includes(header[column].type ?? "") && input.data.some((row: DataRow) => hasTimeOfDay(row[column]))) ?? null;
}

/** Adds the staged rows that aren't stored yet. If a load has three copies of a row and the table has one, two are added. */
export function buildInsertNewRowsQuery(input: InsertInput, column: string, config: DatabaseConfig): QueryWithParams {
    const dialect = config.sqlDialect;
    const q = (name: string) => escapeIdentifier(name, dialect);
    const header = headerOf(input);
    const all: MetadataHeader = { ...(config.deleteColumns ? {} : input.comparedMetaData?.untouched), ...header };
    const compared = Object.keys(all).filter(name => !MANAGED_COLUMNS.includes(name) && !all[name].autoIncrement);
    const prefix = config.schema ? `${q(config.schema)}.` : "";
    const target = `${prefix}${q(input.table)}`, staging = `${prefix}${q(getTempTableName(input.table, input.stagingPrefix))}`;
    const written = insertColumns(header, config).map(q).join(", ");

    const fingerprint = (alias: string) => {
        const cells = compared.map(name => ({ cell: `${alias}.${q(name)}`, type: all[name].type ?? "" }));
        if (dialect === "mysql") return `SHA2(CAST(JSON_ARRAY(${cells.map(c => c.cell).join(", ")}) AS CHAR), 256)`;
        if (dialect === "pgsql") return `sha256(convert_to(ROW(${cells.map(c => `${c.cell}::text`).join(", ")})::text, 'UTF8'))`;
        // Each value carries its size, so that no two rows can read alike. The styles keep every digit.
        const text = (c: { cell: string; type: string }) => `CONVERT(NVARCHAR(MAX), ${c.cell}${c.type === "double" || c.type === "exponent" ? ", 3" : c.type === "date" || TIMED.includes(c.type) ? ", 121" : ""})`;
        return `HASHBYTES('SHA2_256', ${cells.map(c => `CASE WHEN ${c.cell} IS NULL THEN CAST(N'-' AS NVARCHAR(MAX)) ELSE CONCAT(DATALENGTH(${text(c)}), N':', ${text(c)}) END`).join(" + ")})`;
    };
    const own = `s.${q(column)}`;
    const timed = !TIMED.includes(all[column].type ?? "") ? "" : dialect === "mysql" ? ` AND TIME(${own}) <> '00:00:00'`
        : dialect === "sqlserver" ? ` AND CAST(${own} AS TIME) <> '00:00:00'`
        : all[column].type === "datetimetz" || all[column].type === "timestamptz" ? ` AND (${own} AT TIME ZONE 'UTC')::time <> '00:00:00'` : ` AND ${own}::time <> '00:00:00'`;

    const query = `INSERT INTO ${target} (${written}) SELECT ${written} FROM (`
        + `SELECT f.*, ROW_NUMBER() OVER (PARTITION BY f._autosql_f ORDER BY f._autosql_f) AS _autosql_n FROM (`
        + `SELECT s.*, ${fingerprint("s")} AS _autosql_f, CASE WHEN ${own} IS NOT NULL${timed} THEN 1 ELSE 0 END AS _autosql_e FROM ${staging} s) f) r `
        + `LEFT JOIN (SELECT _autosql_h, COUNT(*) AS _autosql_c FROM (SELECT ${fingerprint("t")} AS _autosql_h FROM ${target} t `
        + `WHERE t.${q(column)} IN (SELECT s.${q(column)} FROM ${staging} s WHERE ${own} IS NOT NULL)) h GROUP BY _autosql_h) k `
        + `ON k._autosql_h = r._autosql_f AND r._autosql_e = 1 WHERE k._autosql_c IS NULL OR r._autosql_n > k._autosql_c`;
    return { query, params: [] };
}
