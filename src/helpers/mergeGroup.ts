import type { Database } from "../db/database";
import type { DatabaseConfig, DataRow, InsertInput, QueryInput, QueryWithParams } from "../config/types";
import { escapeIdentifier } from "../db/utils/escape";
import { insertColumns, primaryKeysOf } from "../db/queryBuilders/shared/insertBuilderShared";
import { ABSENT_MARKER } from "./absentFields";
import { buildInsertNewRowsQuery } from "./repeatedRows";
import { getTempTableName } from "./utilities";

/** Copies stored values into the gaps in staging, and locks those rows so another load can't change them before the merge. */
export function buildFillAbsentQuery(input: InsertInput, config: DatabaseConfig, pkFilter?: DataRow): QueryWithParams {
    const dialect = config.sqlDialect;
    const q = (name: string) => escapeIdentifier(name, dialect);
    const absent = input.absentColumns ?? [];
    const keys = primaryKeysOf(input.comparedMetaData?.updatedMetaData ?? input.metaData);
    const prefix = config.schema ? `${q(config.schema)}.` : "";
    const target = `${prefix}${q(input.table)}`;
    const staging = `${prefix}${q(getTempTableName(input.table, input.stagingPrefix))}`;

    const params: unknown[] = [];
    const placeholder = (value: unknown) => {
        params.push(value);
        return dialect === "mysql" ? "?" : dialect === "pgsql" ? `$${params.length}` : `@p${params.length - 1}`;
    };
    const on = (a: string, b: string) => keys.map(key => `${a}.${q(key)} = ${b}.${q(key)}`).join(" AND ");
    const scope = (alias: string) => [
        `${alias}.${q(ABSENT_MARKER)} LIKE '%1%'`,
        ...(pkFilter ? keys.map(key => `${alias}.${q(key)} = ${placeholder(pkFilter[key])}`) : []),
    ].join(" AND ");
    const set = (left: string) => absent.map((column, i) =>
        `${left}${q(column)} = CASE WHEN SUBSTRING(s.${q(ABSENT_MARKER)}, ${i + 1}, 1) = '1' THEN t.${q(column)} ELSE s.${q(column)} END`).join(", ");

    const query = dialect === "mysql"
        ? `UPDATE ${staging} s JOIN ${target} t ON ${on("s", "t")} SET ${set("s.")} WHERE ${scope("s")}`
        : dialect === "pgsql"
        ? `UPDATE ${staging} AS s SET ${set("")} FROM (SELECT x.* FROM ${target} x JOIN ${staging} y ON ${on("x", "y")} FOR UPDATE OF x) AS t WHERE ${on("s", "t")} AND ${scope("s")}`
        : `UPDATE s SET ${set("s.")} FROM ${staging} s JOIN ${target} t WITH (UPDLOCK, HOLDLOCK) ON ${on("s", "t")} WHERE ${scope("s")}`;
    return { query, params, replaySafe: true, uncounted: true };
}

/** Without it, overlapping loads copy the same old version into history, and the versions between are lost.
 * A statement of its own, because one that waits for a lock doesn't see what the other load wrote to history. */
function buildLockRowsQuery(input: InsertInput, config: DatabaseConfig, pkFilter?: DataRow): QueryWithParams {
    const dialect = config.sqlDialect;
    const q = (name: string) => escapeIdentifier(name, dialect);
    const keys = primaryKeysOf(input.comparedMetaData?.updatedMetaData ?? input.metaData);
    const prefix = config.schema ? `${q(config.schema)}.` : "";
    const target = `${prefix}${q(input.table)}`, staging = `${prefix}${q(getTempTableName(input.table, input.stagingPrefix))}`;
    const on = keys.map(key => `t.${q(key)} = s.${q(key)}`).join(" AND ");
    const params: unknown[] = pkFilter ? keys.map((key): unknown => pkFilter[key]) : [];
    const placeholder = (i: number) => dialect === "mysql" ? "?" : dialect === "pgsql" ? `$${i + 1}` : `@p${i}`;
    const where = pkFilter ? ` WHERE ${keys.map((key, i) => `t.${q(key)} = ${placeholder(i)}`).join(" AND ")}` : "";
    // Always in key order, or two loads could each hold a row that the other waits for.
    const query = dialect === "sqlserver"
        ? `SELECT COUNT(*) AS n FROM ${target} t WITH (UPDLOCK) INNER JOIN ${staging} s ON ${on}${where}`
        : `SELECT COUNT(*) AS n FROM (SELECT 1 AS x FROM ${target} t INNER JOIN ${staging} s ON ${on}${where} ORDER BY ${keys.map(key => `t.${q(key)}`).join(", ")} FOR UPDATE${dialect === "pgsql" ? " OF t" : ""}) l`;
    return { query, params, replaySafe: true, uncounted: true };
}

/** Must run in one transaction. The gaps are filled first, or history would record a missing field as a change to null. */
export function buildMergeGroup(db: Database, input: InsertInput, historyInput?: InsertInput, pkFilter?: DataRow): QueryInput[] {
    const group: QueryInput[] = [];
    if (historyInput) group.push(buildLockRowsQuery(input, db.getConfig(), pkFilter));
    if (input.absentColumns?.length) group.push(buildFillAbsentQuery(input, db.getConfig(), pkFilter));
    if (historyInput) group.push(db.getInsertChangedRowsToHistoryQuery(historyInput, undefined, pkFilter));
    if (input.repeatColumn !== undefined) group.push(buildInsertNewRowsQuery(input, input.repeatColumn, db.getConfig()));
    else group.push(db.getInsertFromStagingQuery(input, undefined, undefined, pkFilter));
    return group;
}

export function buildAddAbsentMarkerQuery(stagingTable: string, config: DatabaseConfig): QueryInput {
    const q = (name: string) => escapeIdentifier(name, config.sqlDialect);
    const type = config.sqlDialect === "sqlserver" ? "NVARCHAR(MAX)" : "TEXT";
    return { query: `ALTER TABLE ${config.schema ? `${q(config.schema)}.` : ""}${q(stagingTable)} ADD ${q(ABSENT_MARKER)} ${type}`, params: [] };
}

/** Columns this load writes. Only these can have changed, so only these may add a history row. */
export function writtenColumns(input: InsertInput, config: DatabaseConfig): string[] {
    return insertColumns(input.comparedMetaData?.updatedMetaData ?? input.metaData, config);
}
