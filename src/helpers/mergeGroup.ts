import crypto from "crypto";
import type { Database } from "../db/database";
import type { DatabaseConfig, DataRow, InsertInput, QueryInput, QueryWithParams } from "../config/types";
import { escapeIdentifier, placeholder, qualify } from "../db/utils/escape";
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
    const target = qualify(input.table, dialect, config.schema);
    const staging = qualify(getTempTableName(input.table, input.stagingPrefix), dialect, config.schema);

    const params: unknown[] = [];
    const bind = (value: unknown) => { params.push(value); return placeholder(dialect, params.length); };
    const on = (a: string, b: string) => keys.map(key => `${a}.${q(key)} = ${b}.${q(key)}`).join(" AND ");
    const scope = (alias: string) => [
        `${alias}.${q(ABSENT_MARKER)} LIKE '%1%'`,
        ...(pkFilter ? keys.map(key => `${alias}.${q(key)} = ${bind(pkFilter[key])}`) : []),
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
    const target = qualify(input.table, dialect, config.schema), staging = qualify(getTempTableName(input.table, input.stagingPrefix), dialect, config.schema);
    const on = keys.map(key => `t.${q(key)} = s.${q(key)}`).join(" AND ");
    const params: unknown[] = pkFilter ? keys.map((key): unknown => pkFilter[key]) : [];
    const where = pkFilter ? ` WHERE ${keys.map((key, i) => `t.${q(key)} = ${placeholder(dialect, i + 1)}`).join(" AND ")}` : "";
    // Always in key order, or two loads could each hold a row that the other waits for.
    const query = dialect === "sqlserver"
        ? `SELECT COUNT(*) AS n FROM ${target} t WITH (UPDLOCK) INNER JOIN ${staging} s ON ${on}${where}`
        : `SELECT COUNT(*) AS n FROM (SELECT 1 AS x FROM ${target} t INNER JOIN ${staging} s ON ${on}${where} ORDER BY ${keys.map(key => `t.${q(key)}`).join(", ")} FOR UPDATE${dialect === "pgsql" ? " OF t" : ""}) l`;
    return { query, params, replaySafe: true, uncounted: true };
}

/** `buildLockRowsQuery` can't lock a row that isn't there yet, so two loads adding the same one would lose its first version.
 * Released when the transaction ends. MySQL needs none: its gap locks make one of the two loads start again. */
function buildLockTableQuery(input: InsertInput, config: DatabaseConfig): QueryWithParams | null {
    if (config.sqlDialect === "mysql") return null;
    const hash = crypto.createHash("sha256").update(`autosql_history ${qualify(input.table, config.sqlDialect, config.schema)}`).digest();
    const query = config.sqlDialect === "pgsql"
        ? `SELECT pg_advisory_xact_lock(${hash.readBigInt64BE()})`
        : `DECLARE @got int; EXEC @got = sp_getapplock @Resource = N'autosql_history_${hash.toString("hex")}', @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = -1; IF @got < 0 THROW 50000, 'autosql could not lock the table for its history.', 1;`;
    return { query, params: [], replaySafe: true, uncounted: true };
}

/** Must run in one transaction. The gaps are filled first, or history would record a missing field as a change to null. */
export function buildMergeGroup(db: Database, input: InsertInput, historyInput?: InsertInput, pkFilter?: DataRow): QueryInput[] {
    const group: QueryInput[] = [];
    const lock = historyInput && buildLockTableQuery(input, db.getConfig());
    if (lock) group.push(lock);
    if (historyInput) group.push(buildLockRowsQuery(input, db.getConfig(), pkFilter));
    if (input.absentColumns?.length) group.push(buildFillAbsentQuery(input, db.getConfig(), pkFilter));
    if (historyInput) group.push(db.getInsertChangedRowsToHistoryQuery(historyInput, undefined, pkFilter));
    if (input.repeatColumn !== undefined) group.push(buildInsertNewRowsQuery(input, input.repeatColumn, db.getConfig()));
    else group.push(db.getInsertFromStagingQuery(input, undefined, undefined, pkFilter));
    return group;
}

export function buildAddAbsentMarkerQuery(stagingTable: string, config: DatabaseConfig): QueryInput {
    const type = config.sqlDialect === "sqlserver" ? "NVARCHAR(MAX)" : "TEXT";
    return { query: `ALTER TABLE ${qualify(stagingTable, config.sqlDialect, config.schema)} ADD ${escapeIdentifier(ABSENT_MARKER, config.sqlDialect)} ${type}`, params: [] };
}

/** Columns this load writes. Only these can have changed, so only these may add a history row. */
export function writtenColumns(input: InsertInput, config: DatabaseConfig): string[] {
    return insertColumns(input.comparedMetaData?.updatedMetaData ?? input.metaData, config);
}
