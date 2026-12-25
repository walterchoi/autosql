import type { AlterTableChanges, MetadataHeader, DatabaseConfig, InsertInput, QueryInput, DataRow } from "../../../config/types";
import { createRowBinder, getTempTableName, getHistoryTableName, getTrueTableName } from "../../../helpers/utilities";

// Only the dialect-neutral parts: ON CONFLICT, ON DUPLICATE KEY and MERGE diverge too much to unify.

export interface ResolvedStatement { table: string; rows: DataRow[]; header: MetadataHeader; insertType: "UPDATE" | "INSERT"; }
export interface ResolvedStaging { table: string; header: MetadataHeader; insertType: "UPDATE" | "INSERT"; stagingPrefix?: string; }
export interface ResolvedHistory { table: string; header: MetadataHeader; stagingPrefix?: string; historyTableSuffix?: string; writtenColumns?: string[]; }

const isInput = (v: unknown): v is InsertInput => typeof v === "object" && v !== null && "table" in v;
const headerOf = (input: InsertInput): MetadataHeader => input.comparedMetaData?.updatedMetaData || input.metaData;
const insertTypeOf = (input: InsertInput, cfg?: DatabaseConfig): "UPDATE" | "INSERT" => input.insertType || cfg?.insertType || "UPDATE";

export function resolveStatementInput(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, cfg?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT"): ResolvedStatement {
    if (isInput(tableOrInput)) {
        return { table: tableOrInput.table, rows: tableOrInput.data, header: headerOf(tableOrInput), insertType: insertTypeOf(tableOrInput, cfg) };
    }
    if (data === undefined) throw new Error(`No data provided for insert into table "${tableOrInput}"`);
    if (metaData === undefined) throw new Error(`resolveStatementInput: metaData is required when called with a table name instead of an InsertInput`);
    return { table: tableOrInput, rows: data, header: metaData, insertType: inputInsertType || cfg?.insertType || "UPDATE" };
}

export function resolveStagingInput(tableOrInput: string | InsertInput, metaData?: MetadataHeader, cfg?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT"): ResolvedStaging {
    if (isInput(tableOrInput)) {
        return { table: tableOrInput.table, header: headerOf(tableOrInput), insertType: insertTypeOf(tableOrInput, cfg), stagingPrefix: tableOrInput.stagingPrefix };
    }
    if (metaData === undefined) throw new Error(`resolveStagingInput: metaData is required when called with a table name instead of an InsertInput`);
    return { table: tableOrInput, header: metaData, insertType: inputInsertType || cfg?.insertType || "UPDATE", stagingPrefix: undefined };
}

export function resolveHistoryInput(tableOrInput: string | InsertInput, metaData?: MetadataHeader): ResolvedHistory {
    if (isInput(tableOrInput)) {
        return { table: tableOrInput.table, header: headerOf(tableOrInput), stagingPrefix: tableOrInput.stagingPrefix, historyTableSuffix: tableOrInput.historyTableSuffix, writtenColumns: tableOrInput.writtenColumns };
    }
    if (metaData === undefined) throw new Error(`resolveHistoryInput: metaData is required when called with a table name instead of an InsertInput`);
    return { table: tableOrInput, header: metaData };
}

// Only surrogateKey mode drops auto-increment columns; otherwise the caller supplies their values.
export function insertColumns(header: MetadataHeader, cfg?: DatabaseConfig): string[] {
    return Object.keys(header).filter(col => !(cfg?.surrogateKey && header[col].autoIncrement === true));
}

export function primaryKeysOf(header: MetadataHeader): string[] {
    return Object.keys(header).filter(col => header[col].primary === true);
}

/** Columns whose only change is losing NOT NULL. */
export function columnsToRelax(changes: AlterTableChanges, cfg?: DatabaseConfig): string[] {
    return changes.nullableColumns.filter(column => !(column in changes.modifyColumns) && !(cfg?.deleteColumns && changes.dropColumns.includes(column)));
}

/** Needs every key column written: the database generates a surrogate key afresh, so its rows would be stored twice. */
export function isKeyedUpsert(insertType: "UPDATE" | "INSERT", header: MetadataHeader, cfg?: DatabaseConfig): boolean {
    const keys = primaryKeysOf(header), written = insertColumns(header, cfg);
    return insertType === "UPDATE" && keys.length > 0 && keys.every(key => written.includes(key));
}

export function updatableColumns(columns: string[], header: MetadataHeader, primaryKeys: string[]): string[] {
    return columns.filter(col => {
        const m = header[col];
        return !primaryKeys.includes(col) && !(m.calculated === true && m.updatedCalculated === false);
    });
}

// Rows that are already arrays pass through unchanged.
export function flattenInsertParams(rows: DataRow[], header: MetadataHeader, cfg?: DatabaseConfig): unknown[] {
    if (typeof rows[0] === "object" && !Array.isArray(rows[0])) {
        return rows.map(createRowBinder(header, undefined, cfg, false)).flat();
    }
    return (rows as unknown[]).flat();
}

export interface HistoryHooks {
    quote: (name: string) => string;
    // Must be NULL-safe: a change to or from NULL counts as a difference.
    colDiff: (t1Col: string, t2Col: string) => string;
    now: (fractionDigits?: number) => string;
    placeholder: (n: number) => string; // 1-based; only used with pkFilter
}

// INNER JOIN, not LEFT: a LEFT JOIN would historise every row absent from the batch on each load (A2).
// pkFilter scopes it to one primary key for the atomic degradation path.
export function buildHistoryQuery(resolved: ResolvedHistory, schemaPrefix: string, hooks: HistoryHooks, pkFilter?: DataRow): QueryInput {
    const q = hooks.quote;
    const table = getTrueTableName(resolved.table, resolved.stagingPrefix, resolved.historyTableSuffix);
    const header = resolved.header;
    const historyTable = getHistoryTableName(table, resolved.historyTableSuffix);
    const tempTable = getTempTableName(table, resolved.stagingPrefix);

    const filteredCols = Object.keys(header).filter(col => col !== "dwh_as_at");
    const primaryKeys = filteredCols.filter(col => header[col].primary);
    const nonPrimaryCols = filteredCols.filter(col => !header[col].primary && header[col].calculated !== true && (resolved.writtenColumns?.includes(col) ?? true));

    const t1 = "t1", t2 = "t2";
    const valuesCols = filteredCols.map(col => q(col)).join(", ");
    const selectCols = filteredCols.map(col => `${t1}.${q(col)}`).join(", ");
    const joinCondition = primaryKeys.map(pk => `${t1}.${q(pk)} = ${t2}.${q(pk)}`).join(" AND ");
    const diffCondition = nonPrimaryCols.map(col => hooks.colDiff(`${t1}.${q(col)}`, `${t2}.${q(col)}`)).join(" OR ") || "1 = 0";

    const params: unknown[] = [];
    let whereClause = diffCondition;
    if (pkFilter) {
        const pkFilterClause = primaryKeys.map(pk => { params.push(pkFilter[pk]); return `${t1}.${q(pk)} = ${hooks.placeholder(params.length)}`; }).join(" AND ");
        whereClause = `(${diffCondition}) AND ${pkFilterClause}`;
    }

    const query = `INSERT INTO ${schemaPrefix}${q(historyTable)} (${valuesCols}, ${q("dwh_as_at")})
SELECT ${selectCols}, ${hooks.now("dwh_as_at" in header ? header["dwh_as_at"].fractionDigits : undefined)}
FROM ${schemaPrefix}${q(table)} ${t1}
INNER JOIN ${schemaPrefix}${q(tempTable)} ${t2}
  ON ${joinCondition}
WHERE ${whereClause};`;
    // It shares a transaction with its merge. Once that has landed nothing differs, so running it again adds no rows.
    return { query, params, replaySafe: true };
}
