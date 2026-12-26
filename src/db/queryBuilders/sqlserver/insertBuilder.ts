import type { MetadataHeader, QueryInput, DatabaseConfig, InsertInput, DataRow } from "../../../config/types";
import { escapeIdentifier } from "../../utils/escape";
import { historyBuilder, primaryKeysOf, stagingParts, statementParts, updatableColumns } from "../shared/insertBuilderShared";

const q = (name: string) => escapeIdentifier(name, "sqlserver");

// HOLDLOCK stops two concurrent upserts of one key both hitting WHEN NOT MATCHED and double-inserting (A11).
export function buildMerge(target: string, sourceClause: string, columns: string[], header: MetadataHeader, primaryKeys: string[]): string {
    const updateCols = updatableColumns(columns, header, primaryKeys);
    const onMatch = primaryKeys.map(pk => `target.${q(pk)} = source.${q(pk)}`).join(" AND ");
    let query = `MERGE INTO ${target} WITH (HOLDLOCK) AS target ${sourceClause} ON ${onMatch} `;
    if (updateCols.length > 0) {
        query += `WHEN MATCHED THEN UPDATE SET ${updateCols.map(col => `target.${q(col)} = source.${q(col)}`).join(", ")} `;
    }
    // With no updatable columns, leaving out WHEN MATCHED skips the duplicate, like DO NOTHING.
    query += `WHEN NOT MATCHED THEN INSERT (${columns.map(col => q(col)).join(", ")}) VALUES (${columns.map(col => `source.${q(col)}`).join(", ")});`;
    return query;
}

// A DB-generated PK isn't in the insert columns, so merging on it would compare the column with itself. The staging clone
// regenerates IDENTITY values too. With no written PK left, append instead (spec-4 §3.7).
export const writtenKeys = (header: MetadataHeader, columns: string[]): string[] => primaryKeysOf(header).filter(pk => columns.includes(pk));

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const SqlServerInsertQueryBuilder = {
    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT"): QueryInput {
        const { header, insertType, columns, values, target, colList, params, keyed } = statementParts("sqlserver", tableOrInput, data, metaData, databaseConfig, inputInsertType);
        const mergeKeys = writtenKeys(header, columns);
        if (insertType !== "UPDATE" || mergeKeys.length === 0) {
            return { query: `INSERT INTO ${target} (${colList}) VALUES ${values};`, params };
        }
        return { query: buildMerge(target, `USING (VALUES ${values}) AS source (${colList})`, columns, header, mergeKeys), params, replaySafe: keyed };
    },

    getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT", pkFilter?: DataRow): QueryInput {
        const { header, insertType, columns, target, source, where, colList, params, keyed } = stagingParts("sqlserver", tableOrInput, metaData, databaseConfig, inputInsertType, pkFilter);
        const written = writtenKeys(header, columns);
        const mergeKeys = pkFilter && written.length === 0 ? primaryKeysOf(header) : written;
        if (insertType !== "UPDATE" || mergeKeys.length === 0) {
            return { query: `INSERT INTO ${target} (${colList}) SELECT ${colList} FROM ${source}${where};`, params };
        }
        // Scoped to one primary key so its before-image and merge can share a transaction (spec-4 §3.8).
        const using = pkFilter ? `USING (SELECT ${colList} FROM ${source}${where}) AS source (${colList})` : `USING ${source} AS source`;
        return { query: buildMerge(target, using, columns, header, mergeKeys), params, replaySafe: keyed };
    },

    getInsertChangedRowsToHistoryQuery: historyBuilder("sqlserver", {
        // Expanded by hand because older SQL Server versions have no IS DISTINCT FROM.
        colDiff: (a, b) => `((${a} <> ${b}) OR (${a} IS NULL AND ${b} IS NOT NULL) OR (${a} IS NOT NULL AND ${b} IS NULL))`,
        now: (_digits, last) => `CASE WHEN ${last} >= CAST(CURRENT_TIMESTAMP AS DATETIME2) THEN DATEADD(MICROSECOND, 1, ${last}) ELSE CURRENT_TIMESTAMP END`,
        textKey: (expression) => `${expression} COLLATE DATABASE_DEFAULT`,
    }),
};
