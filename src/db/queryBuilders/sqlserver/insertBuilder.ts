import type { MetadataHeader, QueryInput, DatabaseConfig, InsertInput, DataRow } from "../../../config/types";
import { getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier } from "../../utils/escape";
import type { HistoryHooks} from "../shared/insertBuilderShared";
import {
    resolveStatementInput, resolveStagingInput, resolveHistoryInput,
    insertColumns, isKeyedUpsert, primaryKeysOf, updatableColumns, flattenInsertParams,
    buildHistoryQuery
} from "../shared/insertBuilderShared";

const q = (name: string) => escapeIdentifier(name, "sqlserver");

const HISTORY_HOOKS: HistoryHooks = {
    quote: q,
    // Expanded by hand because older SQL Server versions have no IS DISTINCT FROM.
    colDiff: (a, b) => `((${a} <> ${b}) OR (${a} IS NULL AND ${b} IS NOT NULL) OR (${a} IS NOT NULL AND ${b} IS NULL))`,
    now: (_digits, last) => `CASE WHEN ${last} >= CAST(CURRENT_TIMESTAMP AS DATETIME2) THEN DATEADD(MICROSECOND, 1, ${last}) ELSE CURRENT_TIMESTAMP END`,
    textKey: (expression) => `${expression} COLLATE DATABASE_DEFAULT`,
    // buildHistoryQuery counts from 1 but parameters start at @p0 (spec-4 §3.8).
    placeholder: (n) => `@p${n - 1}`,
};

// HOLDLOCK stops two concurrent upserts of one key both hitting WHEN NOT MATCHED and double-inserting (A11).
function buildMerge(target: string, sourceClause: string, columns: string[], header: MetadataHeader, primaryKeys: string[]): string {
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

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const SqlServerInsertQueryBuilder = {
    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT"): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        const { table, rows, header, insertType } = resolveStatementInput(tableOrInput, data, metaData, databaseConfig, inputInsertType);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a malformed InsertInput can lack data
        if (!rows || rows.length === 0) throw new Error(`No data provided for insert into table "${table}"`);

        const columns = insertColumns(header, databaseConfig);
        const params = flattenInsertParams(rows, header, databaseConfig);

        const quotedCols = columns.map(col => q(col)).join(", ");
        const target = `${schemaPrefix}${q(table)}`;
        const valueTuples = rows.map((_, rowIndex) => {
            const baseIndex = rowIndex * columns.length;
            return `(${columns.map((_, colIndex) => `@p${baseIndex + colIndex}`).join(", ")})`;
        }).join(", ");

        const primaryKeys = primaryKeysOf(header);
        // A DB-generated PK isn't in the insert columns, so merging on it would compare the column with itself.
        // With no written PK left, append instead (spec-4 §3.7).
        const mergeKeys = primaryKeys.filter(pk => columns.includes(pk));
        if (insertType !== "UPDATE" || mergeKeys.length === 0) {
            return { query: `INSERT INTO ${target} (${quotedCols}) VALUES ${valueTuples};`, params };
        }
        const source = `USING (VALUES ${valueTuples}) AS source (${quotedCols})`;
        return { query: buildMerge(target, source, columns, header, mergeKeys), params, replaySafe: isKeyedUpsert(insertType, header, databaseConfig) };
    },

    getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT", pkFilter?: DataRow): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        const { table, header, insertType, stagingPrefix } = resolveStagingInput(tableOrInput, metaData, databaseConfig, inputInsertType);
        const tempTable = getTempTableName(table, stagingPrefix);

        const columns = insertColumns(header, databaseConfig);
        const escapedCols = columns.map(col => q(col)).join(", ");
        const selectCols = columns.map(col => q(col)).join(", ");
        const target = `${schemaPrefix}${q(table)}`;
        const source = `${schemaPrefix}${q(tempTable)}`;
        const primaryKeys = primaryKeysOf(header);
        // The staging clone regenerates IDENTITY values too, so a surrogate PK can't be a merge key here either.
        const mergeKeys = primaryKeys.filter(pk => columns.includes(pk));

        if (pkFilter) {
            // Scoped to one primary key so its before-image and merge can share a transaction (spec-4 §3.8).
            const params: unknown[] = [];
            const where = primaryKeys.map(pk => { params.push(pkFilter[pk]); return `${q(pk)} = @p${params.length - 1}`; }).join(" AND ");
            if (insertType !== "UPDATE") {
                return { query: `INSERT INTO ${target} (${escapedCols}) SELECT ${selectCols} FROM ${source} WHERE ${where};`, params };
            }
            const scoped = `USING (SELECT ${selectCols} FROM ${source} WHERE ${where}) AS source (${escapedCols})`;
            return { query: buildMerge(target, scoped, columns, header, mergeKeys.length > 0 ? mergeKeys : primaryKeys), params, replaySafe: isKeyedUpsert(insertType, header, databaseConfig) };
        }

        if (insertType !== "UPDATE" || mergeKeys.length === 0) {
            return { query: `INSERT INTO ${target} (${escapedCols}) SELECT ${selectCols} FROM ${source};`, params: [] };
        }
        return { query: buildMerge(target, `USING ${source} AS source`, columns, header, mergeKeys), params: [], replaySafe: isKeyedUpsert(insertType, header, databaseConfig) };
    },

    getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, pkFilter?: DataRow): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        return buildHistoryQuery(resolveHistoryInput(tableOrInput, metaData), schemaPrefix, HISTORY_HOOKS, pkFilter);
    }
};
