import type { MetadataHeader, QueryInput, DatabaseConfig, InsertInput, DataRow } from "../../../config/types";
import { getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier } from "../../utils/escape";
import type { HistoryHooks} from "../shared/insertBuilderShared";
import {
    resolveStatementInput, resolveStagingInput, resolveHistoryInput,
    insertColumns, isKeyedUpsert, primaryKeysOf, updatableColumns, flattenInsertParams,
    buildHistoryQuery
} from "../shared/insertBuilderShared";

const q = (name: string) => escapeIdentifier(name, "pgsql");

// Names the key columns, so a clash on another unique index still fails instead of dropping the row.
export function upsertTail(columns: string[], header: MetadataHeader): string {
    const keys = primaryKeysOf(header);
    const updates = updatableColumns(columns, header, keys).map(col => `${q(col)} = EXCLUDED.${q(col)}`);
    return ` ON CONFLICT (${keys.map(q).join(", ")}) ${updates.length > 0 ? `DO UPDATE SET ${updates.join(", ")}` : "DO NOTHING"}`;
}

const HISTORY_HOOKS: HistoryHooks = {
    quote: q,
    colDiff: (a, b) => `${a} IS DISTINCT FROM ${b}`,
    now: (_digits, last) => `GREATEST(CURRENT_TIMESTAMP, ${last} + INTERVAL '1 microsecond')`,
    placeholder: (n) => `$${n}`,
};

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const PostgresInsertQueryBuilder = {
    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT"): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        const { table, rows, header, insertType } = resolveStatementInput(tableOrInput, data, metaData, databaseConfig, inputInsertType);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a malformed InsertInput can lack data
        if (!rows || rows.length === 0) throw new Error(`No data provided for insert into table "${table}"`);

        const columns = insertColumns(header, databaseConfig);
        const params = flattenInsertParams(rows, header, databaseConfig);

        const quotedCols = columns.map(col => q(col)).join(", ");
        const valuePlaceholders = rows.map((_, rowIndex) => {
            const baseIndex = rowIndex * columns.length;
            return `(${columns.map((_, colIndex) => `$${baseIndex + colIndex + 1}`).join(", ")})`;
        }).join(", ");

        let query = `INSERT INTO ${schemaPrefix}${q(table)} (${quotedCols}) VALUES ${valuePlaceholders}`;
        const keyed = isKeyedUpsert(insertType, header, databaseConfig);
        if (keyed) query += upsertTail(columns, header);
        return { query, params, replaySafe: keyed };
    },

    getInsertFromStagingQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT", pkFilter?: DataRow): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        const { table, header, insertType, stagingPrefix } = resolveStagingInput(tableOrInput, metaData, databaseConfig, inputInsertType);
        const tempTable = getTempTableName(table, stagingPrefix);

        const columns = insertColumns(header, databaseConfig);
        const escapedCols = columns.map(col => q(col)).join(", ");
        const selectCols = columns.map(col => q(col)).join(", ");

        let query = `INSERT INTO ${schemaPrefix}${q(table)} (${escapedCols}) SELECT ${selectCols} FROM ${schemaPrefix}${q(tempTable)}`;

        const params: unknown[] = [];
        if (pkFilter) {
            const pkCols = primaryKeysOf(header);
            query += " WHERE " + pkCols.map(pk => { params.push(pkFilter[pk]); return `${q(pk)} = $${params.length}`; }).join(" AND ");
        }
        const keyed = isKeyedUpsert(insertType, header, databaseConfig);
        if (keyed) query += upsertTail(columns, header);
        return { query, params, replaySafe: keyed };
    },

    getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, pkFilter?: DataRow): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        return buildHistoryQuery(resolveHistoryInput(tableOrInput, metaData), schemaPrefix, HISTORY_HOOKS, pkFilter);
    }
};
