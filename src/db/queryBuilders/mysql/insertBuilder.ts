import type { MetadataHeader, QueryInput, DatabaseConfig, InsertInput, DataRow } from "../../../config/types";
import { getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier } from "../../utils/escape";
import { upsertTail } from "./upsertTail";
import type { HistoryHooks} from "../shared/insertBuilderShared";
import {
    resolveStatementInput, resolveStagingInput, resolveHistoryInput,
    insertColumns, isKeyedUpsert, primaryKeysOf, flattenInsertParams,
    buildHistoryQuery
} from "../shared/insertBuilderShared";

const q = (name: string) => escapeIdentifier(name, "mysql");

const HISTORY_HOOKS: HistoryHooks = {
    quote: q,
    colDiff: (a, b) => `${a} <=> ${b} = FALSE`,
    // NOW(6) would round up in a column without fractions.
    now: (digits, last) => digits ? `NOW(${digits})` : `GREATEST(NOW(), COALESCE(${last} + INTERVAL 1 SECOND, NOW()))`,
    // Reading history locks the gaps in it, so loads of neighbouring rows deadlock. Fractions are enough without it.
    readsLast: (digits) => !digits,
    placeholder: () => "?",
};

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const MySQLInsertQueryBuilder = {
    getInsertStatementQuery(tableOrInput: string | InsertInput, data?: DataRow[], metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, inputInsertType?: "UPDATE" | "INSERT"): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        const { table, rows, header, insertType } = resolveStatementInput(tableOrInput, data, metaData, databaseConfig, inputInsertType);
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a malformed InsertInput can lack data
        if (!rows || rows.length === 0) throw new Error(`No data provided for insert into table "${table}"`);

        const columns = insertColumns(header, databaseConfig);
        const params = flattenInsertParams(rows, header, databaseConfig);

        const escapedCols = columns.map(col => q(col)).join(", ");
        const valuePlaceholders = rows.map(() => `(${columns.map(() => `?`).join(", ")})`).join(", ");

        let query = `INSERT INTO ${schemaPrefix}${q(table)} (${escapedCols}) VALUES ${valuePlaceholders}`;
        const keyed = isKeyedUpsert(insertType, header, databaseConfig);
        if (keyed) query += upsertTail(table, columns, header);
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
            query += " WHERE " + pkCols.map(pk => { params.push(pkFilter[pk]); return `${q(pk)} = ?`; }).join(" AND ");
        }
        const keyed = isKeyedUpsert(insertType, header, databaseConfig);
        if (keyed) query += upsertTail(table, columns, header);
        return { query, params, replaySafe: keyed };
    },

    getInsertChangedRowsToHistoryQuery(tableOrInput: string | InsertInput, metaData?: MetadataHeader, databaseConfig?: DatabaseConfig, pkFilter?: DataRow): QueryInput {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        return buildHistoryQuery(resolveHistoryInput(tableOrInput, metaData), schemaPrefix, HISTORY_HOOKS, pkFilter);
    }
};
