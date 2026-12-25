import type { MetadataHeader, QueryInput, AlterTableChanges, DatabaseConfig } from "../../../config/types";
import { PGSQL_CONFIG } from "../../config/pgsqlConfig";
import { getUsingClause } from "./alterTableTypeConversion";
import { generateSafeConstraintName, getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier, assertSafeTypeToken, assertSafeLength, renderColumnDefault } from "../../utils/escape";
import { buildCreateIndexQueries } from "../shared/tableBuilderShared";
import { columnsToRelax } from "../shared/insertBuilderShared";
const DIALECT_CONFIG = PGSQL_CONFIG
const q = (name: string) => escapeIdentifier(name, "pgsql");

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const PostgresTableQueryBuilder = {
    getCreateTableQuery(table: string, headers: MetadataHeader, databaseConfig?: DatabaseConfig): QueryInput[] {
        const maxIndexCount = DIALECT_CONFIG.maxIndexCount || 64;
        let remainingIndexSlots = maxIndexCount;
        const sqlQueries: QueryInput[] = [];
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        let sqlQuery = `CREATE TABLE IF NOT EXISTS ${schemaPrefix}${q(table)} (\n`;
        const primaryKeys: string[] = [];
        const uniqueKeys: string[] = [];
        const indexes: string[] = [];
    
        for (const [columnName, column] of Object.entries(headers)) {
            if (!column.type) throw new Error(`Missing type for column ${columnName}`);
    
            let columnType = column.type.toLowerCase();
            if (DIALECT_CONFIG.translate.localToServer[columnType]) {
                columnType = DIALECT_CONFIG.translate.localToServer[columnType];
            }
    
            assertSafeTypeToken(columnType);
            let columnDef = `${q(columnName)} ${columnType}`;

            if (column.length && DIALECT_CONFIG.requireLength.includes(columnType)) {
                columnDef += `(${assertSafeLength(column.length)}${column.decimal && DIALECT_CONFIG.decimals.includes(columnType) ? `,${assertSafeLength(column.decimal || 0)}` : ""})`;
            }

            // bigint needs BIGSERIAL: plain SERIAL is int4 and caps the sequence at about 2.1 billion.
            if (column.autoIncrement) {
                if (columnType === "int") {
                    columnDef = `${q(columnName)} SERIAL`;
                } else if (columnType === "bigint") {
                    columnDef = `${q(columnName)} BIGSERIAL`;
                } else {
                    throw new Error(`AUTO_INCREMENT (SERIAL) is not supported on type ${columnType} in PostgreSQL`);
                }
            }
    
            if (!column.allowNull) columnDef += " NOT NULL";
            if (column.default !== undefined && !column.autoIncrement) {
                columnDef += ` DEFAULT ${renderColumnDefault(column.default, DIALECT_CONFIG)}`;
            }
    
            if (column.primary) primaryKeys.push(columnName);
            if (column.unique) uniqueKeys.push(columnName);
            if (column.index) indexes.push(columnName);
    
            sqlQuery += `${columnDef},\n`;
        }
    
        if (primaryKeys.length) {
            sqlQuery += `PRIMARY KEY (${primaryKeys.map(q).join(", ")}),\n`
            remainingIndexSlots--; // the primary key counts toward the limit
        }
        const includedUniqueKeys = uniqueKeys.slice(0, remainingIndexSlots);
        if (includedUniqueKeys.length) {
            sqlQuery += `${includedUniqueKeys
                .map((key) => {
                    const columnName = key;
                    const constraintName = generateSafeConstraintName(table, columnName, 'unique');
                    remainingIndexSlots --;
                    return `CONSTRAINT ${q(constraintName)} UNIQUE(${q(columnName)})`;
                })
                .join(', ')},\n`;
        }
    
        sqlQuery = sqlQuery.slice(0, -2) + "\n);";
        sqlQueries.push({ query: sqlQuery, params: []});
    
        sqlQueries.push(...buildCreateIndexQueries("pgsql", table, indexes, remainingIndexSlots, schemaPrefix));

        return sqlQueries;
    },

    getAlterTableQuery(table: string, changes: AlterTableChanges, schema?: string, databaseConfig?: DatabaseConfig): QueryInput[] {
        const queries: QueryInput[] = [];
        const alterStatements: string[] = [];
    
        if(databaseConfig?.deleteColumns) {
            changes.dropColumns.forEach(columnName => {
                alterStatements.push(`DROP COLUMN ${q(columnName)}`);
            });
        }

        const schemaPrefix = schema ? `${q(schema)}.` : "";

        // Postgres requires each rename in its own ALTER TABLE statement.
        changes.renameColumns.forEach(({ oldName, newName }) => {
            queries.push({ query: `ALTER TABLE ${schemaPrefix}${q(table)} RENAME COLUMN ${q(oldName)} TO ${q(newName)};`, params: [] });
        });
    
        for (const [columnName, column] of Object.entries(changes.addColumns)) {

            if(!column.type) { throw new Error(`Attempted to add a new column '${columnName}' without a type`)}
            let columnType = column.type.toLowerCase()
            if (DIALECT_CONFIG.translate.localToServer[columnType]) {
                columnType = DIALECT_CONFIG.translate.localToServer[columnType];
            }
            assertSafeTypeToken(columnType);
            let columnDef = `${q(columnName)} ${columnType}`;
            // Postgres has no integer display width: `smallint(3)` is a syntax error.
            if (column.length && DIALECT_CONFIG.requireLength.includes(columnType)) {
                columnDef += `(${assertSafeLength(column.length)}${column.decimal ? `,${assertSafeLength(column.decimal)}` : ""})`;
            }
            if (!column.allowNull) columnDef += " NOT NULL";
            if (column.default !== undefined) {
                columnDef += ` DEFAULT ${renderColumnDefault(column.default, DIALECT_CONFIG)}`;
            } else if (!column.allowNull && column.calculated) {
                // Without a DEFAULT, adding a NOT NULL column fails on existing rows; their true creation time is unknown.
                columnDef += ` DEFAULT CURRENT_TIMESTAMP`;
            }

            alterStatements.push(`ADD COLUMN ${columnDef}`);
        };

        // Keyed by column so the nullableColumns loop below can skip those already modified.
        const alterColumnMap: { [key: string]: string[] } = {};
    
        for (const [columnName, column] of Object.entries(changes.modifyColumns)) {
    
            // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the key is missing on first sight
            if (!alterColumnMap[columnName]) {
                alterColumnMap[columnName] = [];
            }

            if (column.type) {
                let columnType = column.type.toLowerCase()
                if (DIALECT_CONFIG.translate.localToServer[columnType]) {
                    columnType = DIALECT_CONFIG.translate.localToServer[columnType];
                }
                assertSafeTypeToken(columnType);
                let columnDef = `SET DATA TYPE ${columnType}`;
                // Postgres has no integer display width: `smallint(3)` is a syntax error.
                if (column.length && DIALECT_CONFIG.requireLength.includes(columnType)) {
                    columnDef += `(${assertSafeLength(column.length)}${column.decimal && DIALECT_CONFIG.decimals.includes(columnType) ? `,${assertSafeLength(column.decimal || 0)}` : ""})`;
                }
                if (column.previousType && column.previousType !== column.type) {
                    const usingExpr = getUsingClause(columnName, column.previousType, column.type);
                    if (usingExpr) columnDef += ` USING ${usingExpr}`;
                }
                alterColumnMap[columnName].push(columnDef);
            }

            if (column.allowNull || changes.nullableColumns.includes(columnName)) {
                alterColumnMap[columnName].push(`DROP NOT NULL`);
            }
            // Introspection reports "no default" as null, so only a genuine default is re-asserted.
            if (column.default !== undefined && column.default !== null) {
                alterColumnMap[columnName].push(`SET DEFAULT ${renderColumnDefault(column.default, DIALECT_CONFIG)}`);
            }
        };

        // Each SET/DROP needs its own `ALTER COLUMN` prefix; comma-joining them under one is a syntax error.
        Object.keys(alterColumnMap).forEach(columnName => {
            for (const action of alterColumnMap[columnName]) {
                alterStatements.push(`ALTER COLUMN ${q(columnName)} ${action}`);
            }
        });

        for (const columnName of columnsToRelax(changes, databaseConfig)) {
            alterStatements.push(`ALTER COLUMN ${q(columnName)} DROP NOT NULL`);
        }

        if (alterStatements.length > 0) {
            queries.push({ query: `ALTER TABLE ${schemaPrefix}${q(table)} ${alterStatements.join(", ")};`, params: [] });
        }
    
        return queries;
    },

    getDropTableQuery(table: string, schema?: string): QueryInput {
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        return { query: `DROP TABLE IF EXISTS ${schemaPrefix}${q(table)};`, params: []};
    },

    getCreateTempTableQuery(table: string, schema?: string, stagingPrefix?: string): QueryInput {
        const tempTableName = getTempTableName(table, stagingPrefix);
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        return {query: `CREATE TABLE IF NOT EXISTS ${schemaPrefix}${q(tempTableName)}
        AS SELECT * FROM ${schemaPrefix}${q(table)} LIMIT 0;`, params: []};
    },

    getTableExistsQuery(schema: string, table: string): QueryInput {
        return {
            query: "SELECT COUNT(*) AS count FROM information_schema.tables WHERE table_schema = $1 AND table_name = $2",
            params: [schema, table],
        };
    },

    getTableMetaDataQuery(schema: string, table: string): QueryInput {
        // Planning INFORMATION_SCHEMA.COLUMNS costs more than running it, so this copies that view's expressions and filters.
        // attgenerated goes through jsonb because the column only exists from Postgres 12.
        return {
            query: `SELECT
                    a.attname AS COLUMN_NAME,
                    CASE
                        WHEN COALESCE(bt.typelem, t.typelem) <> 0 AND COALESCE(bt.typlen, t.typlen) = -1 THEN 'ARRAY'
                        WHEN COALESCE(bt.typnamespace, t.typnamespace) = 'pg_catalog'::regnamespace THEN format_type(COALESCE(bt.oid, a.atttypid), NULL)
                        ELSE 'USER-DEFINED'
                    END AS DATA_TYPE,
                    CASE WHEN COALESCE(to_jsonb(a) ->> 'attgenerated', '') = '' THEN pg_get_expr(ad.adbin, ad.adrelid) END AS COLUMN_DEFAULT,
                    CASE
                        WHEN l.prec IS NOT NULL AND l.scale IS NOT NULL THEN CONCAT(l.prec, ',', l.scale)
                        WHEN l.prec IS NOT NULL THEN l.prec::varchar
                        ELSE l.chars::varchar
                    END AS LENGTH,
                    CASE WHEN y.typid IN ('timestamp'::regtype, 'timestamptz'::regtype) AND y.typmod >= 0 THEN y.typmod END AS FRACTION_DIGITS,
                    CASE WHEN a.attnotnull OR (t.typtype = 'd' AND t.typnotnull) THEN 'NO' ELSE 'YES' END AS IS_NULLABLE,
                    CASE
                        WHEN EXISTS (SELECT 1 FROM pg_index pi WHERE pi.indrelid = c.oid AND a.attnum = ANY(pi.indkey) AND pi.indisprimary) THEN 'PRIMARY'
                        WHEN EXISTS (SELECT 1 FROM pg_index pi WHERE pi.indrelid = c.oid AND a.attnum = ANY(pi.indkey) AND pi.indisunique AND pi.indpred IS NULL) THEN 'UNIQUE'
                        WHEN EXISTS (SELECT 1 FROM pg_index pi WHERE pi.indrelid = c.oid AND a.attnum = ANY(pi.indkey) AND NOT pi.indisunique AND NOT pi.indisprimary) THEN 'INDEX'
                    END AS COLUMN_KEY,
                    (
                        SELECT string_agg(i.relname, ',' ORDER BY i.relname)
                        FROM pg_index ix
                        JOIN pg_class i ON i.oid = ix.indexrelid
                        WHERE ix.indrelid = c.oid AND a.attnum = ANY(ix.indkey) AND ix.indisunique AND NOT ix.indisprimary
                    ) AS UNIQUE_INDEX_NAME
                FROM pg_namespace n
                JOIN pg_class c ON c.relnamespace = n.oid
                JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
                JOIN pg_type t ON t.oid = a.atttypid
                LEFT JOIN pg_type bt ON t.typtype = 'd' AND bt.oid = t.typbasetype
                LEFT JOIN pg_attrdef ad ON ad.adrelid = a.attrelid AND ad.adnum = a.attnum
                CROSS JOIN LATERAL (
                    SELECT information_schema._pg_truetypid(a.*, t.*) AS typid, information_schema._pg_truetypmod(a.*, t.*) AS typmod
                ) y
                CROSS JOIN LATERAL (
                    SELECT information_schema._pg_numeric_precision(y.typid, y.typmod) AS prec,
                           information_schema._pg_numeric_scale(y.typid, y.typmod) AS scale,
                           information_schema._pg_char_max_length(y.typid, y.typmod) AS chars
                ) l
                WHERE n.nspname = $1 AND c.relname = $2
                  AND c.relkind IN ('r', 'v', 'f', 'p')
                  AND NOT pg_is_other_temp_schema(n.oid)
                  AND (pg_has_role(c.relowner, 'USAGE') OR has_column_privilege(c.oid, a.attnum, 'SELECT, INSERT, UPDATE, REFERENCES'))
                ORDER BY a.attname;
                `,
            params: [schema, table],
        };
    },

    getSplitTablesQuery(table: string, schema?: string): QueryInput {
        return {
            query: `SELECT 
                    DISTINCT ON (c.COLUMN_NAME, c.TABLE_NAME) 
                    c.COLUMN_NAME,
                    c.TABLE_NAME,
                    c.DATA_TYPE,
                    c.COLUMN_DEFAULT,
                    CASE
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NOT NULL THEN CONCAT(c.NUMERIC_PRECISION,',',c.NUMERIC_SCALE)
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NULL THEN c.NUMERIC_PRECISION::varchar
                        WHEN c.CHARACTER_MAXIMUM_LENGTH IS NOT NULL THEN c.CHARACTER_MAXIMUM_LENGTH::varchar
                        ELSE NULL
                    END AS LENGTH,
                    c.IS_NULLABLE, 
                    CASE 
                        WHEN EXISTS (
                            SELECT 1 
                            FROM pg_index pi 
                            JOIN pg_attribute pa ON pa.attrelid = pi.indrelid 
                            AND pa.attnum = ANY(pi.indkey) 
                            AND pa.attname = c.COLUMN_NAME
                            WHERE pi.indrelid = t.oid 
                            AND pi.indisprimary = TRUE
                        ) THEN 'PRIMARY'
                        WHEN EXISTS (
                            SELECT 1 
                            FROM pg_constraint pc 
                            JOIN pg_attribute pa ON pa.attrelid = pc.conrelid 
                            AND pa.attnum = ANY(pc.conkey)
                            AND pa.attname = c.COLUMN_NAME
                            WHERE pc.conrelid = t.oid 
                            AND pc.contype = 'u'
                        ) THEN 'UNIQUE'
                        WHEN EXISTS (
                            SELECT 1 
                            FROM pg_index pi
                            JOIN pg_attribute pa ON pa.attrelid = pi.indrelid 
                            AND pa.attnum = ANY(pi.indkey) 
                            AND pa.attname = c.COLUMN_NAME
                            WHERE pi.indrelid = t.oid 
                            AND pi.indisunique = FALSE
                            AND pi.indisprimary = FALSE
                        ) THEN 'INDEX'
                        ELSE NULL
                    END AS COLUMN_KEY
                FROM INFORMATION_SCHEMA.COLUMNS AS c
                LEFT JOIN pg_class AS t 
                    ON t.relname = c.TABLE_NAME 
                    AND t.relnamespace = (SELECT oid FROM pg_namespace WHERE nspname = c.TABLE_SCHEMA)
                WHERE c.table_schema = $1 
                AND c.table_name LIKE $2 || '__part_%'
                AND c.table_name SIMILAR TO $2 || '__part_[0-9]+'
                ORDER BY c.COLUMN_NAME, c.TABLE_NAME, c.ordinal_position;
            `,
            params: [schema, table],
        }
    }
};