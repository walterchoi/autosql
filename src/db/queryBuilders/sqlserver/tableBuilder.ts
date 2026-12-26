import type { MetadataHeader, QueryInput, AlterTableChanges, DatabaseConfig, ColumnDefinition } from "../../../config/types";
import { SQL_SERVER_CONFIG } from "../../config/sqlServerConfig";
import type { DialectConfig } from "../../../config/types";
import { generateSafeConstraintName, getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier, escapeLiteral, assertSafeTypeToken, assertSafeLength, renderColumnDefault } from "../../utils/escape";
import { buildCreateIndexQueries } from "../shared/tableBuilderShared";
import { columnsToRelax } from "../shared/insertBuilderShared";

const DIALECT_CONFIG = SQL_SERVER_CONFIG;
const q = (name: string) => escapeIdentifier(name, "sqlserver");
const lit = (value: string | number | boolean) => escapeLiteral(value, "sqlserver");

// The `IF NOT EXISTS` guards compare against sys.schemas.name, so an empty schema would match nothing.
const DEFAULT_SCHEMA = "dbo";

/** Lengths are appended after the bare type is asserted, because assertSafeTypeToken rejects parentheses. */
function renderColumnType(column: ColumnDefinition, cfg: DialectConfig): string {
    const localType = (column.type || "").toLowerCase();
    let serverType = localType;
    if (cfg.translate.localToServer[localType]) {
        serverType = cfg.translate.localToServer[localType];
    }

    const isUnboundedText = ["text", "mediumtext", "longtext", "json"].includes(localType);
    // NVARCHAR(n) stops at 4000.
    const isOverlongVarchar =
        (localType === "varchar" || serverType === "nvarchar") &&
        typeof column.length === "number" &&
        column.length > 4000;

    if (isUnboundedText || isOverlongVarchar) {
        assertSafeTypeToken("nvarchar");
        return "nvarchar(MAX)";
    }

    assertSafeTypeToken(serverType);
    let rendered = serverType;

    if (column.length && cfg.requireLength.includes(serverType)) {
        rendered += `(${assertSafeLength(column.length)}${column.decimal && cfg.decimals.includes(serverType) ? `,${assertSafeLength(column.decimal || 0)}` : ""})`;
    }

    return rendered;
}

// ALTER COLUMN needs the full type. Computed and identity columns match nothing: they are never missing from a load.
const CURRENT_TYPE_AS_NULLABLE = `SELECT @type = TYPE_NAME(c.user_type_id) + CASE
    WHEN ty.name IN (N'nvarchar', N'nchar') THEN N'(' + CASE c.max_length WHEN -1 THEN N'MAX' ELSE CAST(c.max_length / 2 AS NVARCHAR(10)) END + N')'
    WHEN ty.name IN (N'varchar', N'char', N'varbinary', N'binary') THEN N'(' + CASE c.max_length WHEN -1 THEN N'MAX' ELSE CAST(c.max_length AS NVARCHAR(10)) END + N')'
    WHEN ty.name IN (N'decimal', N'numeric') THEN N'(' + CAST(c.precision AS NVARCHAR(10)) + N',' + CAST(c.scale AS NVARCHAR(10)) + N')'
    WHEN ty.name IN (N'datetime2', N'time', N'datetimeoffset') THEN N'(' + CAST(c.scale AS NVARCHAR(10)) + N')'
    ELSE N'' END + ISNULL(N' COLLATE ' + c.collation_name, N'') + N' NULL'
FROM sys.columns c JOIN sys.types ty ON ty.user_type_id = c.user_type_id
WHERE c.object_id = OBJECT_ID(@t) AND c.name = @col AND c.is_computed = 0 AND c.is_identity = 0;`;

// The ALTER fails while an index depends on the column (error 5074), so single-column indexes are dropped and
// recreated in the same batch. Composite indexes are left alone and still fail (spec-4 §3.6).
function alterColumnQuery(qualified: string, columnName: string, setType: string): QueryInput {
    return {
        query:
`DECLARE @t NVARCHAR(600) = ${lit(qualified)}, @col SYSNAME = ${lit(columnName)}, @type NVARCHAR(300);
${setType}
DECLARE @objs TABLE (nm SYSNAME, is_uq BIT, is_uqc BIT);
INSERT INTO @objs
SELECT i.name, i.is_unique, i.is_unique_constraint
FROM sys.indexes i
JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
WHERE i.object_id = OBJECT_ID(@t) AND c.name = @col AND i.is_primary_key = 0 AND @type IS NOT NULL
  AND (SELECT COUNT(*) FROM sys.index_columns x WHERE x.object_id = i.object_id AND x.index_id = i.index_id) = 1;
DECLARE @sql NVARCHAR(MAX) = N'';
SELECT @sql = @sql + CASE WHEN is_uqc = 1 THEN N'ALTER TABLE ' + @t + N' DROP CONSTRAINT ' + QUOTENAME(nm) + N';' ELSE N'DROP INDEX ' + QUOTENAME(nm) + N' ON ' + @t + N';' END FROM @objs;
IF @type IS NOT NULL SET @sql = @sql + N'ALTER TABLE ' + @t + N' ALTER COLUMN ' + QUOTENAME(@col) + N' ' + @type + N';';
SELECT @sql = @sql + CASE WHEN is_uqc = 1 THEN N'ALTER TABLE ' + @t + N' ADD CONSTRAINT ' + QUOTENAME(nm) + N' UNIQUE (' + QUOTENAME(@col) + N');' WHEN is_uq = 1 THEN N'CREATE UNIQUE INDEX ' + QUOTENAME(nm) + N' ON ' + @t + N' (' + QUOTENAME(@col) + N');' ELSE N'CREATE INDEX ' + QUOTENAME(nm) + N' ON ' + @t + N' (' + QUOTENAME(@col) + N');' END FROM @objs;
EXEC (@sql);`,
        params: []
    };
}

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const SqlServerTableQueryBuilder = {
    getCreateTableQuery(table: string, headers: MetadataHeader, databaseConfig?: DatabaseConfig): QueryInput[] {
        const maxIndexCount = DIALECT_CONFIG.maxIndexCount || 64;
        let remainingIndexSlots = maxIndexCount;
        const sqlQueries: QueryInput[] = [];
        const schema = databaseConfig?.schema || DEFAULT_SCHEMA;
        const schemaPrefix = `${q(schema)}.`;
        const primaryKeys: string[] = [];
        const uniqueKeys: string[] = [];
        const indexes: string[] = [];

        let columnDefs = "";

        for (const [columnName, column] of Object.entries(headers)) {
            if (!column.type) throw new Error(`Missing type for column ${columnName}`);

            let columnDef = `${q(columnName)} ${renderColumnType(column, DIALECT_CONFIG)}`;

            if (column.autoIncrement) {
                columnDef += ` IDENTITY(1,1)`;
            }

            if (!column.allowNull) columnDef += " NOT NULL";
            if (column.default !== undefined && !column.autoIncrement) {
                columnDef += ` DEFAULT ${renderColumnDefault(column.default, DIALECT_CONFIG)}`;
            }

            if (column.primary) primaryKeys.push(columnName);
            if (column.unique) uniqueKeys.push(columnName);
            if (column.index) indexes.push(columnName);

            columnDefs += `${columnDef},\n`;
        }

        if (primaryKeys.length) {
            columnDefs += `PRIMARY KEY (${primaryKeys.map(q).join(", ")}),\n`;
            remainingIndexSlots--; // the primary key counts toward the limit
        }
        const includedUniqueKeys = uniqueKeys.slice(0, remainingIndexSlots);
        if (includedUniqueKeys.length) {
            columnDefs += `${includedUniqueKeys
                .map((key) => {
                    const columnName = key;
                    const constraintName = generateSafeConstraintName(table, columnName, 'unique');
                    remainingIndexSlots--;
                    return `CONSTRAINT ${q(constraintName)} UNIQUE(${q(columnName)})`;
                })
                .join(', ')},\n`;
        }

        columnDefs = columnDefs.slice(0, -2);

        // SQL Server has no `CREATE TABLE IF NOT EXISTS`.
        const createTable =
            `IF NOT EXISTS (SELECT 1 FROM sys.tables t JOIN sys.schemas s ON t.schema_id = s.schema_id ` +
            `WHERE t.name = ${lit(table)} AND s.name = ${lit(schema)})\n` +
            `BEGIN\n` +
            `CREATE TABLE ${schemaPrefix}${q(table)} (\n${columnDefs}\n);\n` +
            `END;`;
        sqlQueries.push({ query: createTable, params: [] });

        sqlQueries.push(...buildCreateIndexQueries("sqlserver", table, indexes, remainingIndexSlots, schemaPrefix));

        return sqlQueries;
    },

    getAlterTableQuery(table: string, changes: AlterTableChanges, schema?: string, databaseConfig?: DatabaseConfig): QueryInput[] {
        const queries: QueryInput[] = [];
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        const qualified = `${schemaPrefix}${q(table)}`;

        // sp_rename takes the old name qualified and quoted but the new name bare, or the brackets become part of it.
        changes.renameColumns.forEach(({ oldName, newName }) => {
            const oldQualified = schema
                ? `${q(schema)}.${q(table)}.${q(oldName)}`
                : `${q(table)}.${q(oldName)}`;
            queries.push({
                query: `EXEC sp_rename ${lit(oldQualified)}, ${lit(newName)}, 'COLUMN';`,
                params: []
            });
        });

        const addClauses: string[] = [];
        for (const [columnName, column] of Object.entries(changes.addColumns)) {
            if (!column.type) { throw new Error(`Attempted to add a new column '${columnName}' without a type`); }

            let columnDef = `${q(columnName)} ${renderColumnType(column, DIALECT_CONFIG)}`;
            if (!column.allowNull) columnDef += " NOT NULL";
            if (column.default !== undefined) {
                columnDef += ` DEFAULT ${renderColumnDefault(column.default, DIALECT_CONFIG)}`;
            } else if (!column.allowNull && column.calculated) {
                // Without a DEFAULT, adding a NOT NULL column fails on existing rows; their true creation time is unknown.
                columnDef += ` DEFAULT CURRENT_TIMESTAMP`;
            }
            addClauses.push(columnDef);
        }
        if (addClauses.length > 0) {
            queries.push({ query: `ALTER TABLE ${qualified} ADD ${addClauses.join(", ")};`, params: [] });
        }

        // SQL Server can't combine ALTER COLUMNs, so each column gets its own statement.
        for (const [columnName, column] of Object.entries(changes.modifyColumns)) {
            const wantsNull = column.allowNull || changes.nullableColumns.includes(columnName);

            let serverType: string;
            if (column.type) {
                serverType = renderColumnType(column, DIALECT_CONFIG);
            } else {
                // ALTER COLUMN always requires a type, even for a nullability-only change.
                if (!column.previousType) {
                    continue;
                }
                serverType = renderColumnType({ ...column, type: column.previousType }, DIALECT_CONFIG);
            }

            // Default changes are deliberately not emitted: `ALTER COLUMN ... SET DEFAULT` is invalid in SQL Server.
            const nullability = wantsNull ? "NULL" : "NOT NULL";

            const isTypeChange = !!(column.type && column.previousType && column.type !== column.previousType);
            if (isTypeChange) {
                queries.push(alterColumnQuery(qualified, columnName, `SET @type = ${lit(`${serverType} ${nullability}`)};`));
            } else {
                queries.push({
                    query: `ALTER TABLE ${qualified} ALTER COLUMN ${q(columnName)} ${serverType} ${nullability};`,
                    params: []
                });
            }
        }

        for (const columnName of columnsToRelax(changes, databaseConfig)) {
            queries.push(alterColumnQuery(qualified, columnName, CURRENT_TYPE_AS_NULLABLE));
        }

        if (databaseConfig?.deleteColumns && changes.dropColumns.length > 0) {
            const dropCols = changes.dropColumns.map(c => q(c)).join(", ");
            queries.push({ query: `ALTER TABLE ${qualified} DROP COLUMN ${dropCols};`, params: [] });
        }

        return queries;
    },

    explainLockedKey(table: string, columns: { column: string; definition: ColumnDefinition }[], schema?: string): string {
        const qualified = `${schema ? `${q(schema)}.` : ""}${q(table)}`;
        return [
            `SQL Server can't change the type of a primary key column, and ${columns.map(c => q(c.column)).join(", ")} in ${qualified} is too small for this load. Run these steps, then load again:`,
            `  ALTER TABLE ${qualified} DROP CONSTRAINT <primary key name>;`,
            ...columns.map(c => `  ALTER TABLE ${qualified} ALTER COLUMN ${q(c.column)} ${renderColumnType(c.definition, DIALECT_CONFIG)} NOT NULL;`),
            `  ALTER TABLE ${qualified} ADD PRIMARY KEY (<the same key columns>);`,
        ].join("\n");
    },

    getDropTableQuery(table: string, schema?: string): QueryInput {
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        const qualified = `${schemaPrefix}${q(table)}`;
        return {
            query: `IF OBJECT_ID(${lit(qualified)}, 'U') IS NOT NULL DROP TABLE ${qualified};`,
            params: []
        };
    },

    getCreateTempTableQuery(table: string, schema?: string, stagingPrefix?: string): QueryInput {
        const tempTableName = getTempTableName(table, stagingPrefix);
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        const stagingQualified = `${schemaPrefix}${q(tempTableName)}`;
        return {
            query: `IF OBJECT_ID(${lit(stagingQualified)}, 'U') IS NULL ` +
                `SELECT * INTO ${stagingQualified} FROM ${schemaPrefix}${q(table)} WHERE 1=0;`,
            params: []
        };
    },

    getTableExistsQuery(schema: string, table: string): QueryInput {
        return {
            query: "SELECT COUNT(*) AS count FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = @p0 AND TABLE_NAME = @p1",
            params: [schema, table],
        };
    },

    getTableMetaDataQuery(schema: string, table: string): QueryInput {
        // nvarchar(max) reports a CHARACTER_MAXIMUM_LENGTH of -1, mapped to NULL.
        return {
            query: `SELECT
                    c.COLUMN_NAME,
                    c.DATA_TYPE,
                    c.COLUMN_DEFAULT,
                    c.DATETIME_PRECISION AS FRACTION_DIGITS,
                    CASE
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NOT NULL THEN CONCAT(c.NUMERIC_PRECISION, ',', c.NUMERIC_SCALE)
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NULL THEN CAST(c.NUMERIC_PRECISION AS VARCHAR)
                        WHEN c.CHARACTER_MAXIMUM_LENGTH IS NOT NULL AND c.CHARACTER_MAXIMUM_LENGTH <> -1 THEN CAST(c.CHARACTER_MAXIMUM_LENGTH AS VARCHAR)
                        ELSE NULL
                    END AS LENGTH,
                    c.IS_NULLABLE,
                    CASE
                        WHEN k.IS_PRIMARY = 1 THEN 'PRIMARY'
                        WHEN k.IS_UNIQUE = 1 THEN 'UNIQUE'
                        WHEN k.IS_INDEXED = 1 THEN 'INDEX'
                        ELSE NULL
                    END AS COLUMN_KEY,
                    k.UNIQUE_INDEX_NAME,
                    -- IDENTITY flag (SQL Server's AUTO_INCREMENT/nextval analogue); normalizeResultKeys
                    -- lowercases this to is_identity for deriveColumnMetadata.
                    COLUMNPROPERTY(OBJECT_ID(QUOTENAME(@p0) + '.' + QUOTENAME(@p1)), c.COLUMN_NAME, 'IsIdentity') AS IS_IDENTITY
                FROM INFORMATION_SCHEMA.COLUMNS AS c
                LEFT JOIN (
                    SELECT sc.name,
                        MAX(CASE WHEN i.is_primary_key = 1 THEN 1 ELSE 0 END) AS IS_PRIMARY,
                        MAX(CASE WHEN i.is_unique_constraint = 1 OR (i.is_unique = 1 AND i.is_primary_key = 0) THEN 1 ELSE 0 END) AS IS_UNIQUE,
                        MAX(CASE WHEN i.type_desc = 'NONCLUSTERED' AND i.is_primary_key = 0 AND i.is_unique_constraint = 0 THEN 1 ELSE 0 END) AS IS_INDEXED,
                        STRING_AGG(CASE WHEN i.is_unique = 1 AND i.is_primary_key = 0 THEN i.name END, ',') WITHIN GROUP (ORDER BY i.name) AS UNIQUE_INDEX_NAME
                    FROM sys.indexes i
                    JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                    JOIN sys.columns sc ON sc.object_id = ic.object_id AND sc.column_id = ic.column_id
                    WHERE i.object_id = OBJECT_ID(QUOTENAME(@p0) + '.' + QUOTENAME(@p1))
                    GROUP BY sc.name
                ) AS k ON k.name = c.COLUMN_NAME
                WHERE c.TABLE_SCHEMA = @p0 AND c.TABLE_NAME = @p1
                ORDER BY c.COLUMN_NAME;
                `,
            params: [schema, table],
        };
    },

    getSplitTablesQuery(table: string, schema?: string): QueryInput {
        // SQL Server has no SIMILAR TO, so NOT LIKE '%[^0-9]%' is what enforces an all-digit suffix.
        return {
            query: `SELECT
                    c.COLUMN_NAME,
                    c.TABLE_NAME,
                    c.DATA_TYPE,
                    c.COLUMN_DEFAULT,
                    CASE
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NOT NULL THEN CONCAT(c.NUMERIC_PRECISION, ',', c.NUMERIC_SCALE)
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NULL THEN CAST(c.NUMERIC_PRECISION AS VARCHAR)
                        WHEN c.CHARACTER_MAXIMUM_LENGTH IS NOT NULL AND c.CHARACTER_MAXIMUM_LENGTH <> -1 THEN CAST(c.CHARACTER_MAXIMUM_LENGTH AS VARCHAR)
                        ELSE NULL
                    END AS LENGTH,
                    c.IS_NULLABLE,
                    CASE
                        WHEN EXISTS (
                            SELECT 1
                            FROM sys.indexes i
                            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                            JOIN sys.columns sc ON sc.object_id = ic.object_id AND sc.column_id = ic.column_id
                            WHERE i.object_id = OBJECT_ID(QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME))
                              AND i.is_primary_key = 1
                              AND sc.name = c.COLUMN_NAME
                        ) THEN 'PRIMARY'
                        WHEN EXISTS (
                            SELECT 1
                            FROM sys.indexes i
                            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                            JOIN sys.columns sc ON sc.object_id = ic.object_id AND sc.column_id = ic.column_id
                            WHERE i.object_id = OBJECT_ID(QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME))
                              AND (i.is_unique_constraint = 1 OR (i.is_unique = 1 AND i.is_primary_key = 0))
                              AND sc.name = c.COLUMN_NAME
                        ) THEN 'UNIQUE'
                        WHEN EXISTS (
                            SELECT 1
                            FROM sys.indexes i
                            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                            JOIN sys.columns sc ON sc.object_id = ic.object_id AND sc.column_id = ic.column_id
                            WHERE i.object_id = OBJECT_ID(QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME))
                              AND i.type_desc = 'NONCLUSTERED'
                              AND i.is_primary_key = 0
                              AND i.is_unique_constraint = 0
                              AND sc.name = c.COLUMN_NAME
                        ) THEN 'INDEX'
                        ELSE NULL
                    END AS COLUMN_KEY,
                    -- IDENTITY flag (see getTableMetaDataQuery) — MAX() keeps it out of the GROUP BY.
                    MAX(COLUMNPROPERTY(OBJECT_ID(QUOTENAME(c.TABLE_SCHEMA) + '.' + QUOTENAME(c.TABLE_NAME)), c.COLUMN_NAME, 'IsIdentity')) AS IS_IDENTITY
                FROM INFORMATION_SCHEMA.COLUMNS AS c
                WHERE c.TABLE_SCHEMA = @p0
                  AND c.TABLE_NAME LIKE @p1 + '__part_%'
                  AND c.TABLE_NAME NOT LIKE @p1 + '__part_%[^0-9]%'
                GROUP BY c.COLUMN_NAME, c.TABLE_NAME, c.DATA_TYPE, c.COLUMN_DEFAULT, c.NUMERIC_PRECISION, c.NUMERIC_SCALE, c.CHARACTER_MAXIMUM_LENGTH, c.IS_NULLABLE, c.TABLE_SCHEMA;
            `,
            params: [schema, table],
        };
    }
};
