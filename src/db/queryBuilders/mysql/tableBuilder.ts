import type { MetadataHeader, QueryInput, AlterTableChanges, ColumnDefinition, DatabaseConfig, DataRow } from "../../../config/types";
import { MYSQL_CONFIG } from "../../config/mysqlConfig";
import { getUsingClause } from "./alterTableTypeConversion";
import { getTempTableName } from "../../../helpers/utilities";
import { qualify, escapeIdentifier, escapeLiteral, assertSafeTypeToken, assertSafeLength, renderColumnDefault } from "../../utils/escape";
import { addedColumnRules, buildCreateIndexQueries, keyClauses, lengthSuffix, nullabilityAndDefault, requireType, serverTypeOf } from "../shared/tableBuilderShared";
const DIALECT_CONFIG = MYSQL_CONFIG
const q = (name: string) => escapeIdentifier(name, "mysql");
const at = (table: string, schema?: string) => qualify(table, "mysql", schema);

/** Name and type, alike in CREATE and ALTER, or a column would read back as another type. */
function typedColumn(columnName: string, column: ColumnDefinition): string {
    const type = serverTypeOf(requireType(columnName, column), DIALECT_CONFIG);
    // MySQL has no boolean type. tinyint(1) is its convention for one, so any other tinyint gets no width.
    if (column.type === "boolean") return `${q(columnName)} TINYINT(1)`;
    const fraction = column.fractionDigits ? `(${assertSafeLength(column.fractionDigits)})` : "";
    const length = column.length && !DIALECT_CONFIG.noLength.includes(type) && type !== "tinyint" ? lengthSuffix(column, type, DIALECT_CONFIG) : "";
    return `${q(columnName)} ${type}${fraction}${length}`;
}

/** Left to themselves, MariaDB before 10.10 and MySQL before 8.0 make a TIMESTAMP required, store the current time for a null, and
 * change it on every update. A default stops the last. Only MariaDB reads `M!` comments, so on MySQL a missing time is still an error. */
function timestampRules(columnName: string, column: ColumnDefinition, rules: string): string {
    if (serverTypeOf(requireType(columnName, column), DIALECT_CONFIG) !== "timestamp") return rules;
    if (column.allowNull) return / NULL\b/.test(rules) ? rules : ` NULL${rules}`;
    return /\bDEFAULT\b/.test(rules) ? rules : `${rules} /*M! DEFAULT CURRENT_TIMESTAMP${column.fractionDigits ? `(${assertSafeLength(column.fractionDigits)})` : ""} */`;
}

/** A plain literal lets MariaDB look at this one table only. In hex if it holds the end of a comment, or the rest would become SQL on MySQL. */
const inComment = (text: string) => !text.includes("*/") ? escapeLiteral(text, "mysql") : `CONVERT(X'${Buffer.from(text).toString("hex")}' USING utf8mb4)`;

/** The DEFAULT a column has, as SQL. MariaDB reports it written already, and `NULL` for none; MySQL reports a literal bare. */
function reportedDefault(d: DataRow): string | null {
    if (d.dflt === null || d.dflt === undefined) return null;
    const dflt = String(d.dflt);
    if (/mariadb/i.test(String(d.server))) return dflt === "NULL" ? null : dflt;
    if (/^(CURRENT_TIMESTAMP|b')/i.test(dflt)) return dflt;
    return /DEFAULT_GENERATED/i.test(String(d.extra ?? "")) ? `(${dflt})` : escapeLiteral(dflt, "mysql");
}

/** A TIMESTAMP left to itself before 4.2.0 (see `timestampRules`): it makes up the time, or holds the zero date. */
function madeUpTimeDefault(d: DataRow): boolean {
    if (!/^timestamp\b/i.test(String(d.type))) return false;
    const dflt = String(d.dflt ?? "");
    if (/^'?0000-00-00 00:00:00/.test(dflt)) return true;
    return /^current_timestamp(\(\d*\))?$/i.test(dflt) && /on update /i.test(String(d.extra ?? ""));
}

/** The headers with every required TIMESTAMP outside the key made optional, for a server that would make its times up. */
export function withOptionalTimes(headers: MetadataHeader): MetadataHeader {
    return Object.fromEntries(Object.entries(headers).map(([name, column]) =>
        [name, isRequiredTime(name, column) ? { ...column, allowNull: true } : column]));
}

export function isRequiredTime(name: string, column: ColumnDefinition): boolean {
    return !column.allowNull && !column.primary && serverTypeOf(requireType(name, column), DIALECT_CONFIG) === "timestamp";
}

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const MySQLTableQueryBuilder = {
    getCreateTableQuery(table: string, headers: MetadataHeader, databaseConfig?: DatabaseConfig): QueryInput[] {
        const schemaPrefix = databaseConfig?.schema ? `${q(databaseConfig.schema)}.` : "";
        const columns = Object.entries(headers).map(([columnName, column]) => {
            const type = serverTypeOf(requireType(columnName, column), DIALECT_CONFIG);
            if (column.autoIncrement && !["int", "bigint", "smallint", "tinyint"].includes(type)) {
                throw new Error(`AUTO_INCREMENT is not supported on type ${type} in MySQL`);
            }
            return `${typedColumn(columnName, column)}${column.autoIncrement ? " AUTO_INCREMENT" : ""}${timestampRules(columnName, column, nullabilityAndDefault(column, DIALECT_CONFIG))}`;
        });
        const { clauses, indexes, remainingIndexSlots } = keyClauses("mysql", table, headers, DIALECT_CONFIG.maxIndexCount || 64);

        const query = `CREATE TABLE IF NOT EXISTS ${at(table, databaseConfig?.schema)} (\n${[...columns, ...clauses].join(",\n")}) ENGINE=${databaseConfig?.engine || DIALECT_CONFIG.engine}
            DEFAULT CHARSET=${databaseConfig?.charset || DIALECT_CONFIG.charset}
            COLLATE=${databaseConfig?.collate || DIALECT_CONFIG.collate};`;
        return [{ query, params: [] }, ...buildCreateIndexQueries("mysql", table, indexes, remainingIndexSlots, schemaPrefix)];
    },

    getAlterTableQuery(table: string, changes: AlterTableChanges, schema?: string, databaseConfig?: DatabaseConfig): QueryInput[] {
        const queries: QueryInput[] = [];
        const alterStatements: string[] = [];
    
        if(databaseConfig?.deleteColumns) {
            changes.dropColumns.forEach(columnName => {
                alterStatements.push(`DROP COLUMN ${q(columnName)}`);
            });
        }

        changes.renameColumns.forEach(({ oldName, newName }) => {
            const columnType = databaseConfig?.metaData?.[table]?.[newName]?.type || databaseConfig?.metaData?.[table]?.[oldName]?.type || 'varchar'
            const columnLength = databaseConfig?.metaData?.[table]?.[newName]?.length || databaseConfig?.metaData?.[table]?.[oldName]?.length || 1
            const columnDecimal = databaseConfig?.metaData?.[table]?.[newName]?.decimal || databaseConfig?.metaData?.[table]?.[oldName]?.decimal || 0
            const columnNullable : boolean = databaseConfig?.metaData?.[table]?.[newName]?.allowNull || databaseConfig?.metaData?.[table]?.[oldName]?.allowNull || false
            let columnLengthSQL: string = '';
            if (columnLength && !DIALECT_CONFIG.noLength.includes(columnType || "")) {
                columnLengthSQL += `(${assertSafeLength(columnLength)}${columnDecimal ? `,${assertSafeLength(columnDecimal)}` : ""})`;
            }
            assertSafeTypeToken(columnType);
            alterStatements.push(`CHANGE COLUMN ${q(oldName)} ${q(newName)} ${columnType}${columnLengthSQL} ${columnNullable ? 'NULL' : 'NOT NULL'}`);
        });
    
        for (const [columnName, column] of Object.entries(changes.addColumns)) {
            alterStatements.push(`ADD COLUMN ${typedColumn(columnName, column)}${timestampRules(columnName, column, addedColumnRules(column, DIALECT_CONFIG))}`);
        };

        for (const [columnName, column] of Object.entries(changes.modifyColumns)) {
            const allowNull = column.allowNull || changes.nullableColumns.includes(columnName);
            let rules = changes.nullableColumns.includes(columnName) ? " NULL" : column.allowNull ? "" : " NOT NULL";
            if (column.default !== undefined) rules += ` DEFAULT ${renderColumnDefault(column.default, DIALECT_CONFIG)}`;
            const columnDef = `${typedColumn(columnName, column)}${timestampRules(columnName, { ...column, allowNull }, rules)}`;

            if (column.type && column.previousType && column.previousType !== column.type) {
                const updateQuery = getUsingClause(columnName, column.previousType, column.type, table, schema);
                if (updateQuery) {
                    queries.push({ query: updateQuery, params: [] });
                }
            }

            alterStatements.push(`MODIFY COLUMN ${columnDef}`);
        };


        if (alterStatements.length > 0) {
            queries.push({ query: `ALTER TABLE ${at(table, schema)} ${alterStatements.join(", ")};`, params: [] });
        }
    
        return queries;
    },

    getColumnDefinitionsQuery(schema: string, table: string): QueryInput {
        return {
            query: `SELECT COLUMN_NAME AS name, COLUMN_TYPE AS type, CHARACTER_SET_NAME AS charset, COLLATION_NAME AS collation, COLUMN_DEFAULT AS dflt, EXTRA AS extra, COLUMN_COMMENT AS comment, VERSION() AS server FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?`,
            params: [schema, table]
        };
    },

    /** MODIFY COLUMN restates the whole definition, so anything left out (UNSIGNED, a comment) would be lost. */
    getDropNotNullQuery(table: string, definitions: DataRow[], schema?: string, omitted: string[] = [], makesUpTimes = false): QueryInput {
        const lit = (value: unknown) => escapeLiteral(String(value), "mysql");
        const clauses = definitions.map(d => {
            const extra = String(d.extra ?? "");
            // One the load sends empty mustn't come back as a time of the server's. One it leaves out isn't the load's to change.
            // On a server that makes up none, the rule is its owner's: `updated_at` usually has one.
            const madeUp = (makesUpTimes || /mariadb/i.test(String(d.server))) && !omitted.includes(String(d.name)) && madeUpTimeDefault(d);
            const dflt = madeUp ? "NULL" : reportedDefault(d);
            const onUpdate = madeUp ? undefined : /on update \S+/i.exec(extra)?.[0];
            return [
                `MODIFY COLUMN ${q(String(d.name))} ${String(d.type)}`,
                d.charset ? `CHARACTER SET ${assertSafeTypeToken(String(d.charset))} COLLATE ${assertSafeTypeToken(String(d.collation))}` : "",
                "NULL",
                dflt === null ? "" : `DEFAULT ${dflt}`,
                onUpdate ?? "",
                d.comment ? `COMMENT ${lit(d.comment)}` : "",
            ].filter(Boolean).join(" ");
        });
        return { query: `ALTER TABLE ${at(table, schema)} ${clauses.join(", ")};`, params: [] };
    },

    getDropTableQuery(table: string, schema?: string): QueryInput {
        return {query: `DROP TABLE IF EXISTS ${at(table, schema)};`, params: []};
    },

    getCreateTempTableQuery(table: string, schema?: string, stagingPrefix?: string): QueryInput {
        const tempTableName = getTempTableName(table, stagingPrefix);
        return {query: `CREATE TABLE IF NOT EXISTS ${at(tempTableName, schema)}
        AS SELECT * FROM ${at(table, schema)} LIMIT 0;`, params: []};
    },

    getTableExistsQuery(schema: string, table: string): QueryInput {
        return {
            query: "SELECT COUNT(*) AS count FROM information_schema.tables WHERE table_schema = ? AND table_name = ?",
            params: [schema, table],
        };
    },

    /** MariaDB has no JSON type. It makes long text with a check, and that check refuses ordinary text until the column is changed.
     * Grouped, or MariaDB reads the checks of every table. */
    getTableMetaDataQuery(schema: string, table: string): QueryInput {
        return {
            query: `SELECT
    c.COLUMN_NAME,
    /*M!100310 IF(j.CONSTRAINT_NAME IS NOT NULL, 'json', */ c.DATA_TYPE /*M!100310 ) */ AS DATA_TYPE,
    c.COLUMN_TYPE,
    c.EXTRA,
    c.DATETIME_PRECISION AS FRACTION_DIGITS,
    CASE 
        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NOT NULL THEN CONCAT(c.NUMERIC_PRECISION,',',c.NUMERIC_SCALE)
        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NULL THEN c.NUMERIC_PRECISION
        WHEN c.CHARACTER_MAXIMUM_LENGTH IS NOT NULL THEN c.CHARACTER_MAXIMUM_LENGTH
        ELSE NULL 
    END AS LENGTH, 
    c.IS_NULLABLE, 
    CASE
        WHEN k.IS_PRIMARY = 1 THEN 'PRIMARY'
        WHEN k.UNIQUE_INDEX_NAME IS NOT NULL THEN 'UNIQUE'
        WHEN k.COLUMN_NAME IS NOT NULL THEN 'INDEX'
        ELSE NULL
    END AS COLUMN_KEY,
    k.UNIQUE_INDEX_NAME
    FROM INFORMATION_SCHEMA.COLUMNS AS c
    LEFT JOIN (
        SELECT i.COLUMN_NAME,
            MAX(i.INDEX_NAME = 'PRIMARY') AS IS_PRIMARY,
            GROUP_CONCAT(DISTINCT CASE WHEN i.NON_UNIQUE = 0 AND i.INDEX_NAME <> 'PRIMARY' THEN i.INDEX_NAME END ORDER BY i.INDEX_NAME SEPARATOR ',') AS UNIQUE_INDEX_NAME
        FROM INFORMATION_SCHEMA.STATISTICS AS i
        WHERE i.TABLE_SCHEMA = ? AND i.TABLE_NAME = ?
        GROUP BY i.COLUMN_NAME
    ) AS k ON k.COLUMN_NAME = c.COLUMN_NAME
    /*M!100310 LEFT JOIN (
        SELECT CONSTRAINT_NAME FROM INFORMATION_SCHEMA.CHECK_CONSTRAINTS
        WHERE CONSTRAINT_SCHEMA = ${inComment(schema)} AND TABLE_NAME = ${inComment(table)} AND CHECK_CLAUSE = CONCAT('json_valid(\`', CONSTRAINT_NAME, '\`)')
        GROUP BY CONSTRAINT_NAME
    ) AS j ON j.CONSTRAINT_NAME = c.COLUMN_NAME */
    WHERE c.TABLE_SCHEMA = ?
    AND c.TABLE_NAME = ?
    ORDER BY c.ORDINAL_POSITION;
    `,
            params: [schema, table, schema, table],
        };
    },

    getSplitTablesQuery(table: string, schema?: string): QueryInput {
        return {
            query: `
                SELECT 
                    c.COLUMN_NAME,
                    c.TABLE_NAME,
                    c.DATA_TYPE,
                    c.COLUMN_TYPE,
                    c.EXTRA,
                    CASE 
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NOT NULL 
                            THEN CONCAT(c.NUMERIC_PRECISION, ',', c.NUMERIC_SCALE)
                        WHEN c.NUMERIC_PRECISION IS NOT NULL AND c.NUMERIC_SCALE IS NULL 
                            THEN c.NUMERIC_PRECISION
                        WHEN c.CHARACTER_MAXIMUM_LENGTH IS NOT NULL 
                            THEN c.CHARACTER_MAXIMUM_LENGTH
                        ELSE NULL 
                    END AS LENGTH, 
                    c.IS_NULLABLE, 
                    CASE 
                        WHEN EXISTS (
                            SELECT 1 
                            FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS tc
                            JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS k 
                                ON tc.TABLE_SCHEMA = k.TABLE_SCHEMA 
                                AND tc.TABLE_NAME = k.TABLE_NAME 
                                AND tc.CONSTRAINT_NAME = k.CONSTRAINT_NAME
                            WHERE tc.TABLE_SCHEMA = c.TABLE_SCHEMA
                            AND tc.TABLE_NAME = c.TABLE_NAME
                            AND k.COLUMN_NAME = c.COLUMN_NAME
                            AND tc.CONSTRAINT_TYPE = 'PRIMARY KEY'
                        ) THEN 'PRIMARY'
                        WHEN EXISTS (
                            SELECT 1 
                            FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS tc
                            JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS k 
                                ON tc.TABLE_SCHEMA = k.TABLE_SCHEMA 
                                AND tc.TABLE_NAME = k.TABLE_NAME 
                                AND tc.CONSTRAINT_NAME = k.CONSTRAINT_NAME
                            WHERE tc.TABLE_SCHEMA = c.TABLE_SCHEMA
                            AND tc.TABLE_NAME = c.TABLE_NAME
                            AND k.COLUMN_NAME = c.COLUMN_NAME
                            AND tc.CONSTRAINT_TYPE = 'UNIQUE'
                        ) THEN 'UNIQUE'
                        WHEN EXISTS (
                            SELECT 1 
                            FROM INFORMATION_SCHEMA.STATISTICS AS i
                            WHERE i.TABLE_SCHEMA = c.TABLE_SCHEMA
                            AND i.TABLE_NAME = c.TABLE_NAME
                            AND i.COLUMN_NAME = c.COLUMN_NAME
                            AND i.INDEX_NAME <> 'PRIMARY'
                        ) THEN 'INDEX'
                        ELSE NULL 
                    END AS COLUMN_KEY
                FROM INFORMATION_SCHEMA.COLUMNS AS c
                JOIN INFORMATION_SCHEMA.TABLES AS t 
                    ON c.TABLE_SCHEMA = t.TABLE_SCHEMA 
                    AND c.TABLE_NAME = t.TABLE_NAME
                WHERE t.TABLE_NAME LIKE CONCAT(?, '__part_%') 
                    AND t.TABLE_NAME REGEXP CONCAT('^', ?, '__part_[0-9]+$')
                    ${schema ? `AND t.TABLE_SCHEMA = ?` : ""}
                ORDER BY t.TABLE_NAME, c.ORDINAL_POSITION;
            `,
            params: schema ? [table, table, schema] : [table, table],
        };
    }
};