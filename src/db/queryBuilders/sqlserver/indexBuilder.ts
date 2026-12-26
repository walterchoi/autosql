import type { QueryInput } from "../../../config/types";
import { getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier, escapeLiteral } from "../../utils/escape";
import { getAddPrimaryKeyQuery } from "../shared/indexBuilderShared";

const q = (name: string) => escapeIdentifier(name, "sqlserver");
const lit = (value: string | number | boolean) => escapeLiteral(value, "sqlserver");

/** Row pairs (live x staged) up to which the pairwise conflict scan beats the indexed one. */
const PAIRWISE_LIMIT = 100_000;

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const SqlServerIndexQueryBuilder = {
    getPrimaryKeysQuery(table: string, schema?: string): QueryInput {
        const qualified = schema ? `${q(schema)}.${q(table)}` : q(table);
        return {
            query: `
                SELECT c.name AS column_name
                FROM sys.indexes i
                JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
                JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE i.object_id = OBJECT_ID(${lit(qualified)})
                  AND i.is_primary_key = 1
                ORDER BY ic.key_ordinal;
            `,
            params: []
        };
    },

    getForeignKeyConstraintsQuery(table: string, schema?: string): QueryInput {
        const qualified = schema ? `${q(schema)}.${q(table)}` : q(table);
        return {
            query: `
                SELECT fk.name AS constraint_name, OBJECT_NAME(fk.parent_object_id) AS table_name
                FROM sys.foreign_keys fk
                WHERE fk.referenced_object_id = OBJECT_ID(${lit(qualified)});
            `,
            params: []
        };
    },

    getViewDependenciesQuery(table: string, schema?: string): QueryInput {
        return {
            query: schema
                ? `SELECT v.name AS viewname
                   FROM sys.views v
                   JOIN sys.sql_modules m ON m.object_id = v.object_id
                   JOIN sys.schemas s ON s.schema_id = v.schema_id
                   WHERE s.name = @p0 AND m.definition LIKE '%' + @p1 + '%';`
                : `SELECT v.name AS viewname
                   FROM sys.views v
                   JOIN sys.sql_modules m ON m.object_id = v.object_id
                   WHERE m.definition LIKE '%' + @p0 + '%';`,
            params: schema ? [schema, table] : [table]
        };
    },

    getDropPrimaryKeyQuery(table: string, schema?: string): QueryInput {
        // SQL Server generates PK names, so the real one has to be looked up before dropping it.
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        const qualified = `${schemaPrefix}${q(table)}`;
        return {
            query:
                `DECLARE @pk sysname; ` +
                `SELECT @pk = kc.name FROM sys.key_constraints kc ` +
                `WHERE kc.parent_object_id = OBJECT_ID(${lit(qualified)}) AND kc.type = 'PK'; ` +
                `DECLARE @drop NVARCHAR(MAX) = ${lit(`ALTER TABLE ${qualified} DROP CONSTRAINT `)} + QUOTENAME(@pk); ` +
                `IF @pk IS NOT NULL EXEC(@drop);`,
            params: []
        };
    },

    getDropUniqueConstraintQuery(table: string, indexName: string, schema?: string): QueryInput {
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        const target = `${schemaPrefix}${q(table)}`;
        // SQL Server refuses DROP INDEX on a constraint's index, and DROP CONSTRAINT on a plain one.
        return {
            query: `IF EXISTS (SELECT 1 FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(${lit(target)}) AND name = ${lit(indexName)}) ALTER TABLE ${target} DROP CONSTRAINT ${q(indexName)}; ELSE DROP INDEX ${q(indexName)} ON ${target};`,
            params: []
        };
    },

    getAddPrimaryKeyQuery(table: string, primaryKeys: string[], schema?: string): QueryInput {
        return getAddPrimaryKeyQuery("sqlserver", table, primaryKeys, schema);
    },

    getUniqueIndexesQuery(table: string, columnName?: string, schema?: string): QueryInput {
        let query = `
            SELECT i.name AS index_name, STRING_AGG(c.name, ', ') AS columns
            FROM sys.indexes i
            JOIN sys.index_columns ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
            JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
            JOIN sys.tables t ON t.object_id = i.object_id
            JOIN sys.schemas s ON s.schema_id = t.schema_id
            WHERE i.is_unique = 1 AND i.is_primary_key = 0
              AND t.name = @p0
        `;
        const params: string[] = [table];

        if (schema) {
            query += ` AND s.name = @p${params.length}`;
            params.push(schema);
        }
        if (columnName) {
            query += ` AND c.name = @p${params.length}`;
            params.push(columnName);
        }

        query += ` GROUP BY i.name;`;

        return { query, params };
    },

    generateConstraintConflictBreakdownQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, schema?: string, stagingPrefix?: string): QueryInput {
        const schemaPrefix = schema ? `${q(schema)}.` : "";
        const tempTable = getTempTableName(table, stagingPrefix);
        const t1 = "t1";
        const t2 = "t2";

        const primaryMismatch = structure.primary.length
            ? structure.primary
                .map(col => `((${t1}.${q(col)} <> ${t2}.${q(col)}) OR (${t1}.${q(col)} IS NULL AND ${t2}.${q(col)} IS NOT NULL) OR (${t1}.${q(col)} IS NOT NULL AND ${t2}.${q(col)} IS NULL))`)
                .join(" OR ")
            : "1=0";

        const live = `${schemaPrefix}${q(table)}`;
        const staged = `${schemaPrefix}${q(tempTable)}`;
        const uniques = Object.entries(structure.uniques).map(([indexName, cols]) => ({
            alias: q(indexName),
            sameUnique: cols.map(col => `${t1}.${q(col)} = ${t2}.${q(col)}`).join(" AND "),
        }));

        // Joining on the PK mismatch instead would visit every (live, staged) row pair, quadratic in load size.
        const indexed = `SELECT ${uniques.map(({ alias, sameUnique }) =>
            `(SELECT COUNT(*) FROM ${live} ${t1} JOIN ${staged} ${t2} ON ${sameUnique} WHERE ${primaryMismatch}) AS ${alias}`).join(", ")}`;
        const pairwise = `SELECT ${uniques.map(({ alias, sameUnique }) =>
            `SUM(CASE WHEN ${sameUnique} THEN 1 ELSE 0 END) AS ${alias}`).join(", ")} FROM ${live} ${t1} JOIN ${staged} ${t2} ON (${primaryMismatch})`;

        // Joining a new staging table builds column statistics (~10ms each), so pairwise wins for few row pairs.
        // EXEC compiles only the chosen branch; an unreadable row count falls to the indexed one.
        const rowCount = (qualified: string) => `(SELECT SUM(rows) FROM sys.partitions WHERE object_id = OBJECT_ID(${escapeLiteral(qualified, "sqlserver")}) AND index_id IN (0, 1))`;
        const exec = (sql: string) => `EXEC(${escapeLiteral(sql, "sqlserver")})`;
        const query = `IF ${rowCount(live)} * ${rowCount(staged)} <= ${PAIRWISE_LIMIT} ${exec(pairwise)} ELSE ${exec(indexed)};`;

        return {
            query,
            params: []
        };
    }
};
