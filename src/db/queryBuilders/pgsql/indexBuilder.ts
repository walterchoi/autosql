import type { QueryInput } from "../../../config/types";
import { qualify, escapeIdentifier, escapeLiteral } from "../../utils/escape";
import { buildConflictQuery, getAddPrimaryKeyQuery } from "../shared/indexBuilderShared";

const q = (name: string) => escapeIdentifier(name, "pgsql");
const at = (table: string, schema?: string) => qualify(table, "pgsql", schema);

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const PostgresIndexQueryBuilder = {
    getPrimaryKeysQuery(table: string, schema?: string): QueryInput {
        const qualified = at(table, schema);
        return {
            query: `
                SELECT a.attname AS column_name
                FROM pg_index i
                JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                WHERE i.indrelid = ${escapeLiteral(qualified, "pgsql")}::regclass
                AND i.indisprimary;
            `,
            params: []
        };
    },

    getForeignKeyConstraintsQuery(table: string, schema?: string): QueryInput {
        const qualified = at(table, schema);
        return {
            query: `
                SELECT conname AS constraint_name, conrelid::regclass AS table_name 
                FROM pg_constraint 
                WHERE confrelid = ${escapeLiteral(qualified, "pgsql")}::regclass;
            `,
            params: []
        };
    },

    getViewDependenciesQuery(table: string, schema?: string): QueryInput {
        return {
            query: schema
                ? `SELECT viewname FROM pg_views WHERE schemaname = $1 AND definition LIKE '%' || $2 || '%';`
                : `SELECT viewname FROM pg_views WHERE definition LIKE '%' || $1 || '%';`,
            params: schema ? [schema, table] : [table]
        };
    },

    getDropPrimaryKeyQuery(table: string, schema?: string): QueryInput {
        return {
            query: `ALTER TABLE ${at(table, schema)} DROP CONSTRAINT IF EXISTS ${q(`${table}_pkey`)};`,
            params: []
        };
    },

    getDropUniqueConstraintQuery(table: string, indexName: string, schema?: string): QueryInput {
        // Only one of the two exists: a constraint owns its index, but CREATE UNIQUE INDEX makes no constraint.
        return {
          query: `ALTER TABLE ${at(table, schema)} DROP CONSTRAINT IF EXISTS ${q(indexName)}; DROP INDEX IF EXISTS ${at(indexName, schema)};`,
          params: []
        };
    },

    getAddPrimaryKeyQuery(table: string, primaryKeys: string[], schema?: string): QueryInput {
        return getAddPrimaryKeyQuery("pgsql", table, primaryKeys, schema);
    },

    getUniqueIndexesQuery(table: string, columnName?: string, schema?: string, unique = true): QueryInput {
        // relname isn't schema-qualified: without the pg_namespace join, a same-named table in another schema matches.
        let query = `
            SELECT i.relname AS index_name, array_to_string(array_agg(a.attname), ', ') AS columns
            FROM pg_index ix
            JOIN pg_class i ON i.oid = ix.indexrelid
            JOIN pg_class t ON t.oid = ix.indrelid
            JOIN pg_namespace n ON n.oid = t.relnamespace
            JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = ANY(ix.indkey)
            WHERE t.relname = $1
            AND ix.indisunique = ${unique ? "true" : "false"} AND NOT ix.indisprimary
        `;

        const params = [table];

        if (columnName) {
            query += ` AND a.attname = $${params.length + 1}`;
            params.push(columnName);
        }

        if (schema) {
            query += ` AND n.nspname = $${params.length + 1}`;
            params.push(schema);
        }

        query += " GROUP BY i.relname;";

        return { query, params };
    },

    generateConstraintConflictBreakdownQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, schema?: string, stagingPrefix?: string): QueryInput {
        return buildConflictQuery("pgsql", "IS DISTINCT FROM", table, structure, schema, stagingPrefix);
    }
};
