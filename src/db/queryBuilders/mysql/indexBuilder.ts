import type { QueryInput } from "../../../config/types";
import { qualify, escapeIdentifier } from "../../utils/escape";
import { buildConflictQuery, getAddPrimaryKeyQuery } from "../shared/indexBuilderShared";

const q = (name: string) => escapeIdentifier(name, "mysql");
const at = (table: string, schema?: string) => qualify(table, "mysql", schema);

// A namespace of query builders, not a data constant, so PascalCase is deliberate.
// eslint-disable-next-line @typescript-eslint/naming-convention
export const MySQLIndexQueryBuilder = {
    getPrimaryKeysQuery(table: string, schema?: string): QueryInput {
        return {
            query: `
                SELECT COLUMN_NAME 
                FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE 
                WHERE TABLE_NAME = ? 
                ${schema ? "AND TABLE_SCHEMA = ?" : ""}
                AND CONSTRAINT_NAME = 'PRIMARY';
            `,
            params: schema ? [table, schema] : [table]
        };
    },

    getForeignKeyConstraintsQuery(table: string, schema?: string): QueryInput {
        return {
            query: `
                SELECT TABLE_NAME, COLUMN_NAME, CONSTRAINT_NAME, REFERENCED_TABLE_NAME, REFERENCED_COLUMN_NAME 
                FROM INFORMATION_SCHEMA.KEY_COLUMN_USAGE 
                WHERE REFERENCED_TABLE_NAME = ? 
                ${schema ? "AND TABLE_SCHEMA = ?" : ""};
            `,
            params: schema ? [table, schema] : [table]
        };
    },

    getViewDependenciesQuery(table: string, schema?: string): QueryInput {
        return {
            query: `
                SELECT TABLE_NAME 
                FROM INFORMATION_SCHEMA.VIEWS 
                WHERE VIEW_DEFINITION LIKE CONCAT('%', ?, '%') 
                ${schema ? "AND TABLE_SCHEMA = ?" : ""};
            `,
            params: schema ? [table, schema] : [table]
        };
    },

    getDropPrimaryKeyQuery(table: string, schema?: string): QueryInput {
        return {
            query: `ALTER TABLE ${at(table, schema)} DROP PRIMARY KEY;`,
            params: []
        };
    },

    getDropUniqueConstraintQuery(table: string, indexName: string, schema?: string): QueryInput {
        return {
          query: `DROP INDEX ${q(indexName)} ON ${at(table, schema)};`,
          params: []
        };
    },

    getAddPrimaryKeyQuery(table: string, primaryKeys: string[], schema?: string): QueryInput {
        return getAddPrimaryKeyQuery("mysql", table, primaryKeys, schema);
    },

    getUniqueIndexesQuery(table: string, columnName?: string, schema?: string, unique = true): QueryInput {
        let query = `
            SELECT DISTINCT index_name, GROUP_CONCAT(column_name ORDER BY seq_in_index) AS columns
            FROM information_schema.statistics
            WHERE table_name = ?
            AND non_unique = ${unique ? 0 : 1}
            AND index_name != 'PRIMARY'
        `;
        
        const params = [table];
    
        if (columnName) {
            query += " AND column_name = ?";
            params.push(columnName);
        }

        if (schema) {
            query += " AND table_schema = ?";
            params.push(schema);
        }
    
        query += " GROUP BY index_name;";
    
        return { query, params };
    },

    generateConstraintConflictBreakdownQuery(table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, schema?: string, stagingPrefix?: string): QueryInput {
        return buildConflictQuery("mysql", "!=", table, structure, schema, stagingPrefix);
    }
};
