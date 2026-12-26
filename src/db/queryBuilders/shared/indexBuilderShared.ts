import type { QueryInput, supportedDialects } from "../../../config/types";
import { getTempTableName } from "../../../helpers/utilities";
import { escapeIdentifier, qualify } from "../../utils/escape";

export function getAddPrimaryKeyQuery(dialect: supportedDialects, table: string, primaryKeys: string[], schema?: string): QueryInput {
    const q = (name: string) => escapeIdentifier(name, dialect);
    return {
        query: `ALTER TABLE ${qualify(table, dialect, schema)} ADD PRIMARY KEY (${primaryKeys.map(pk => q(pk)).join(", ")});`,
        params: []
    };
}

/** Counts staged rows that share a unique value with a stored row under another key. `differs` must be NULL-safe on Postgres. */
export function buildConflictQuery(dialect: supportedDialects, differs: string, table: string, structure: { uniques: Record<string, string[]>; primary: string[] }, schema?: string, stagingPrefix?: string): QueryInput {
    const q = (name: string) => escapeIdentifier(name, dialect);
    const live = qualify(table, dialect, schema), staged = qualify(getTempTableName(table, stagingPrefix), dialect, schema);
    const otherKey = structure.primary.map(col => `t1.${q(col)} ${differs} t2.${q(col)}`).join(" OR ") || "FALSE";

    // Joining on the PK mismatch instead would visit every (live, staged) row pair, quadratic in load size.
    const counts = Object.entries(structure.uniques).map(([indexName, cols]) => {
        const sameUnique = cols.map(col => `t1.${q(col)} = t2.${q(col)}`).join(" AND ");
        return `(SELECT COUNT(*) FROM ${live} t1 JOIN ${staged} t2 ON ${sameUnique} WHERE ${otherKey}) AS ${q(indexName)}`;
    });
    return { query: `SELECT\n${counts.join(",\n")};`, params: [] };
}
