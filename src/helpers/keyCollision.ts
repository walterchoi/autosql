import type { DatabaseConfig, MetadataHeader, QueryInput } from "../config/types";
import type { KeyComparisons } from "../db/database";
import { escapeIdentifier } from "../db/utils/escape";

/** Counts keys that differ as text but are equal to the database, such as ABC and abc on MySQL. Null if none can exist. */
export function buildKeyCollisionQuery(table: string, stagingTable: string, header: MetadataHeader, config: DatabaseConfig, comparisons: KeyComparisons = {}): QueryInput | null {
    // Postgres compares text exactly.
    if (config.sqlDialect === "pgsql") return null;
    const q = (name: string) => escapeIdentifier(name, config.sqlDialect);
    const keys = Object.keys(header).filter(column => header[column].primary);
    const textKeys = keys.filter(column => ["varchar", "text"].includes(header[column].type ?? ""));
    if (textKeys.length === 0) return null;

    const prefix = config.schema ? `${q(config.schema)}.` : "";
    const exact = (expression: string) => config.sqlDialect === "mysql" ? `BINARY ${expression}` : `CAST(CAST(${expression} AS NVARCHAR(450)) AS VARBINARY(900))`;
    const like = (k: string, expression: string) => k in comparisons ? comparisons[k](expression) : expression;
    const clash = (a: string, b: string) => `${keys.map(k => `${like(k, `${a}.${q(k)}`)} = ${like(k, `${b}.${q(k)}`)}`).join(" AND ")} AND (${textKeys.map(k => `${exact(`${a}.${q(k)}`)} <> ${exact(`${b}.${q(k)}`)}`).join(" OR ")})`;
    const staging = `${prefix}${q(stagingTable)}`;
    return {
        query: `SELECT (SELECT COUNT(*) FROM ${staging} s JOIN ${prefix}${q(table)} t ON ${clash("s", "t")}) + (SELECT COUNT(*) FROM ${staging} a JOIN ${staging} b ON ${clash("a", "b")}) AS clashes`,
        params: []
    };
}
