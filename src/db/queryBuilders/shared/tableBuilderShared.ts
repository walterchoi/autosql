import type { ColumnDefinition, DialectConfig, MetadataHeader, QueryInput, supportedDialects } from "../../../config/types";
import { assertSafeLength, assertSafeTypeToken, escapeIdentifier, renderColumnDefault } from "../../utils/escape";
import { generateSafeConstraintName } from "../../../helpers/utilities";

// `schemaPrefix` comes from the caller because SQL Server defaults to "dbo" and the others to no prefix.
export function buildCreateIndexQueries(dialect: supportedDialects, table: string, indexes: string[], remainingIndexSlots: number, schemaPrefix: string): QueryInput[] {
    const q = (name: string) => escapeIdentifier(name, dialect);
    const queries: QueryInput[] = [];
    const limitedIndexes = indexes.slice(0, remainingIndexSlots);
    for (const index of limitedIndexes) {
        if (!index) continue;
        const indexName = generateSafeConstraintName(table, index, "index");
        queries.push({
            query: `CREATE INDEX ${q(indexName)} ON ${schemaPrefix}${q(table)} (${q(index)});`,
            params: []
        });
    }
    return queries;
}

export function requireType(columnName: string, column: ColumnDefinition): string {
    if (!column.type) throw new Error(`Missing type for column ${columnName}`);
    return column.type;
}

export function serverTypeOf(type: string, cfg: DialectConfig): string {
    const local = type.toLowerCase();
    return assertSafeTypeToken(cfg.translate.localToServer[local] || local);
}

/** `(12)`, or `(12,3)` for a type that has decimals. */
export function lengthSuffix(column: ColumnDefinition, serverType: string, cfg: DialectConfig): string {
    return `(${assertSafeLength(column.length ?? 0)}${column.decimal && cfg.decimals.includes(serverType) ? `,${assertSafeLength(column.decimal)}` : ""})`;
}

export function nullabilityAndDefault(column: ColumnDefinition, cfg: DialectConfig): string {
    const fallback = column.default !== undefined && !column.autoIncrement ? ` DEFAULT ${renderColumnDefault(column.default, cfg)}` : "";
    return `${column.allowNull ? "" : " NOT NULL"}${fallback}`;
}

/** For a column added to a table with rows. A required one fails without a DEFAULT; their true creation time is unknown. */
export function addedColumnRules(column: ColumnDefinition, cfg: DialectConfig): string {
    const backfill = column.default === undefined && !column.allowNull && column.calculated;
    return `${nullabilityAndDefault(column, cfg)}${backfill ? " DEFAULT CURRENT_TIMESTAMP" : ""}`;
}

/** The key clauses of a new table, and the plain indexes that still fit under the dialect's limit. */
export function keyClauses(dialect: supportedDialects, table: string, headers: MetadataHeader, maxIndexCount: number) {
    const q = (name: string) => escapeIdentifier(name, dialect);
    const having = (flag: "primary" | "unique" | "index") => Object.keys(headers).filter(name => headers[name][flag]);
    const primary = having("primary");
    const slots = maxIndexCount - (primary.length > 0 ? 1 : 0); // the primary key counts toward the limit
    const unique = having("unique").slice(0, slots);
    const uniqueClause = (name: string) => dialect === "mysql" ? `UNIQUE(${q(name)})` : `CONSTRAINT ${q(generateSafeConstraintName(table, name, "unique"))} UNIQUE(${q(name)})`;
    return {
        clauses: [
            ...(primary.length > 0 ? [`PRIMARY KEY (${primary.map(q).join(", ")})`] : []),
            ...(unique.length > 0 ? [unique.map(uniqueClause).join(", ")] : []),
        ],
        indexes: having("index"),
        remainingIndexSlots: slots - unique.length,
    };
}
