import type { supportedDialects, DialectConfig } from "../../config/types";

/** Identifiers, type tokens and lengths come from caller data (JSON keys, `config.metaData`) and are interpolated
 * into SQL, so they must be escaped here. Data values are parameter-bound. */

const IDENTIFIER_QUOTE: Record<supportedDialects, string> = {
    mysql: "`",
    pgsql: '"',
    sqlserver: "]", // only the closing bracket needs doubling
};

// Postgres SILENTLY TRUNCATES past its limit, which can collide two distinct names, so fail loudly instead.
const IDENTIFIER_MAX_LENGTH: Record<supportedDialects, number> = {
    mysql: 64,
    pgsql: 63,
    sqlserver: 128,
};

/** Stops injection through names such as the JSON key `` a`, ADD COLUMN evil TEXT, ADD COLUMN `b ``. */
export function escapeIdentifier(name: string, dialect: supportedDialects): string {
    if (typeof name !== "string" || name.length === 0) {
        throw new Error(`Invalid SQL identifier: expected a non-empty string, received ${JSON.stringify(name)}`);
    }
    if (name.includes("\0")) {
        throw new Error(`Invalid SQL identifier: NUL byte is not permitted (${JSON.stringify(name)})`);
    }
    // Each dialect counts differently: Postgres UTF-8 bytes, MySQL code points, SQL Server UTF-16 units.
    const maxLen = IDENTIFIER_MAX_LENGTH[dialect];
    let length: number;
    let unit: string;
    if (dialect === "pgsql") { length = Buffer.byteLength(name, "utf8"); unit = "bytes"; }
    // eslint-disable-next-line @typescript-eslint/no-misused-spread -- deliberate code-point count.
    else if (dialect === "mysql") { length = [...name].length; unit = "characters"; }
    else { length = name.length; unit = "characters"; }
    if (length > maxLen) {
        throw new Error(`Invalid SQL identifier: "${name}" (${length} ${unit}) exceeds the ${maxLen}-${unit === "bytes" ? "byte" : "character"} identifier limit for ${dialect}; shorten the underlying table/column name (autosql derives staging/history names from it, so it can exceed the limit even when the base name does not).`);
    }
    // The [ ] pair is asymmetric, so it can't use the symmetric doubling below.
    if (dialect === "sqlserver") {
        return `[${name.split("]").join("]]")}]`;
    }
    const quote = IDENTIFIER_QUOTE[dialect];
    return `${quote}${name.split(quote).join(quote + quote)}${quote}`;
}

/** Quotes schema and table separately, so a dot in either stays part of the name (A13). */
export function qualify(table: string, dialect: supportedDialects, schema?: string): string {
    return `${schema ? `${escapeIdentifier(schema, dialect)}.` : ""}${escapeIdentifier(table, dialect)}`;
}

/** `position` counts from 1. mssql's names count from 0. */
export function placeholder(dialect: supportedDialects, position: number): string {
    return dialect === "mysql" ? "?" : dialect === "pgsql" ? `$${position}` : `@p${position - 1}`;
}

/** Only for values that can't be parameter-bound, such as a column DEFAULT.
 * Backslashes are escaped for MySQL only: Postgres treats `\` literally with standard_conforming_strings on (default). */
export function escapeLiteral(value: string | number | boolean, dialect: supportedDialects): string {
    const asString = String(value);
    if (asString.includes("\0")) {
        throw new Error(`Invalid SQL literal: NUL byte is not permitted`);
    }
    let escaped = asString.split("'").join("''");
    if (dialect === "mysql") {
        escaped = escaped.split("\\").join("\\\\");
    }
    // Without N, SQL Server converts the text to the database's code page. That turns names it lacks into "?", and
    // look-alikes such as a full-width bracket into real ones, which can end a quoted name in dynamic SQL.
    return `${dialect === "sqlserver" ? "N" : ""}'${escaped}'`;
}

const SAFE_TYPE_TOKEN = /^[a-z][a-z0-9_ ]*$/i;

/** Punctuation is refused: lengths are appended separately, so a legitimate type never contains it. */
export function assertSafeTypeToken(type: string): string {
    if (typeof type !== "string" || !SAFE_TYPE_TOKEN.test(type)) {
        throw new Error(`Invalid SQL column type: ${JSON.stringify(type)}`);
    }
    return type;
}

/** Stops a caller splicing in something like `"255) NOT NULL, ADD COLUMN ..."`. */
export function assertSafeLength(value: number, label = "length"): number {
    const n = typeof value === "number" ? value : Number(value);
    if (!Number.isInteger(n) || n < 0) {
        throw new Error(`Invalid SQL ${label}: expected a non-negative integer, received ${JSON.stringify(value)}`);
    }
    return n;
}

/** Defaults are emitted verbatim, so anything that could end the column definition and inject DDL is refused. */
export function assertSafeDefaultExpression(expr: string): void {
    if (/[;,\0]|--|\/\*|\*\//.test(expr)) {
        throw new Error(`Unsafe SQL DEFAULT expression: ${JSON.stringify(expr)}`);
    }
    if (((expr.match(/'/g) || []).length) % 2 !== 0) {
        throw new Error(`Unsafe SQL DEFAULT expression (unbalanced quote): ${JSON.stringify(expr)}`);
    }
}

/** Defaults are SQL expressions, so a string default must be quoted by the caller (e.g. `"'active'"`). */
export function renderColumnDefault(value: unknown, dialectConfig: DialectConfig): string {
    // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- most values have no translation entry
    if (typeof value === "string" && dialectConfig.defaultTranslation[value] !== undefined) {
        return dialectConfig.defaultTranslation[value];
    }
    if (value === null || value === undefined) return "NULL";
    if (typeof value === "boolean" || typeof value === "number" || typeof value === "bigint") return String(value);
    if (typeof value !== "string") {
        throw new Error(`Unsupported column default value of type '${typeof value}'; expected a string, number, bigint, boolean, null, or undefined.`);
    }
    assertSafeDefaultExpression(value);
    return value;
}
