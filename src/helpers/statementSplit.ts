/** SQL Server takes no more rows than this in one VALUES list. */
export const SQLSERVER_MAX_VALUES_ROWS = 1_000;

/**
 * MySQL sends values inside the statement text, so its limit is the statement's size
 * (`max_allowed_packet`, 4 MB on older servers). Counted before escaping, which can double a string.
 */
export const MYSQL_STATEMENT_BYTES = 1_000_000;

/** A rough count of what one value adds to a statement's text. */
export function valueBytes(value: unknown): number {
    // Quotes, a comma and a little more.
    const overhead = 4;
    if (value === null || value === undefined) return overhead;
    if (typeof value === "string") return Buffer.byteLength(value) + overhead;
    if (typeof value === "number" || typeof value === "boolean") return String(value).length + overhead;
    if (Buffer.isBuffer(value)) return value.length * 2 + overhead;
    if (value instanceof Date) return 24 + overhead;
    if (typeof value === "object") return Buffer.byteLength(JSON.stringify(value)) + overhead;
    // A number, boolean or bigint: none is longer than this written out.
    return 40 + overhead;
}

/** Splits rows into statements under both limits. A row over the byte limit still goes, alone. */
export function splitForStatements<T>(rows: T[], maxRows: number, maxBytes = Infinity, bytesOf: (row: T) => number = () => 0): T[][] {
    const parts: T[][] = [];
    let part: T[] = [];
    let bytes = 0;
    for (const row of rows) {
        const size = maxBytes === Infinity ? 0 : bytesOf(row);
        if (part.length > 0 && (part.length >= maxRows || bytes + size > maxBytes)) {
            parts.push(part);
            part = [];
            bytes = 0;
        }
        part.push(row);
        bytes += size;
    }
    if (part.length > 0) parts.push(part);
    return parts;
}
