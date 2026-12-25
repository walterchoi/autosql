/** COPY and LOAD DATA share one tab-delimited format; values arrive already sqlized, so only framing happens here. */

export function escapeCopyValue(value: unknown): string {
    if (value === null || value === undefined) return "\\N";
    let s: string;
    if (typeof value === "string") s = value;
    else if (typeof value === "number" || typeof value === "boolean" || typeof value === "bigint") s = String(value);
    else throw new Error(`escapeCopyValue: unsupported value type "${typeof value}" for bulk load — values must already be sqlized to a string/number/boolean/bigint/null.`);
    if (!/[\\\t\n\r]/.test(s)) return s;
    return s
        .replace(/\\/g, "\\\\")
        .replace(/\t/g, "\\t")
        .replace(/\n/g, "\\n")
        .replace(/\r/g, "\\r");
}

export function serializeRowsToCopyText(rows: unknown[][]): string {
    let out = "";
    for (const row of rows) {
        for (let i = 0; i < row.length; i++) {
            if (i > 0) out += "\t";
            out += escapeCopyValue(row[i]);
        }
        out += "\n";
    }
    return out;
}
