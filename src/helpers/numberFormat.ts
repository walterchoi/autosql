import { REGEX_PATTERNS } from "../config/regex";
import type { DataRow } from "../config/types";

// A dataset is assumed to use one locale, so a value that fits only one layout, in ANY column, settles every column.
// Version strings ("1.2.3") and IPs fail the 3-digit-group regex and never vote.

export type SeparatorDecision =
    | { thousands: string; decimal: string }
    | { conflict: true }                      // both layouts present: mixed or corrupt data
    | null;                                   // not enough evidence

// "us" = 1,234.56 (also UK, and IN since Indian grouping shares the separators); "eu" = 1.234,56; null = no evidence.
export function classifySeparatorFormat(value: unknown): "us" | "eu" | null {
    if (typeof value !== "string") return null;
    let s = value.trim();
    if (!s.includes(",") && !s.includes(".")) return null;
    if (!(REGEX_PATTERNS.number.test(s) || REGEX_PATTERNS.decimal.test(s))) return null;
    if (s.startsWith("-")) s = s.slice(1);

    const commaCount = (s.match(/,/g) || []).length;
    const dotCount = (s.match(/\./g) || []).length;

    if (commaCount >= 2) return "us";  // "1,234,567": a repeated separator can only be thousands
    if (dotCount >= 2) return "eu";    // "1.234.567"
    if (commaCount === 1 && dotCount === 1) {
        return s.lastIndexOf(".") > s.lastIndexOf(",") ? "us" : "eu";
    }
    if (commaCount === 1) {
        // A lone separator is a decimal unless it could be a thousands group (exactly 3 digits after, at most 3 before).
        const [before, after] = s.split(",");
        if (after.length !== 3 || before.length > 3) return "eu";
        return null; // "1,234" is ambiguous
    }
    if (dotCount === 1) {
        const [before, after] = s.split(".");
        if (after.length !== 3 || before.length > 3) return "us";
        return null; // "1.234" is ambiguous
    }
    return null;
}

// Raise `minEvidence` so stray values can neither set the format nor count as a conflict.
export function resolveDatasetSeparators(data: DataRow[], minEvidence = 1): SeparatorDecision {
    let us = 0;
    let eu = 0;
    for (const row of data) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- raw caller data; a row can be null or a non-object.
        if (!row || typeof row !== "object") continue;
        for (const key in row) {
            const vote = classifySeparatorFormat(row[key]);
            if (vote === "us") us++;
            else if (vote === "eu") eu++;
        }
        if (us >= minEvidence && eu >= minEvidence) break; // more rows cannot undo a conflict
    }

    const usPresent = us >= minEvidence;
    const euPresent = eu >= minEvidence;
    if (usPresent && euPresent) return { conflict: true };
    if (usPresent) return { thousands: ",", decimal: "." };
    if (euPresent) return { thousands: ".", decimal: "," };
    return null;
}
