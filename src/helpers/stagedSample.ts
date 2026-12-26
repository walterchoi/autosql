import type { DatabaseConfig, DataRow, MetadataHeader, QueryInput } from "../config/types";
import { escapeIdentifier, qualify } from "../db/utils/escape";
import { predictType } from "./columnTypes";
import { hasFraction } from "./metadata";
import { isNullValue } from "./utilities";

/** Up to this many rows are all kept, so an ordinary stream is read exactly as before. */
const KEEP_FIRST = 10_000;
const REMEMBER = 5_000;

interface ColumnSeen {
    /** Kinds of value met so far, such as a type, a null or a date that must be day first. */
    kinds: Set<string>;
    length: number;
    bytes: number;
    wholeDigits: number;
    fractionDigits: number;
    /** Values that brought nothing new. Null once the column proves mostly distinct. */
    dull: Set<string> | null;
}

/** Keeps the rows that settle a load's types, lengths and formats, and drops those that repeat what others showed.
 * Not enough to judge whether values are unique: see `canSample`. */
export class StagedSample {
    readonly rows: DataRow[] = [];
    total = 0;
    /** Set when the kept rows can't stand in for all of them. */
    needsAll = false;
    private readonly columns = new Map<string, ColumnSeen>();

    constructor(private readonly config: DatabaseConfig, private readonly names: string[], private readonly keepFirst = KEEP_FIRST) {}

    /** Some row lacked a field. */
    get hasGaps(): boolean { return [...this.columns.values()].some(seen => seen.kinds.has("absent")); }

    get complete(): boolean { return this.rows.length === this.total; }

    add(row: DataRow): void {
        this.total++;
        let news = false;
        for (const name of this.names) if (this.isNews(name, row[name] as string | null | undefined)) news = true;
        if (news || this.total <= this.keepFirst) this.rows.push(row);
    }

    private isNews(name: string, value: string | null | undefined): boolean {
        let seen = this.columns.get(name);
        if (!seen) this.columns.set(name, seen = { kinds: new Set(), length: 0, bytes: 0, wholeDigits: 0, fractionDigits: 0, dull: new Set() });
        if (value === undefined) return this.isNewKind(seen, "absent");
        if (value === null) return this.isNewKind(seen, "null");
        // Staging holds text only.
        const text = String(value);
        if (seen.dull?.has(text)) return false;

        let news = this.isNewKind(seen, this.kindOf(text));
        const raise = (what: "length" | "bytes" | "wholeDigits" | "fractionDigits", to: number) => { if (to > seen[what]) { seen[what] = to; news = true; } };
        raise("length", text.length);
        if (text.length * 3 > seen.bytes) raise("bytes", Buffer.byteLength(text));
        const number = /^-?(\d*)(?:\.(\d*))?/.exec(text);
        raise("wholeDigits", number?.[1].length ?? 0);
        raise("fractionDigits", number?.[2]?.length ?? 0);

        if (!news && seen.dull) {
            seen.dull.add(text);
            if (seen.dull.size > REMEMBER) seen.dull = null;
        }
        return news;
    }

    private isNewKind(seen: ColumnSeen, kind: string): boolean {
        if (seen.kinds.has(kind)) return false;
        seen.kinds.add(kind);
        return true;
    }

    /** Everything that a later step asks of a value, apart from its size. */
    private kindOf(text: string): string {
        if (isNullValue(text, this.config)) return `null text ${text}`;
        const type = predictType(text) ?? "none";
        // How a comma is read depends on the whole load, and so does the width of the number.
        if (text.includes(",") && /^-?[\d.,\s]+$/.test(text)) this.needsAll = true;
        const parts = /^(\d{2})[-/.](\d{2})[-/.]\d{4}$/.exec(text);
        const order = parts ? `${Number(parts[1]) > 12 ? "D" : "d"}${Number(parts[2]) > 12 ? "M" : "m"}${parts[1] === parts[2] ? "=" : ""}` : "";
        const zone = /:\d{2}.*?(Z|[+-]\d{2}:?\d{2})$/.exec(text)?.[1];
        const dots = Math.min(2, text.split(".").length - 1);
        // "1.234" could be grouped thousands, and "1234.5" shows that it isn't.
        const grouped = dots === 1 && /^-?\d{1,3}\.\d{3}$/.test(text);
        return [type, order, hasFraction(text), zone === "Z" ? "Z" : zone && "offset", dots, grouped, /^(true|false)$/i.test(text)].join("|");
    }
}

/** Whether a sample gives the same answers as all rows would. It can't show that values are unique, so the key must be settled. */
export function canSample(config: DatabaseConfig, primaryKey: string[] | undefined, existing: MetadataHeader | null): boolean {
    const declared = primaryKey ?? config.primaryKey;
    const keySettled = existing ? declared !== undefined || !config.updatePrimaryKey : declared !== undefined && declared.length > 0;
    return keySettled
        && !config.sampling && !config.booleanColumns?.length && !(config.numberFormatMinEvidence && config.numberFormatMinEvidence > 1)
        && config.thousandsSeparator === undefined && (existing !== null || !config.inferUnique);
}

/** `n`: how many different keys are staged. */
export function buildCountStagedKeysQuery(stagingTable: string, keys: string[], config: DatabaseConfig): QueryInput {
    const list = keys.map(key => escapeIdentifier(key, config.sqlDialect)).join(", ");
    return { query: `SELECT COUNT(*) AS n FROM (SELECT ${list} FROM ${qualify(stagingTable, config.sqlDialect, config.schema)} GROUP BY ${list}) k`, params: [] };
}
