import type { Database } from "../db/database";
import type { DataRow, DateOrder, MetadataHeader, QueryWithParams } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { escapeIdentifier, placeholder, qualify } from "../db/utils/escape";
import { primaryKeysOf } from "../db/queryBuilders/shared/insertBuilderShared";
import { bothReadings } from "./dateOrder";

/** Rows to look up. Enough to judge by, and few enough for every database's limit on parameters. */
const LOOK_UP = 200;
/** One could be a date that really changed from 3 April to 4 March. */
const AGREEING_DATES = 2;

/** Rows that were loaded before show how a source writes its dates: if 03/04/2026 is stored as 3 April, it writes the day first.
 * Fills in `orders` where the load itself settled nothing. */
export async function learnFromStoredDates(db: Database, table: string, existing: MetadataHeader | null, rows: DataRow[], orders: Record<string, DateOrder | null>): Promise<void> {
    const isDate = (column: string) => GROUPINGS.dateGroup.includes(existing?.[column]?.type ?? "") && existing?.[column]?.type !== "time";
    const unclear = Object.keys(orders).filter(column => orders[column] === null && isDate(column));
    const keys = existing ? primaryKeysOf(existing) : [];
    if (!existing || unclear.length === 0 || keys.length === 0 || keys.some(isDate)) return;

    const sent = new Map<string, DataRow>();
    for (const row of rows) {
        if (sent.size >= LOOK_UP) break;
        if (keys.every(key => ["string", "number", "bigint"].includes(typeof row[key])) && unclear.some(column => bothReadings(row[column]))) sent.set(JSON.stringify(keys.map(key => String(row[key]))), row);
    }
    if (sent.size === 0) return;

    const { sqlDialect: dialect, schema } = db.getConfig();
    const q = (name: string) => escapeIdentifier(name, dialect);
    const day = (column: string) => dialect === "mysql" ? `DATE_FORMAT(${q(column)}, '%Y-%m-%d')` : dialect === "pgsql" ? `to_char(${q(column)}, 'YYYY-MM-DD')` : `CONVERT(char(10), ${q(column)}, 23)`;
    const text = (column: string) => dialect === "mysql" ? `CAST(${q(column)} AS CHAR)` : dialect === "pgsql" ? `${q(column)}::text` : `CONVERT(nvarchar(450), ${q(column)})`;
    const params: unknown[] = [];
    const where = [...sent.values()].map(row => `(${keys.map(key => { params.push(row[key]); return `${q(key)} = ${placeholder(dialect, params.length)}`; }).join(" AND ")})`).join(" OR ");
    const query: QueryWithParams = { query: `SELECT ${[...keys.map((key, i) => `${text(key)} AS k${i}`), ...unclear.map((column, i) => `${day(column)} AS d${i}`)].join(", ")} FROM ${qualify(table, dialect, schema)} WHERE ${where}`, params };
    // Only a clue: without it the load is refused as before.
    const found = await db.runQuery(query, 1);
    for (const [i, column] of unclear.entries()) {
        const agreeing = { DMY: new Set<string>(), MDY: new Set<string>() };
        for (const stored of found.results ?? []) {
            const readings = bothReadings(sent.get(JSON.stringify(keys.map((_, k) => String(stored[`k${k}`]))))?.[column]);
            if (!readings) continue;
            for (const order of ["DMY", "MDY"] as const) if (readings[order] === stored[`d${i}`]) agreeing[order].add(readings[order]);
        }
        const [order, other] = agreeing.DMY.size > 0 ? ["DMY", "MDY"] as const : ["MDY", "DMY"] as const;
        if (agreeing[order].size >= AGREEING_DATES && agreeing[other].size === 0) orders[column] = order;
    }
}
