import { DateOrderError } from "../errors";
import type { DatabaseConfig, DataRow, DateOrder, MetadataHeader } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { isNullValue } from "./utilities";

const DAY_AND_MONTH = /^(\d{2})[-/.](\d{2})[-/.](\d{4})$/;

function dayAndMonth(value: unknown): [string, string, string] | null {
    // Checked by hand first: this runs on every cell of a load.
    if (typeof value !== "string" || value.length !== 10 || value.charCodeAt(2) < 45 || value.charCodeAt(2) > 47) return null;
    const match = DAY_AND_MONTH.exec(value);
    return match && [match[1], match[2], match[3]];
}

const EARLIEST_YEAR = 1900;
const LATEST_YEAR = 2100;

/** A real day of a year a date could have: a code such as 13-05-4410 is neither. 31 December 9999 is how systems write "no end". */
export function isPlausibleDate([first, second, year]: [string, string, string]): boolean {
    const [a, b, y] = [Number(first), Number(second), Number(year)];
    // Only a part over 12 says which is which; with neither, both orders are real days or neither is.
    const [day, month] = b > 12 ? [b, a] : [a, b];
    const date = new Date(Date.UTC(y, month - 1, day));
    if (y === 9999) return month === 12 && day === 31;
    return y >= EARLIEST_YEAR && y <= LATEST_YEAR && date.getUTCMonth() === month - 1 && date.getUTCDate() === day;
}

// Carried on the result, so that a later chunk knows which columns may still lend.
const LENDS = Symbol("columns that may lend their order");
const NEVER = Symbol("columns that hold something else");
// A column that contradicts itself settles on nothing, but its proofs still block.
const PROVEN = Symbol("orders some value has proved");
type Orders = Record<string, DateOrder | null> & { [LENDS]?: string[]; [NEVER]?: string[]; [PROVEN]?: DateOrder[] };

/** 26/03/2026 can only be day first. A column's own dates decide; failing that, the rest of the load, if it all agrees and one of
 * the columns saying so holds nothing but believable dates. `known` holds what earlier chunks settled. Null: nothing settled it,
 * or the column contradicts itself. */
export function resolveDateOrders(rows: DataRow[], config: DatabaseConfig, known: Orders = {}): Record<string, DateOrder | null> {
    const evidence = new Map<string, Set<DateOrder>>();
    const never = new Set(known[NEVER]);
    for (const row of rows) {
        for (const column in row) {
            const value: unknown = row[column];
            if (value === null || value === undefined || isNullValue(value, config)) continue;
            const date = dayAndMonth(value);
            if (!date || !isPlausibleDate(date)) never.add(column);
            if (!date || date[0] === date[1]) continue;
            let own = evidence.get(column);
            if (!own) evidence.set(column, own = new Set());
            if (Number(date[0]) > 12) own.add("DMY");
            else if (Number(date[1]) > 12) own.add("MDY");
        }
    }
    const proven = new Set([...known[PROVEN] ?? [], ...[...evidence.values()].flatMap(own => [...own])]);
    const all = new Set([...Object.values(known).filter(order => order !== null), ...proven]);
    const only = (orders: Set<DateOrder>): DateOrder | null => orders.size === 1 ? [...orders][0] : null;
    const lenders = [...new Set([...known[LENDS] ?? [], ...[...evidence].filter(([, own]) => own.size > 0).map(([column]) => column)])]
        .filter(column => !never.has(column));
    // Any column that disagrees blocks the borrowing; only a column of dates may start it.
    const shared = only(all);
    const lent = lenders.some(column => evidence.get(column)?.has(shared as DateOrder) || known[column] === shared) ? shared : null;
    const result: Orders = { ...known };
    for (const [column, own] of evidence) {
        result[column] = config.dateOrder ?? known[column] ?? (own.size > 0 ? only(own) : lent);
    }
    result[LENDS] = lenders;
    result[NEVER] = [...never];
    result[PROVEN] = [...proven];
    return result;
}

// A day, a month and a year with a one digit part, a two digit year or a time: written like a date, and not yet read as one.
const UNREAD_DATE = /^\s*\d{1,2}[-/.]\d{1,2}[-/.](?:\d{4}|\d{2})(?:(?:\s*,\s*|[ T])\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:\s*[AaPp]\.?[Mm]\.?)?(?:\s*(?:Z|[+-]\d{2}:?\d{2}))?)?\s*$/;

export function isUnreadDate(value: unknown): boolean {
    return typeof value === "string" && dayAndMonth(value) === null && UNREAD_DATE.test(value);
}

const FIX = "Set dateOrder to 'DMY' or 'MDY', or send dates as YYYY-MM-DD.";

/** Never swaps day and month to make a date fit: 3 April stored as 4 March looks valid and can't be spotted later. */
export function toIsoDate(value: unknown, column: string, config?: DatabaseConfig): unknown {
    const date = dayAndMonth(value);
    if (!date) return value;
    const order = config?.columnDateOrders?.[column] ?? config?.dateOrder ?? null;
    if (order === null && date[0] !== date[1]) throw new DateOrderError(unsettledDates(column));
    const [day, month] = order === "MDY" ? [date[1], date[0]] : [date[0], date[1]];
    if (Number(month) > 12) throw new DateOrderError(`Column "${column}" has a date that doesn't fit dateOrder '${order ?? ""}'. ${FIX}`);
    return `${date[2]}-${month}-${day}`;
}

export function unsettledDates(column: string): string {
    return `Column "${column}" is a date, but this load doesn't show whether its dates are day first or month first. ${FIX}`;
}

/** Text can still be converted later; a wrongly read date can't. */
export function keepUnsettledDatesAsText(metaData: MetadataHeader, config: DatabaseConfig): void {
    for (const [column, order] of Object.entries(config.columnDateOrders ?? {})) {
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- a later chunk may lack the column
        if (order === null && GROUPINGS.dateGroup.includes(metaData[column]?.type ?? "")) {
            metaData[column] = { ...metaData[column], type: "varchar", length: Math.max(metaData[column].length ?? 0, 10) };
        }
    }
}
