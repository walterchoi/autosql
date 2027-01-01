import { DateOrderError } from "../errors";
import type { DatabaseConfig, DataRow, DateOrder, MetadataHeader } from "../config/types";
import { GROUPINGS } from "../config/groupings";
import { isNullValue } from "./utilities";

/** 26/03/2026, 26-3-2026 or 26.3.2026 10:15 PM. Not 26/03/26, whose century is a guess. */
const DAY_AND_MONTH = /^\s*(\d{1,2})[-/.](\d{1,2})[-/.](\d{4})(?:(?:\s*,\s*|[ T])(\d{1,2}):(\d{2})(?::(\d{2})(\.\d+)?)?(?:\s*([AaPp])\.?[Mm]\.?)?\s*(Z|[+-]\d{2}:?\d{2})?)?\s*$/;

/** The two parts that could be the day, in the order written, with the year and, if there is one, the time as ISO writes it. */
type WrittenDate = [first: string, second: string, year: string, time: string];

const isSeparator = (code: number) => code >= 45 && code <= 47; // - . /

/** Rules nearly every value out without a pattern: this looks at each cell of a load. */
function couldBeWrittenDate(value: unknown): value is string {
    if (typeof value !== "string" || value.length < 6 || value.length > 50) return false;
    return isSeparator(value.charCodeAt(1)) || isSeparator(value.charCodeAt(2)) || value.charCodeAt(0) <= 32;
}

function dayAndMonth(value: unknown): WrittenDate | null {
    if (!couldBeWrittenDate(value)) return null;
    const match = DAY_AND_MONTH.exec(value);
    if (!match) return null;
    const [, first, second, year, hour, minute, seconds = "00", fraction = "", half, zone = ""] = match as (string | undefined)[] as string[];
    const parts = [first.padStart(2, "0"), second.padStart(2, "0"), year] as const;
    if ((hour as string | undefined) === undefined) return [...parts, ""];
    let hours = Number(hour);
    if ((half as string | undefined) !== undefined) {
        if (hours < 1 || hours > 12) return null;
        hours = hours % 12 + (half.toLowerCase() === "p" ? 12 : 0);
    }
    if (hours > 23 || Number(minute) > 59 || Number(seconds) > 59) return null;
    return [...parts, `T${String(hours).padStart(2, "0")}:${minute}:${seconds}${fraction}${zone}`];
}

/** What a value shows about its order, for the sample of a large stream, which must keep one of each. */
export function describeWrittenDate(text: string): string {
    const date = dayAndMonth(text);
    if (!date) return isUnreadDate(text) ? "unread" : ISO_DATE.test(text) && !isPlausibleIso(text) ? "iso?" : "";
    return `${isImpossible(date) ? "!" : ""}${Number(date[0]) > 12 ? "D" : "d"}${Number(date[1]) > 12 ? "M" : "m"}${date[0] === date[1] ? "=" : ""}${date[3] ? "T" : ""}${isPlausibleDate(date) ? "" : "?"}`;
}

const EARLIEST_YEAR = 1900;
const LATEST_YEAR = 2100;
/** 31 December of these is how systems write "no end". */
const NO_END_YEARS = [2999, 9999];

function dayExists(day: number, month: number, year: number): boolean {
    // Leap years repeat every 400 years, and JavaScript takes the years 0 to 99 for 1900 to 1999.
    return month >= 1 && month <= 12 && day >= 1 && day <= new Date(Date.UTC(2000 + year % 400, month, 0)).getUTCDate();
}

function isImpossible([first, second, year]: WrittenDate): boolean {
    const [a, b, y] = [Number(first), Number(second), Number(year)];
    return !dayExists(a, b, y) && !dayExists(b, a, y);
}

/** Written like 31/4/2026, a day that exists in neither order. */
export function isImpossibleDate(value: unknown): boolean {
    const date = dayAndMonth(value);
    return date !== null && isImpossible(date);
}

const ISO_DATE = /^(\d{4})-(\d{2})-(\d{2})(?:[T ]\d{2}:\d{2}\S*)?$/;

/** An ISO date needs no order, so it says nothing against the other dates in its column. */
function isPlausibleIso(value: unknown): boolean {
    if (value instanceof Date) return !Number.isNaN(value.getTime());
    const match = typeof value === "string" ? ISO_DATE.exec(value) : null;
    // With the year behind, this is day first.
    return match !== null && dayExists(Number(match[3]), Number(match[2]), Number(match[1])) && isPlausibleDate([match[3], match[2], match[1], ""]);
}

/** A real day of a year a date could have: a code such as 13-05-4410 is neither. */
function isPlausibleDate([first, second, year]: WrittenDate): boolean {
    const [a, b, y] = [Number(first), Number(second), Number(year)];
    // Only a part over 12 says which is which; with neither, both orders are real days or neither is.
    const [day, month] = b > 12 ? [b, a] : [a, b];
    const date = new Date(Date.UTC(y, month - 1, day));
    if (NO_END_YEARS.includes(y)) return month === 12 && day === 31;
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
    const read = (row: DataRow): void => {
        for (const column in row) {
            const value: unknown = row[column];
            if (config.addNested && typeof value === "object" && value !== null && config.nestedTables?.some(table => table.endsWith(`_${column}`))) {
                // The fields of a nested table's rows, which go by their own names.
                for (const item of [value].flat() as unknown[]) if (typeof item === "object" && item !== null && !Array.isArray(item)) read(item);
                continue;
            }
            const date = dayAndMonth(value);
            if ((!date || !isPlausibleDate(date)) && !never.has(column) && !isNullValue(value, config) && !isPlausibleIso(value)) never.add(column);
            if (!date || date[0] === date[1]) continue;
            let own = evidence.get(column);
            if (!own) evidence.set(column, own = new Set());
            if (Number(date[0]) > 12) own.add("DMY");
            else if (Number(date[1]) > 12) own.add("MDY");
        }
    };
    for (const row of rows) read(row);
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
        result[column] = config.columnDateOrders?.[column] ?? config.dateOrder ?? known[column] ?? (own.size > 0 ? only(own) : lent);
    }
    result[LENDS] = lenders;
    result[NEVER] = [...never];
    result[PROVEN] = [...proven];
    return result;
}

// Written like a date, but with a two digit year or a time that isn't one.
const LIKE_A_DATE = /^\s*\d{1,2}[-/.]\d{1,2}[-/.](?:\d{4}|\d{2})(?:(?:\s*,\s*|[ T])\d{1,2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:\s*[AaPp]\.?[Mm]\.?)?(?:\s*(?:Z|[+-]\d{2}:?\d{2}))?)?\s*$/;

export function isUnreadDate(value: unknown): boolean {
    return couldBeWrittenDate(value) && dayAndMonth(value) === null && LIKE_A_DATE.test(value);
}

/** True for a date that a database would read by its own settings. */
export function isWrittenDate(value: unknown): boolean {
    return dayAndMonth(value) !== null;
}

const FIX = "Set dateOrder to 'DMY' or 'MDY', or send dates as YYYY-MM-DD.";

const orderOf = (column: string, config?: DatabaseConfig): DateOrder | null => config?.columnDateOrders?.[column] ?? config?.dateOrder ?? null;

function readAs([first, second, year, time]: WrittenDate, order: DateOrder | null): string | null {
    const [day, month] = order === "MDY" ? [second, first] : [first, second];
    return Number(month) > 12 ? null : `${year}-${month}-${day}${time}`;
}

/** Never swaps day and month to make a date fit: 3 April stored as 4 March looks valid and can't be spotted later. */
export function toIsoDate(value: unknown, column: string, config?: DatabaseConfig): unknown {
    const date = dayAndMonth(value);
    if (!date) return value;
    const order = orderOf(column, config);
    if (order === null && date[0] !== date[1]) throw new DateOrderError(unsettledDates([column]), [column]);
    const iso = readAs(date, order);
    if (iso === null) throw new DateOrderError(`Column "${column}" has a date that doesn't fit dateOrder '${order ?? ""}'. ${FIX}`, [column]);
    return iso;
}

/** The two readings of a date, if they differ and both exist. */
export function bothReadings(value: unknown): { DMY: string; MDY: string } | null {
    const date = dayAndMonth(value);
    if (!date || date[0] === date[1]) return null;
    const dayFirst = readAs(date, "DMY"), monthFirst = readAs(date, "MDY");
    return dayFirst !== null && monthFirst !== null ? { DMY: dayFirst.slice(0, 10), MDY: monthFirst.slice(0, 10) } : null;
}

// What inference reads by itself.
const INFERRED_AS_DATE = /^\d{2}[-/.]\d{2}[-/.]\d{4}$/;

/** The rows as inference should see them: it would take 3/4/2026, or a date with a time, for text. Only where the order is known. */
export function withReadableDates(rows: DataRow[], config: DatabaseConfig): DataRow[] {
    const readable = (column: string, value: unknown): unknown => {
        const date = couldBeWrittenDate(value) && !INFERRED_AS_DATE.test(value) ? dayAndMonth(value) : null;
        if (!date) return value;
        const order = orderOf(column, config);
        if (order === null && date[0] !== date[1]) return value;
        // One that doesn't fit is still a date, so that storing it refuses the load instead of making the column text.
        return readAs(date, order) ?? `${date[2]}-01-01${date[3]}`;
    };
    return rows.map(row => {
        let copy: DataRow | undefined;
        for (const column in row) {
            const value = readable(column, row[column]);
            if (value !== row[column]) (copy ??= { ...row })[column] = value;
        }
        return copy ?? row;
    });
}

/** As text the value is kept as it was sent. A date column would refuse it, and every row with it. */
export function keepImpossibleDatesAsText(metaData: MetadataHeader, rows: DataRow[]): void {
    for (const [column, { type, length }] of Object.entries(metaData)) {
        if (type === "time" || !GROUPINGS.dateGroup.includes(type ?? "") || !rows.some(row => isImpossibleDate(row[column]))) continue;
        const room = (value: unknown) => value instanceof Date ? 24 : typeof value === "string" ? value.length : 0;
        metaData[column] = { ...metaData[column], type: "varchar", length: rows.reduce((most, row) => Math.max(most, room(row[column])), length ?? 0) };
    }
}

/** For inference where such rows are set aside one by one, so that they don't change the table. */
export function readImpossibleDates(rows: DataRow[], existing: MetadataHeader): DataRow[] {
    const columns = Object.keys(existing).filter(column => existing[column].type !== "time" && GROUPINGS.dateGroup.includes(existing[column].type ?? ""));
    return rows.map(row => {
        const impossible = columns.filter(column => isImpossibleDate(row[column]));
        if (impossible.length === 0) return row;
        return { ...row, ...Object.fromEntries(impossible.map(column => {
            const date = dayAndMonth(row[column]) as WrittenDate;
            return [column, readAs(date, "DMY") ?? readAs(date, "MDY") ?? `${date[2]}-01-01${date[3]}`];
        })) };
    });
}

/** The orders a load settled, for a caller that loads more from the same source. */
export function settledOrders(orders: Record<string, DateOrder | null>): { dateOrders?: Record<string, DateOrder> } {
    const settled = Object.entries(orders).filter((entry): entry is [string, DateOrder] => entry[1] !== null);
    return settled.length > 0 ? { dateOrders: Object.fromEntries(settled) } : {};
}

export function unsettledDates(columns: string[]): string {
    const names = columns.map(column => `"${column}"`).join(" and ");
    return `Column ${names} ${columns.length > 1 ? "are dates" : "is a date"}, but this load doesn't show whether ${columns.length > 1 ? "their" : "its"} dates are day first or month first. ${FIX}`;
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
