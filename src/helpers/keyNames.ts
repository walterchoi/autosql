import type { ColumnDefinition } from "../config/types";
import { GROUPINGS } from "../config/groupings";

const ID_WORDS = new Set(["id", "uuid", "guid", "sid", "uid", "sku", "code", "no", "number", "ref", "key"]);
const OWN_ID_WORDS = new Set(["id", "uuid", "guid", "sid", "uid"]);
const OWNER_WORDS = new Set(["account", "tenant", "company", "workspace", "store", "org", "organisation", "organization", "connection"]);
const PLACE_WORDS = new Set(["shop", "merchant", "site", "region", "branch", "brand", "franchise", "property", "location", "warehouse"]);
// What line items belong to, for tables such as line_items that don't name it.
const DOCUMENT_WORDS = new Set(["order", "invoice", "bill", "quote", "estimate", "receipt", "cart", "basket", "shipment"]);
const LINE_WORDS = new Set(["line", "item"]);

// Splitting into words keeps "paid", "void" and "grid" from reading as ids.
const words = (name: string) => name
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2").replace(/([A-Z]+)([A-Z][a-z])/g, "$1_$2")
    .toLowerCase().split(/[^\p{L}\p{N}]+/u).filter(Boolean);
export const singular = (word: string) => word.replace(/ies$/, "y").replace(/(ss|sh|ch|x)es$/, "$1").replace(/([^s])s$/, "$1");

export function isIdName(column: string): boolean {
    return ID_WORDS.has(words(column).at(-1) ?? "");
}

/** `id`, or an id named after the table (`orderId` in `orders`). Any other id points at something else: `customer_id`
 * looks unique in `orders` until a customer orders twice. */
export function isStrongKey(column: string, table?: string): boolean {
    const name = words(column);
    if (isLineNumber(column)) return false;
    if (name.length === 1) return OWN_ID_WORDS.has(name[0]);
    if (!table || !ID_WORDS.has(name.at(-1) ?? "")) return false;
    const subject = name.slice(0, -1).map(singular);
    return words(table).map(singular).slice(-subject.length).join(" ") === subject.join(" ");
}

/** Lowest first; 0 is not a strong key. Decides between several, so that column order never matters. */
export function strongKeyRank(column: string, table?: string): number {
    if (!isStrongKey(column, table)) return 0;
    const name = words(column);
    if (name.length > 1) return 2;
    // sid and uid come last: they can also be a session's or a user's.
    return name[0] === "id" ? 1 : name[0] === "sid" || name[0] === "uid" ? 4 : 3;
}

/** `id` and the like: a name that says nothing about whose id it is. */
export function isGenericId(column: string): boolean {
    const name = words(column);
    return name.length === 1 && OWN_ID_WORDS.has(name[0]);
}

/** Counts from 1 in every order, so it is never a key alone. `position`, `seq` and `item_no` aren't here: they can also be
 * a ranking, an export's row or a product. */
/** Added to the items of a nested list that nothing else tells apart. Named after autosql, because it deletes by it. */
export const LIST_POSITION = "autosql_position";

export function isLineNumber(column: string): boolean {
    return column === LIST_POSITION || /^line( item)?( (no|num|number|nr))?$/.test(words(column).join(" "));
}

export function isLineId(column: string): boolean {
    return /^line( item)? (id|uuid|guid|sid)$/.test(words(column).join(" "));
}

export function isLineTable(table?: string): boolean {
    return LINE_WORDS.has(singular(words(table ?? "").at(-1) ?? ""));
}

/** The id of what a child row belongs to, such as `order_id` in `order_lines`: the row's own id may restart for each. */
export function isParentId(column: string, table?: string): boolean {
    const name = words(column).map(singular);
    const subject = name.slice(0, -1);
    if (!isIdName(column) || subject.length === 0 || isStrongKey(column, table) || isLineNumber(column) || isLineId(column)) return false;
    const child = words(table ?? "").map(singular);
    return (subject.length < child.length && child.slice(0, subject.length).join(" ") === subject.join(" "))
        || (isLineTable(table) && DOCUMENT_WORDS.has(subject.at(-1) ?? ""));
}

/** Whether a key's names say that it identifies a row. */
export function identifiesRow(key: string[], table?: string): boolean {
    return key.some(column => isStrongKey(column, table)) || (key.length > 1 && key.some(column => isLineNumber(column) || isLineId(column)));
}

/** An id of whoever the row belongs to: their ids may restart, so it can't be left out of a key.
 * In a table of accounts, another account's id is a reference, not an owner. */
export function isOwnerId(column: string, table?: string): boolean {
    return pointsTo(OWNER_WORDS, column, table);
}

/** An id that may be the owner's. It counts only while nothing else in the load varies it: a `location_id` can also be a detail. */
export function isPlaceId(column: string, table?: string): boolean {
    return pointsTo(PLACE_WORDS, column, table);
}

function pointsTo(subjects: Set<string>, column: string, table?: string): boolean {
    const subject = words(column).map(singular).at(-2) ?? "";
    return isIdName(column) && subjects.has(subject) && singular(words(table ?? "").at(-1) ?? "") !== subject;
}

/** A number that isn't an id, or a time: distinct values are a coincidence, and the next correction changes them. */
export function isMeasure(column: string, definition: ColumnDefinition): boolean {
    const type = definition.type ?? "";
    if (GROUPINGS.dateGroup.includes(type)) return true;
    return (GROUPINGS.intGroup.includes(type) || GROUPINGS.specialIntGroup.includes(type)) && !isIdName(column);
}
