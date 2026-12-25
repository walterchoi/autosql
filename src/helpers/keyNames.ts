import type { ColumnDefinition } from "../config/types";
import { GROUPINGS } from "../config/groupings";

const ID_WORDS = new Set(["id", "uuid", "guid", "sku", "code", "no", "number", "ref", "key"]);
const OWN_ID_WORDS = new Set(["id", "uuid", "guid"]);
const OWNER_WORDS = new Set(["account", "tenant", "company", "workspace", "store", "org", "organisation", "organization", "connection"]);

// Splitting into words keeps "paid", "void" and "grid" from reading as ids.
const words = (name: string) => name
    .replace(/([a-z0-9])([A-Z])/g, "$1_$2").replace(/([A-Z]+)([A-Z][a-z])/g, "$1_$2")
    .toLowerCase().split(/[^\p{L}\p{N}]+/u).filter(Boolean);
const singular = (word: string) => word.replace(/ies$/, "y").replace(/(ss|sh|ch|x)es$/, "$1").replace(/([^s])s$/, "$1");

export function isIdName(column: string): boolean {
    return ID_WORDS.has(words(column).at(-1) ?? "");
}

/** `id`, or an id named after the table (`orderId` in `orders`). Any other id points at something else: `customer_id`
 * looks unique in `orders` until a customer orders twice. */
export function isStrongKey(column: string, table?: string): boolean {
    const name = words(column);
    if (name.length === 1) return OWN_ID_WORDS.has(name[0]);
    if (!table || !ID_WORDS.has(name.at(-1) ?? "")) return false;
    const subject = name.slice(0, -1).map(singular);
    return words(table).map(singular).slice(-subject.length).join(" ") === subject.join(" ");
}

/** Lowest first; 0 is not a strong key. Decides between several, so that column order never matters. */
export function strongKeyRank(column: string, table?: string): number {
    if (!isStrongKey(column, table)) return 0;
    const name = words(column);
    return name.length > 1 ? 2 : name[0] === "id" ? 1 : 3;
}

/** An id of whoever the row belongs to: their ids may restart, so it can't be left out of a key.
 * In a table of accounts, another account's id is a reference, not an owner. */
export function isOwnerId(column: string, table?: string): boolean {
    const name = words(column).map(singular);
    const owner = name.at(-2) ?? "";
    return isIdName(column) && OWNER_WORDS.has(owner) && singular(words(table ?? "").at(-1) ?? "") !== owner;
}

/** A number that isn't an id, or a time: distinct values are a coincidence, and the next correction changes them. */
export function isMeasure(column: string, definition: ColumnDefinition): boolean {
    const type = definition.type ?? "";
    if (GROUPINGS.dateGroup.includes(type)) return true;
    return (GROUPINGS.intGroup.includes(type) || GROUPINGS.specialIntGroup.includes(type)) && !isIdName(column);
}
