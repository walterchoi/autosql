import type { ColumnDefinition } from "../config/types";
import { GROUPINGS } from "../config/groupings";

const ID_WORDS = new Set(["id", "uuid", "guid", "sku", "code", "no", "number", "ref", "key"]);
const OWN_ID_WORDS = new Set(["id", "uuid", "guid"]);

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

/** A number that isn't an id, or a time: distinct values are a coincidence, and the next correction changes them. */
export function isMeasure(column: string, definition: ColumnDefinition): boolean {
    const type = definition.type ?? "";
    if (GROUPINGS.dateGroup.includes(type)) return true;
    return (GROUPINGS.intGroup.includes(type) || GROUPINGS.specialIntGroup.includes(type)) && !isIdName(column);
}
