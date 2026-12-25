import type { DataRow } from "../../src/config/types";

/** `same` says whether an incoming row is a newer version of a stored one, which is what a key has to work out. */
export interface KeyShape { name: string; table: string; first: DataRow[]; second: DataRow[]; same: (stored: DataRow, incoming: DataRow) => boolean }

export const rows = (n: number, f: (i: number) => DataRow): DataRow[] => Array.from({ length: n }, (_, i) => f(i));
export const day = (i: number) => `2026-01-${String(1 + i % 28).padStart(2, "0")}`;
export const never = () => false;
export const on = (...columns: string[]) => (a: DataRow, b: DataRow) => columns.every(c => a[c] === b[c]);

export const KEY_SHAPES: KeyShape[] = [
    { name: "orders with two foreign ids", table: "orders", same: never,
        first: rows(60, i => ({ customer_id: i, store_id: i % 7, ordered_at: day(i), amount: i % 9, status: "open" })),
        second: rows(60, i => ({ customer_id: i, store_id: i % 7, ordered_at: "2026-02-03", amount: i % 8 + 3, status: "open" })) },
    { name: "order ids that restart for each account", table: "orders", same: never,
        first: rows(60, i => ({ account_id: 1, order_id: i + 1, amount: i % 9, status: "open" })),
        second: rows(60, i => ({ account_id: 2, order_id: i + 1, amount: i % 8, status: "open" })) },
    { name: "order lines, second line with the same product", table: "order_lines", same: never,
        first: rows(60, i => ({ order_id: i, line_no: 1, sku: `S${i % 9}`, qty: i % 7 })),
        second: rows(60, i => ({ order_id: i, line_no: 2, sku: `S${i % 9}`, qty: 3 })) },
    { name: "order lines without a line number, in a table named orders", table: "orders", same: never,
        first: rows(60, i => ({ order_id: Math.floor(i / 2) + 1, sku: `S${i % 9}`, qty: i % 7 })),
        second: rows(30, i => ({ order_id: i + 1, sku: `S${(i * 2) % 9}`, qty: 50 })) },
    { name: "orders by month", table: "orders", same: never,
        first: rows(60, i => ({ customer_id: i, amount: i % 9, status: i % 2 ? "open" : "paid" })),
        second: rows(60, i => ({ customer_id: i, amount: i % 9 + 100, status: i % 2 ? "open" : "paid" })) },
    { name: "order status changes", table: "orders", same: on("order_id"),
        first: rows(60, i => ({ order_id: i, customer_id: i % 9, amount: i % 5, status: "open" })),
        second: rows(60, i => ({ order_id: i, customer_id: i % 9, amount: i % 5, status: "paid" })) },
    { name: "amounts beside orderId", table: "orders", same: on("orderId"),
        first: rows(60, i => ({ amount: 1000 + i, orderId: i + 1, status: "open" })),
        second: rows(60, i => ({ amount: 1000 + i, orderId: i + 1, status: "paid" })) },
    { name: "customers move city", table: "customers", same: on("customer_id"),
        first: rows(40, i => ({ customer_id: i, name: `n${i}`, city: "a" })),
        second: rows(40, i => ({ customer_id: i, name: `n${i}`, city: "b" })) },
    { name: "daily ads, corrected", table: "daily_ads", same: on("date", "campaign"),
        first: rows(56, i => ({ date: day(i), campaign: `c${Math.floor(i / 28)}`, clicks: i * 3 })),
        second: rows(56, i => ({ date: day(i), campaign: `c${Math.floor(i / 28)}`, clicks: i * 3 + 1 })) },
];
