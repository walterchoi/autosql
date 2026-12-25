import { day, never, on, rows, type KeyShape } from "./keyShapes";

// Written before the rules were coded, and not to be tuned against: if one fails, report it.
export const HELD_OUT_SHAPES: KeyShape[] = [
    { name: "one-row first load", table: "invoices", same: on("invoice_id"),
        first: [{ invoice_id: 1, customer_id: 5, total: 10 }], second: [{ invoice_id: 1, customer_id: 5, total: 12 }, { invoice_id: 2, customer_id: 5, total: 9 }] },
    { name: "two-row first load, foreign id only", table: "invoices", same: never,
        first: [{ customer_id: 1, total: 10 }, { customer_id: 2, total: 11 }], second: [{ customer_id: 1, total: 30 }] },
    { name: "ten-row first load of payments by reference", table: "payments", same: never,
        first: rows(10, i => ({ order_ref: `R${i}`, paid: i + 5 })), second: rows(10, i => ({ order_ref: `R${i}`, paid: i + 50 })) },
    { name: "inventory snapshots", table: "inventory", same: never,
        first: rows(40, i => ({ sku: `S${i}`, on_hand: i % 6 })), second: rows(40, i => ({ sku: `S${i}`, on_hand: i % 6 + 10 })) },
    { name: "link table", table: "user_groups", same: never,
        first: rows(40, i => ({ user_id: i, group_id: i % 4, role: "member" })), second: rows(40, i => ({ user_id: i, group_id: i % 4 + 10, role: "member" })) },
    { name: "change log named after the thing that changes", table: "ticket_changes", same: never,
        first: rows(40, i => ({ ticket_id: i, field: "status", value: "open" })), second: rows(40, i => ({ ticket_id: i, field: "status", value: "closed" })) },
    { name: "versions of a ticket in tickets", table: "tickets", same: never,
        first: rows(40, i => ({ ticket_id: i % 20, state: i < 20 ? "new" : "open", minutes: 5 })), second: rows(20, i => ({ ticket_id: i, state: "open", minutes: 9 })) },
    { name: "tenant ids that overlap in the first load", table: "projects", same: never,
        first: rows(40, i => ({ workspace_id: i % 2, project_id: Math.floor(i / 2), title: "x" })), second: rows(20, i => ({ workspace_id: 2, project_id: i, title: "y" })) },
    { name: "non-English names", table: "pedidos", same: never,
        first: rows(40, i => ({ cliente: `c${i}`, valor: i % 9 })), second: rows(40, i => ({ cliente: `c${i}`, valor: i % 9 + 20 })) },
    { name: "unrecognisable names", table: "t1", same: never,
        first: rows(40, i => ({ f1: `a${i}`, f2: i % 3 })), second: rows(40, i => ({ f1: `a${i}`, f2: 7 })) },
    { name: "nullable own id", table: "leads", same: (a, b) => a.lead_id !== null && a.lead_id === b.lead_id,
        first: rows(40, i => ({ lead_id: i % 5 ? i : null, email: `e${i}@x.com` })), second: rows(40, i => ({ lead_id: i % 5 ? i + 100 : null, email: `e${i}@x.com` })) },
    { name: "ids that differ only by case", table: "coupons", same: on("coupon_code"),
        first: [{ coupon_code: "ABC", pct: 5 }, { coupon_code: "abc", pct: 9 }, { coupon_code: "x1", pct: 9 }], second: [{ coupon_code: "x2", pct: 3 }] },
    { name: "contact changes details, company stays", table: "contacts", same: on("id"),
        first: rows(40, i => ({ id: i, company_id: i % 5, phone: `p${i}` })), second: rows(40, i => ({ id: i, company_id: i % 5, phone: `q${i}` })) },
    { name: "daily metrics with a constant property", table: "metrics", same: on("date", "property_id"),
        first: rows(28, i => ({ date: day(i), property_id: 9, sessions: 100 + i })), second: rows(28, i => ({ date: day(i), property_id: 9, sessions: 200 + i })) },
];

/** Known gaps in the agreed rules, kept visible. */
export const KNOWN_GAPS: KeyShape[] = [
    { name: "ids that restart in every file", table: "orders", same: never,
        first: rows(40, i => ({ id: i + 1, product: `p${i}`, amount: i % 9 })), second: rows(40, i => ({ id: i + 1, product: `z${i}`, amount: i % 7 })) },
    { name: "an owner column with an unfamiliar name", table: "orders", same: never,
        first: rows(40, i => ({ franchise: "north", order_id: i + 1, amount: i % 9 })), second: rows(40, i => ({ franchise: "south", order_id: i + 1, amount: i % 9 })) },
];
