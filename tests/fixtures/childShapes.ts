import { never, on, rows, type KeyShape } from "./keyShapes";

/** Line items, child tables and ids that depend on something else, as real platforms send them. */
export const CHILD_SHAPES: (KeyShape & { key: string })[] = [
    { name: "corrected order lines", table: "order_lines", key: "line_no+order_id", same: on("order_id", "line_no"),
        first: rows(40, i => ({ order_id: (i >> 1) + 1, line_no: i % 2 + 1, sku: `S${i % 9}`, qty: i % 7 })),
        second: rows(40, i => ({ order_id: (i >> 1) + 1, line_no: i % 2 + 1, sku: `S${i % 9}`, qty: 9 })) },
    { name: "a line number that looks unique in the first load", table: "order_lines", key: "line_no+order_id", same: never,
        first: [{ order_id: 7, line_no: 1, qty: 1 }, { order_id: 8, line_no: 2, qty: 1 }], second: [{ order_id: 9, line_no: 1, qty: 5 }, { order_id: 9, line_no: 2, qty: 5 }] },
    { name: "lines in a table named orders", table: "orders", key: "line_no+order_id", same: never,
        first: rows(40, i => ({ order_id: (i >> 1) + 1, line_no: i % 2 + 1, sku: "A", qty: 2 })), second: rows(20, i => ({ order_id: i + 1, line_no: 3, sku: "A", qty: 50 })) },
    { name: "one line per order in the first load", table: "orders", key: "line_no+order_id", same: never,
        first: rows(20, i => ({ order_id: i + 1, line_no: 1, sku: "A", qty: 2 })), second: rows(20, i => ({ order_id: i + 1, line_no: 2, sku: "A", qty: 50 })) },
    { name: "a line id in a table named orders", table: "orders", key: "line_item_id+order_id", same: on("order_id", "line_item_id"),
        first: rows(20, i => ({ order_id: (i >> 1) + 1, line_item_id: i + 100, sku: "A", qty: 2 })), second: rows(20, i => ({ order_id: (i >> 1) + 1, line_item_id: i + 110, sku: "A", qty: 50 })) },
    { name: "line ids that restart in every invoice", table: "invoice_lines", key: "id+invoice_id", same: never,
        first: [{ invoice_id: 7, id: 1, qty: 1 }, { invoice_id: 7, id: 2, qty: 1 }, { invoice_id: 6, id: 3, qty: 1 }], second: [{ invoice_id: 8, id: 1, qty: 5 }, { invoice_id: 8, id: 2, qty: 5 }] },
    { name: "a table named line_items", table: "line_items", key: "id+order_id", same: never,
        first: [{ order_id: 7, id: 1, qty: 1 }, { order_id: 7, id: 2, qty: 1 }], second: [{ order_id: 8, id: 1, qty: 5 }, { order_id: 8, id: 2, qty: 5 }] },
    { name: "one person in two teams", table: "team_members", key: "id+team_id", same: never,
        first: rows(9, i => ({ id: `p-${i}`, team_id: 1, role: "x" })), second: rows(9, i => ({ id: `p-${i}`, team_id: 2, role: "y" })) },
    { name: "orders of customers and guests", table: "customer_orders", key: "order_id", same: on("order_id"),
        first: rows(20, i => ({ order_id: i, customer_id: i % 3 ? i : null, status: "open" })), second: rows(20, i => ({ order_id: i, customer_id: i % 3 ? i : null, status: "paid" })) },
    { name: "one shop, then another", table: "orders", key: "order_id+shop_id", same: never,
        first: rows(20, i => ({ shop_id: 1, order_id: i, total: i % 9 })), second: rows(20, i => ({ shop_id: 2, order_id: i, total: i % 7 })) },
    { name: "one row, whose status changes", table: "invoices", key: "invoice_id", same: on("invoice_id"),
        first: [{ invoice_id: 1, customer_id: 5, status_code: "open" }], second: [{ invoice_id: 1, customer_id: 5, status_code: "paid" }, { invoice_id: 2, customer_id: 6, status_code: "open" }] },
    { name: "customers who move country", table: "customers", key: "id", same: on("id"),
        first: rows(20, i => ({ id: i, country_code: "AU" })), second: rows(20, i => ({ id: i, country_code: i < 5 ? "NZ" : i < 9 ? null : "AU" })) },
    { name: "Twilio's sid", table: "queues", key: "sid", same: on("sid"),
        first: rows(20, i => ({ sid: `QU${i}`, size: i % 3 })), second: rows(20, i => ({ sid: `QU${i}`, size: 9 })) },
];

// Not to be tuned against.
export const HELD_OUT_CHILD_SHAPES: KeyShape[] = [
    { name: "QuickBooks lines", table: "InvoiceLines", same: on("InvoiceId", "LineNum"),
        first: rows(20, i => ({ InvoiceId: (i >> 1) + 130, LineNum: i % 2 + 1, Amount: i + 0.5 })), second: rows(20, i => ({ InvoiceId: (i >> 1) + 130, LineNum: i % 2 + 1, Amount: i + 1.5 })) },
    { name: "eBay line ids", table: "orders", same: on("orderId", "lineItemId"),
        first: rows(20, i => ({ orderId: `11-${i >> 1}`, lineItemId: `${i}`, sku: "A" })), second: rows(20, i => ({ orderId: `11-${i >> 1}`, lineItemId: `${i + 10}`, sku: "A" })) },
    { name: "a Shopify order export", table: "orders", same: never,
        first: rows(20, i => ({ Name: `#${1000 + (i >> 1)}`, "Lineitem sku": `S${i % 3}`, "Lineitem quantity": 1 })), second: rows(10, i => ({ Name: `#${1000 + i}`, "Lineitem sku": `S${(i * 2) % 3}`, "Lineitem quantity": 7 })) },
    { name: "item numbers that are products", table: "orders", same: never,
        first: rows(20, i => ({ order_id: (i >> 1) + 1, item_no: i % 2 + 70, qty: 1 })), second: rows(20, i => ({ order_id: (i >> 1) + 1, item_no: i % 2 + 70, qty: 8 })) },
    { name: "search positions", table: "keyword_positions", same: never,
        first: rows(20, i => ({ keyword_id: i, position: i + 1, clicks: i % 3 })), second: rows(20, i => ({ keyword_id: i, position: i + 1, clicks: 9 })) },
    { name: "answers per form", table: "form_questions", same: never,
        first: rows(5, i => ({ form_id: 1, question_id: i + 1, label: "a" })), second: rows(5, i => ({ form_id: 2, question_id: i + 1, label: "b" })) },
];

/** Known gaps in the agreed rules, kept visible. */
export const CHILD_GAPS: KeyShape[] = [
    { name: "uid is the user, not the row", table: "orders", same: never,
        first: rows(10, i => ({ uid: `user-${i}`, amount: i % 3 })), second: rows(10, i => ({ uid: `user-${i}`, amount: 9 })) },
    { name: "sid is the session, not the row", table: "page_views", same: never,
        first: rows(10, i => ({ sid: `s-${i}`, page: "home" })), second: rows(10, i => ({ sid: `s-${i}`, page: "cart" })) },
    { name: "one client, then another", table: "invoices", same: never,
        first: rows(10, i => ({ client_id: 1, invoice_id: i, total: i % 3 })), second: rows(10, i => ({ client_id: 2, invoice_id: i, total: 9 })) },
];
