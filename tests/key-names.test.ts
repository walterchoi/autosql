import { getMetaData } from "../src/helpers/metadata";
import { isIdName, isStrongKey } from "../src/helpers/keyNames";
import type { DataRow } from "../src/config/types";

// The guess used to go by column order and type, so an amount or a foreign id could become the key and overwrite rows.

const rows = (n: number, f: (i: number) => DataRow) => Array.from({ length: n }, (_, i) => f(i));
const keyOf = async (table: string | undefined, data: DataRow[]) => {
    const meta = await getMetaData({ sqlDialect: "mysql" }, data, undefined, table);
    return Object.keys(meta).filter(column => meta[column].primary).join("+");
};

describe("id names", () => {
    test.each(["id", "order_id", "orderId", "OrderID", "order-id", "order_no", "uuid", "guid", "sku", "country_code", "HTTPId"])("%s is one", name => { expect(isIdName(name)).toBe(true); });
    test.each(["paid", "void", "grid", "valid", "amount", "idea", "node", "piano"])("%s isn't", name => { expect(isIdName(name)).toBe(false); });

    test.each([["id", "orders"], ["uuid", "orders"], ["order_id", "orders"], ["orderId", "Orders"], ["order_no", "orders"], ["company_id", "companies"],
        ["order_line_id", "order_lines"], ["order_id", "sales_orders"], ["box_id", "boxes"], ["address_id", "addresses"], ["status_id", "status"]])("%s identifies rows of %s", (column, table) => {
        expect(isStrongKey(column, table)).toBe(true);
    });
    test.each([["customer_id", "orders"], ["order_id", "order_lines"], ["sku", "orders"], ["code", "orders"], ["customer_id", "customer_orders"], ["paid", "orders"]])("%s doesn't identify rows of %s", (column, table) => {
        expect(isStrongKey(column, table)).toBe(false);
    });
});

describe("the guessed key of a new table", () => {
    test.each<[string, string, DataRow[], string]>([
        ["a camelCase id, wherever it stands", "orders", rows(50, i => ({ amount: 1000 + i, orderId: 90000 + i * 7, status: i % 3 ? "paid" : "open" })), "orderId"],
        ["a uuid, not the integer beside it", "events", rows(50, i => ({ uuid: `u-${i}`, amount: 1000 + i })), "uuid"],
        ["id, not a foreign id that comes first", "orders", rows(50, i => ({ customer_id: 500 + i, id: i })), "id"],
        ["the table's own id, not a foreign id that comes first", "orders", rows(50, i => ({ customer_id: 500 + i, order_id: i })), "order_id"],
        ["no single amount", "sales", rows(50, i => ({ amount: 1000 + i, price: 5 + i })), ""],
        ["no single time", "readings", rows(50, i => ({ taken_at: `2026-01-01 10:00:${String(i).padStart(2, "0")}`, level: i % 5 })), ""],
        ["a combination, as before", "stock", rows(50, i => ({ sku: `S${i % 10}`, warehouse: `W${Math.floor(i / 10)}`, qty: i % 7 })), "sku+warehouse"],
    ])("%s", async (_name, table, data, expected) => {
        expect(await keyOf(table, data)).toBe(expected);
        // Column order must not matter.
        expect((await keyOf(table, data.map(row => Object.fromEntries(Object.entries(row).reverse())))).split("+").sort().join("+")).toBe(expected);
    });
});

test("a caller's key that is already unique gets no extra column", async () => {
    const data = rows(28, i => ({ day: `d${i % 14}`, campaign: `c${Math.floor(i / 14)}`, channel: i % 3 ? "web" : "app", clicks: i }));
    const meta = await getMetaData({ sqlDialect: "mysql" }, data, ["day", "campaign"], "daily_ads");
    expect(Object.keys(meta).filter(column => meta[column].primary)).toEqual(["day", "campaign"]);
});
