import { getMetaData } from "../src/helpers/metadata";
import { fitToTable } from "../src/helpers/fitToTable";
import type { DatabaseConfig, DataRow } from "../src/config/types";
import { day, rows } from "./fixtures/keyShapes";

const pick = async (table: string, data: DataRow[], extra: Partial<DatabaseConfig> = {}) => {
    const warnings: string[] = [];
    const config: DatabaseConfig = { sqlDialect: "mysql", autoIndexing: true, ...extra, logger: { warn: m => { warnings.push(m); } } };
    const meta = fitToTable(await getMetaData(config, data, undefined, table), data, null, config, undefined, table);
    return { key: Object.keys(meta).filter(c => meta[c].primary).sort().join("+"), warnings };
};

describe("the key of a new table", () => {
    test.each<[string, string, DataRow[], string]>([
        ["id before the table's own id before uuid", "orders", rows(20, i => ({ uuid: `u${i}`, order_id: i, id: i + 5 })), "id"],
        ["the table's own id before uuid", "orders", rows(20, i => ({ uuid: `u${i}`, order_id: i })), "order_id"],
        ["an owner stays, however many there are", "orders", rows(20, i => ({ account_id: i % 3, order_id: i })), "account_id+order_id"],
        ["an id that never varies stays", "orders", rows(20, i => ({ region_code: "eu", order_id: i })), "order_id+region_code"],
        ["an id that varies goes", "orders", rows(20, i => ({ region_code: `r${i % 2}`, order_id: i })), "order_id"],
        ["an owner that is sometimes unknown leaves no key", "contacts", rows(20, i => ({ id: i, company_id: i % 2 ? 1 : null })), ""],
        ["another account isn't the owner in accounts", "accounts", rows(20, i => ({ account_id: i, parent_account_id: i % 2 ? 1 : null })), "account_id"],
        ["a strong id that repeats leaves no key", "orders", rows(20, i => ({ order_id: i % 10, sku: `s${i}` })), ""],
        ["a weak id is no key", "orders", rows(20, i => ({ customer_id: i, total: i % 3 })), ""],
        ["a code that every row shares goes, unless it names a place or shop", "customers", rows(20, i => ({ id: i, country_code: "AU", status_code: "a", client_id: 4 })), "id"],
        ["an item number may be a product", "orders", rows(20, i => ({ order_id: i >> 1, item_no: i % 2 })), ""],
        ["a line number that is sometimes empty leaves no key", "orders", rows(20, i => ({ order_id: i, line_no: i % 2 ? 1 : null })), ""],
        ["a line number isn't needed beside the line's own id", "order_lines", rows(20, i => ({ id: i, order_id: i >> 1, line_no: i % 2 + 1 })), "id+order_id"],
        ["a line number without an order leaves no key", "order_lines", rows(20, i => ({ line_no: i, sku: `s${i}` })), ""],
        ["uid only where nothing better is there", "orders", rows(20, i => ({ uid: `u${i}`, order_id: i })), "order_id"],
        ["not uid instead of an order id that repeats", "orders", rows(20, i => ({ uid: `u${i}`, order_id: i >> 1 })), ""],
        ["a uuid too long for the index leaves no key", "events", rows(20, i => ({ uuid: `${"x".repeat(300)}${i}` })), ""],
    ])("%s", async (_name, table, data, expected) => {
        expect((await pick(table, data)).key).toBe(expected);
        expect((await pick(table, data.map(row => Object.fromEntries(Object.entries(row).reverse())))).key).toBe(expected);
    });

    test("ids that differ only by case are a key on Postgres alone", async () => {
        const data = [{ coupon_code: "ABC" }, { coupon_code: "abc" }];
        expect((await pick("coupons", data)).key).toBe("");
        expect((await pick("coupons", data, { sqlDialect: "sqlserver" })).key).toBe("");
        expect((await pick("coupons", data, { sqlDialect: "pgsql" })).key).toBe("coupon_code");
    });

    const orders = rows(20, i => ({ customer_id: i, total: i % 3 }));
    test("no key is reported with a suggestion, unless rows are meant to be added", async () => {
        expect((await pick("orders", orders)).warnings.join()).toMatch(/'orders' has no primary key.*If customer_id identifies a row, pass primaryKey: \["customer_id"\]\. .*updatePrimaryKey: true/);
        expect((await pick("orders", orders, { insertType: "INSERT" })).warnings).toEqual([]);
        expect((await pick("orders", orders, { surrogateKey: true })).warnings).toEqual([]);
        expect((await pick("orders", orders, { autoIndexing: false })).warnings).toEqual([]);
    });
    const suggested = async (table: string, data: DataRow[], extra: Partial<DatabaseConfig> = {}) => {
        const { key, warnings } = await pick(table, data, extra);
        expect(key).toBe("");
        return JSON.parse(/primaryKey: (\[.*?\])/.exec(warnings.join())?.[1] ?? "null") as string[] | null;
    };
    const ads = (extra: (i: number) => DataRow = () => ({})) => rows(84, i => ({ clicks: i * 3, date: day(i), campaign: `c${Math.floor(i / 28)}`, device: "web", spend: i + 0.5, ...extra(i) }));
    test.each<[string, string, DataRow[], string[] | null]>([
        ["the date and every dimension of a report", "ads", ads(), ["date", "campaign", "device"]],
        ["ids and flags are dimensions", "ads", ads(i => ({ ad_id: i % 5, is_brand: i % 2 === 0 })), ["date", "campaign", "device", "ad_id", "is_brand"]],
        ["not a dimension less when one can be empty", "ads", ads(i => ({ device: i % 9 ? "web" : null })), null],
        ["not a dimension less when one is too long for a key", "ads", ads(i => ({ device: "x".repeat(300 + i % 2) })), null],
        ["nothing when the dimensions repeat, not even with a measure", "sales", rows(60, i => ({ date: day(i % 5), product: `p${i % 3}`, qty: i, amount: i * 2 })), null],
        ["nothing for a bank statement with equal rows", "transactions", rows(60, i => ({ date: day(i % 20), description: `shop ${i % 2}`, amount: i % 40, balance: 5000 - i * 7 })), null],
        ["nothing for stock movements told apart by quantity", "movements", rows(60, i => ({ date: day(i % 6), sku: `S${i % 5}`, warehouse: `W${i % 2}`, qty: i })), null],
        ["nothing without dimensions", "totals", rows(28, i => ({ date: day(i), sessions: 100 + i })), null],
    ])("suggests %s", async (_name, table, data, expected) => {
        expect(await suggested(table, data)).toEqual(expected);
        expect((await suggested(table, data.map(row => Object.fromEntries(Object.entries(row).reverse()))))?.sort()).toEqual(expected?.sort());
    });
    test("a table with times or two dates isn't taken for a report", async () => {
        const never = [["date", "campaign", "device"], ["date", "campaign", "device", "at"], ["date", "campaign", "device", "due"]];
        for (const extra of [(i: number) => ({ at: `2026-01-02T03:04:${10 + i % 50}Z` }), (i: number) => ({ due: day(i + 1) })]) expect(never).not.toContainEqual(await suggested("events", ads(extra)));
    });
    test("dimensions that differ only by case count as different on Postgres alone", async () => {
        const data = rows(56, i => ({ date: day(i), campaign: i < 28 ? "Brand" : "brand", clicks: i }));
        expect(await suggested("ads", data)).toBeNull();
        expect(await suggested("ads", data, { sqlDialect: "pgsql" })).toEqual(["date", "campaign"]);
    });
    test("a suggestion warns about rows that can both be right, and a sample suggests nothing", async () => {
        expect((await pick("ads", ads())).warnings.join()).toMatch(/two sales on one day/);
        const warnings: string[] = [];
        const config: DatabaseConfig = { sqlDialect: "mysql", autoIndexing: true, logger: { warn: m => { warnings.push(m); } } };
        fitToTable(await getMetaData(config, ads()), ads(), null, config, undefined, "ads", true);
        expect(warnings.join()).toMatch(/If you know which columns identify a row/);
    });
    test("the inference options still count", async () => {
        const data = rows(20, i => ({ id: i, uuid: `u${i}` }));
        expect((await pick("orders", data, { excludeKeyCandidates: ["id"] })).key).toBe("uuid");
        const shared = rows(20, i => ({ id: i, account_id: 1, region_code: "x" }));
        expect((await pick("orders", shared, { excludeKeyCandidates: ["account_id", "region_code"] })).key).toBe("id");
        expect((await pick("orders", data, { minRowsForKeyInference: 21 })).key).toBe("");
        expect((await pick("orders", data, { autoIndexing: false })).key).toBe("");
        const stock = rows(50, i => ({ sku: `S${i % 10}`, warehouse: `W${Math.floor(i / 10)}` }));
        expect((await pick("stock", stock)).key).toBe("");
        expect((await pick("stock", stock, { preferCompositeKeys: true })).key).toBe("sku+warehouse");
    });
});
