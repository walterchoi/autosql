import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";
import { KEY_SHAPES, rows, type KeyShape } from "../fixtures/keyShapes";
import { HELD_OUT_SHAPES, KNOWN_GAPS } from "../fixtures/keyShapesHeldOut";
import { CHILD_GAPS, CHILD_SHAPES, HELD_OUT_CHILD_SHAPES } from "../fixtures/childShapes";

const pad = (n: number) => String(n).padStart(2, "0");
const text = (value: unknown) => value instanceof Date ? `${value.getFullYear()}-${pad(value.getMonth() + 1)}-${pad(value.getDate())}`
    : value === null || value === undefined ? "" : String(value).replace(/^(\d{4}-\d{2}-\d{2})[T ]00:00:00.*$/, "$1");

/** Rows that should be stored but aren't, and stored rows that shouldn't be there. */
function compare(expected: DataRow[], stored: DataRow[], columns: string[]): { lost: number; extra: number } {
    const counts = new Map<string, number>();
    const id = (row: DataRow) => JSON.stringify(columns.map(c => text(row[c])));
    for (const row of stored) counts.set(id(row), (counts.get(id(row)) ?? 0) + 1);
    let lost = 0;
    for (const row of expected) {
        const left = counts.get(id(row)) ?? 0;
        if (left === 0) lost++;
        else counts.set(id(row), left - 1);
    }
    return { lost, extra: [...counts.values()].reduce((sum, n) => sum + n, 0) };
}

export const keyDesignSuite = (config: DatabaseConfig) => describe(`choosing a key (${config.sqlDialect})`, () => {
    const open: any[] = [];
    const dropped = new Set<string>();
    const connect = async (extra: Partial<DatabaseConfig> = {}) => {
        const db: any = Database.create({ ...config, schema: "key_design", useWorkers: false, updatePrimaryKey: false, ...extra });
        await db.establishConnection();
        open.push(db);
        return db;
    };
    let db: any;
    const drop = async (...tables: string[]) => { for (const t of tables) { dropped.add(t); await db.runQuery(db.getDropTableQuery(t)); } };
    const stored = async (table: string): Promise<DataRow[]> => {
        const q = config.sqlDialect === "mysql" ? "`" : '"';
        const r = await db.runQuery(`SELECT * FROM key_design.${q}${table}${q}`);
        expect(r.error).toBeUndefined();
        return r.results;
    };
    const key = async (table: string) => {
        const meta = await db.getTableMetaData("key_design", table);
        return Object.keys(meta).filter(c => meta[c].primary).sort().join("+");
    };
    const ok = (r: any) => { expect(r.error).toBeUndefined(); expect(r.success).toBe(true); return r; };

    beforeAll(async () => { db = await connect(); await db.createSchema("key_design"); });
    afterAll(async () => { await drop(...dropped); for (const d of open) await d.closeConnection(); });

    const play = async (shape: KeyShape, loader = db) => {
        await drop(shape.table);
        ok(await loader.autoSQL(shape.table, shape.first));
        ok(await loader.autoSQL(shape.table, shape.second));
        const expected = [...shape.first.filter(a => !shape.second.some(b => shape.same(a, b))), ...shape.second];
        const columns = [...new Set([...shape.first, ...shape.second].flatMap(Object.keys))];
        return compare(expected, await stored(shape.table), columns);
    };
    test.each([...KEY_SHAPES, ...HELD_OUT_SHAPES, ...HELD_OUT_CHILD_SHAPES].map(s => [s.name, s] as const))("no row is lost: %s", async (_name, shape) => {
        expect((await play(shape)).lost).toBe(0);
    });
    describe("when key changes are allowed", () => {
        let keyed: any;
        beforeAll(async () => { keyed = await connect({ updatePrimaryKey: true }); });
        test.each([...KEY_SHAPES, ...HELD_OUT_SHAPES, ...CHILD_SHAPES, ...HELD_OUT_CHILD_SHAPES].map(s => [s.name, s] as const))("no row is lost either: %s", async (_name, shape) => {
            expect((await play(shape, keyed)).lost).toBe(0);
        });
    });
    test.each(KEY_SHAPES.filter(s => ["order status changes", "amounts beside orderId", "customers move city"].includes(s.name)).map(s => [s.name, s] as const))("a strong key still updates: %s", async (_name, shape) => {
        expect(await play(shape)).toEqual({ lost: 0, extra: 0 });
    });
    test.each(CHILD_SHAPES.map(s => [s.name, s] as const))("child tables are keyed on what identifies a row: %s", async (_name, shape) => {
        expect(await play(shape)).toEqual({ lost: 0, extra: 0 });
        expect(await key(shape.table)).toBe(shape.key);
    });
    test.each([...KNOWN_GAPS, ...CHILD_GAPS].map(s => [s.name, s] as const))("known gap, rows are still overwritten: %s", async (_name, shape) => {
        expect((await play(shape)).lost).toBeGreaterThan(0);
    });

    const ads = (clicks: number) => rows(28, i => ({ date: `2026-01-${pad(1 + i % 14)}`, campaign: `c${Math.floor(i / 14)}`, channel: i % 3 ? "web" : "app", clicks: clicks + i }));

    test("the advice in the warning works on the table it was given for", async () => {
        await drop("daily_ads2");
        const first = ok(await db.autoSQL("daily_ads2", ads(0)));
        expect(first.keySource).toBe("none");
        expect(first.warnings.join()).toMatch(/no primary key[\s\S]*pass primaryKey: \["date","campaign","channel"\]/);
        const keyed = await connect({ updatePrimaryKey: true });
        ok(await keyed.autoSQL("daily_ads2", ads(100), undefined, ["date", "campaign", "channel"]));
        expect(await key("daily_ads2")).toBe("campaign+channel+date");
        expect((await stored("daily_ads2")).map(r => Number(r.clicks)).sort((a, b) => a - b)).toEqual(ads(100).map(r => r.clicks).sort((a: number, b: number) => a - b));
    });
    test("a key passed without updatePrimaryKey adds rows and says so", async () => {
        await drop("daily_ads3");
        ok(await db.autoSQL("daily_ads3", ads(0)));
        const r = ok(await db.autoSQL("daily_ads3", ads(100), undefined, ["date", "campaign"]));
        expect(r.warnings.join()).toMatch(/updatePrimaryKey/);
        expect((await stored("daily_ads3")).length).toBe(56);
    });
    test("an empty value in a key column is explained", async () => {
        await drop("tasks");
        ok(await db.autoSQL("tasks", [{ task_id: 1, shop_id: 7, title: "a" }]));
        expect(await key("tasks")).toBe("shop_id+task_id");
        const r = await db.autoSQL("tasks", [{ task_id: 2, shop_id: null, title: "b" }]);
        expect(r.success).toBe(false);
        expect(r.error).toMatch(/"shop_id" is part of the primary key of 'tasks'/);
        const some = await db.autoSQL("tasks", [{ task_id: 2, shop_id: null, title: "b" }, { task_id: 3, shop_id: 1, title: "c" }]);
        expect(some.success).toBe(false);
        expect(some.warnings.join()).toMatch(/"shop_id" is part of the primary key of 'tasks'/);
        expect((await stored("tasks")).length).toBe(1);
    });
    test.each(["chunked", "stream", "direct"])("a table without a key keeps every row: %s", async path => {
        const table = `page_views_${path}`;
        await drop(table);
        const views = rows(30, i => ({ visitor: `v${i % 5}`, page: "home", n: i % 2 }));
        for (let i = 0; i < 2; i++) {
            if (path === "chunked") ok(await db.autoSQLChunked(table, (async function* () { yield views.slice(0, 10); yield views.slice(10); })()));
            else if (path === "stream") { const s = await db.openStream(table); await s.write(views.slice(0, 10)); await s.write(views.slice(10)); ok(await s.end()); }
            else ok(await (await connect({ useStagingInsert: false })).autoSQL(table, views));
        }
        expect(await key(table)).toBe("");
        expect((await stored(table)).length).toBe(60);
    });
    test.each(["staged", "direct", "chunked", "stream", "from config"])("primaryKey: [] means no key: %s", async path => {
        await drop("orders");
        const users = (amount: number) => rows(4, i => ({ order_id: i, uid: `u${i}`, amount }));
        const loader = path === "direct" ? await connect({ useStagingInsert: false }) : path === "from config" ? await connect({ primaryKey: [], updatePrimaryKey: true, preferCompositeKeys: true }) : db;
        for (const amount of [20, 50]) {
            let r: any;
            if (path === "stream") { const s = await loader.openStream("orders", undefined, []); await s.write(users(amount)); r = await s.end(); }
            else if (path === "chunked") r = await loader.autoSQLChunked("orders", (async function* () { yield users(amount).slice(0, 2); yield users(amount).slice(2); })(), undefined, []);
            else r = await loader.autoSQL("orders", users(amount), undefined, path === "from config" ? undefined : []);
            ok(r);
            // The caller chose this, so there is nothing to warn about.
            expect((r.warnings ?? []).join()).not.toMatch(/primary key/);
            if (path !== "chunked") expect(r.keySource).toBe("none");
        }
        expect(await key("orders")).toBe("");
        expect((await stored("orders")).length).toBe(8);
    });
    test("primaryKey: [] can't take the key off a table that has one, and says so", async () => {
        await drop("orders");
        ok(await db.autoSQL("orders", [{ order_id: 1, status: "open" }]));
        const r = ok(await db.autoSQL("orders", [{ order_id: 1, status: "paid" }], undefined, []));
        expect(r.warnings.join()).toMatch(/'orders' already has the primary key order_id/);
        expect(await key("orders")).toBe("order_id");
    });
    test("history and rejected rows work on a table without a key", async () => {
        await drop("visits", "visits__history", "rejects");
        const h = await connect({ addHistory: true, historyTables: ["visits"], rejectedRowsTable: "rejects" });
        for (let i = 0; i < 2; i++) {
            const r = ok(await h.autoSQL("visits", rows(10, j => ({ visitor: `v${j % 3}`, n: 1 }))));
            if (i === 1) expect(r.warnings.join()).toMatch(/History is not kept for 'visits'/);
        }
        expect((await stored("visits")).length).toBe(20);
    });
    test("a surrogate key takes over where nothing identifies a row", async () => {
        await drop("sightings");
        const s = await connect({ surrogateKey: true });
        const r = ok(await s.autoSQL("sightings", rows(10, i => ({ bird_ref: `b${i}`, n: 1 }))));
        ok(await s.autoSQL("sightings", rows(10, i => ({ bird_ref: `b${i}`, n: 2 }))));
        expect(await key("sightings")).toBe("autosql_id");
        expect(r.warnings).toEqual([]);
        expect((await stored("sightings")).length).toBe(20);
    });
    test("splitting a table without a key fails before anything is written", async () => {
        await drop("wide");
        const s = await connect({ autoSplit: true });
        const r = await s.autoSQL("wide", rows(5, i => Object.fromEntries(Array.from({ length: 120 }, (_, c) => [`c${c}`, `v${i % 2}`]))));
        expect(r.success).toBe(false);
        expect(r.error).toMatch(/autoSplit needs a primary key/);
        expect(await db.getTableMetaData("key_design", "wide")).toBeNull();
    });
    test("a later load into split tables merges on the key they have", async () => {
        await drop("wide_orders", "wide_orders__part_001", "wide_orders__part_002");
        const s = await connect({ autoSplit: true });
        const wide = (n: number, id: (i: number) => DataRow, v: string) => rows(n, i => ({ ...id(i), ...Object.fromEntries(Array.from({ length: 120 }, (_, c) => [`c${c}`, `${v}${i % 2}`])) }));
        ok(await s.autoSQL("wide_orders", wide(6, i => ({ order_id: i, region_code: "eu" }), "a")));
        const parts = ["wide_orders__part_001", "wide_orders__part_002"];
        for (const part of parts) expect(await key(part)).toBe("order_id+region_code");
        // Alone, order_id would be the guess here, and would overwrite the first load.
        ok(await s.autoSQL("wide_orders", wide(6, i => ({ order_id: i, region_code: `r${i % 2}` }), "b")));
        for (const part of parts) expect((await stored(part)).length).toBe(12);
        // Here nothing would be guessed.
        ok(await s.autoSQL("wide_orders", wide(6, i => ({ order_id: i % 3, region_code: `r${i}` }), "c")));
        for (const part of parts) { expect(await key(part)).toBe("order_id+region_code"); expect((await stored(part)).length).toBeGreaterThan(12); }
    });
    test("a parent's composite key isn't taken for the key of its nested rows", async () => {
        await drop("sales", "sales_items");
        const n = await connect({ addNested: true, nestedTables: ["sales_items"] });
        const load = (id: (i: number) => number, from: number) => rows(20, i => ({ account_id: i % 2, sale_id: id(i), items: [{ sku: `k${(i + from) % 4}`, qty: 1 }] }));
        // Sale ids that restart for each account, and ones that are unique alone.
        for (const id of [(i: number) => Math.floor(i / 2), (i: number) => i]) {
            await drop("sales", "sales_items");
            ok(await n.autoSQL("sales", load(id, 0)));
            ok(await n.autoSQL("sales", load(id, 1)));
            expect(await key("sales_items")).toBe((await key("sales")).split("+").concat("autosql_position").sort().join("+"));
            const items = await stored("sales_items");
            expect(items.map(r => r.sku).sort()).toEqual(load(id, 1).map(r => r.items[0].sku as string).sort());
        }
    });
    test("adding the key after a correction was stored twice fails and changes nothing", async () => {
        await drop("daily_ads4");
        ok(await db.autoSQL("daily_ads4", ads(0)));
        ok(await db.autoSQL("daily_ads4", ads(100)));
        const keyed = await connect({ updatePrimaryKey: true });
        expect((await keyed.autoSQL("daily_ads4", ads(200), undefined, ["date", "campaign"])).success).toBe(false);
        expect((await stored("daily_ads4")).length).toBe(56);
        expect(await key("daily_ads4")).toBe("");
    });
    test("a strong key isn't widened, even when key changes are allowed", async () => {
        await drop("contacts");
        const keyed = await connect({ updatePrimaryKey: true });
        const people = (from: number, company: (i: number) => number) => rows(10, i => ({ id: from + i, company_id: company(i), name: "n" }));
        ok(await db.autoSQL("contacts", people(0, () => 1), undefined, ["id"]));
        ok(await keyed.autoSQL("contacts", people(0, i => i % 3)));
        expect(await key("contacts")).toBe("id");
        expect((await stored("contacts")).length).toBe(10);
    });
    test("only a table that autosql made gets its weak key widened", async () => {
        await drop("shipments");
        const keyed = await connect({ updatePrimaryKey: true, addTimestamps: false });
        ok(await keyed.autoSQL("shipments", rows(10, i => ({ carrier_ref: `c${i}`, shipment_id: i })), undefined, ["carrier_ref"]));
        ok(await keyed.autoSQL("shipments", rows(10, i => ({ carrier_ref: `c${i}`, shipment_id: i }))));
        expect(await key("shipments")).toBe("carrier_ref");
    });
    test("a failed key change leaves the old key in place", async () => {
        await drop("parcels");
        ok(await db.autoSQL("parcels", [{ parcel_id: 1, depot: "a", n: 1 }, { parcel_id: 2, depot: null, n: 1 }], undefined, ["parcel_id"]));
        const keyed = await connect({ updatePrimaryKey: true });
        const r = await keyed.autoSQL("parcels", [{ parcel_id: 1, depot: "b", n: 2 }], undefined, ["parcel_id", "depot"]);
        expect(r.success).toBe(false);
        expect(await key("parcels")).toBe("parcel_id");
    });
    test.each(["staged", "direct", "stream", "chunked", "staged with a partial key"])("a load without part of the key fails and changes nothing: %s", async path => {
        await drop("orders");
        ok(await db.autoSQL("orders", rows(4, i => ({ account_id: i % 2, order_id: Math.floor(i / 2), status: "open" })), undefined, ["account_id", "order_id"]));
        for (const part of [{ order_id: 1, status: "paid" }, { account_id: null, order_id: 1, status: "paid" }]) {
            let r: any;
            if (path === "stream") { const s = await db.openStream("orders"); await s.write([part]); r = await s.end(); }
            else if (path === "chunked") r = await db.autoSQLChunked("orders", (async function* () { yield [part]; })());
            else r = await (path === "direct" ? await connect({ useStagingInsert: false }) : db).autoSQL("orders", [part], undefined, path.endsWith("key") ? ["order_id"] : undefined);
            expect(r.success).toBe(false);
            expect(r.error).toMatch(/account_id/);
        }
        expect((await stored("orders")).map(o => o.status)).toEqual(["open", "open", "open", "open"]);
    });
    test("nested rows without a parent key are reported", async () => {
        await drop("baskets", "baskets_items");
        const n = await connect({ addNested: true, nestedTables: ["baskets_items"] });
        const r = ok(await n.autoSQL("baskets", rows(4, i => ({ shopper: `s${i % 2}`, items: [{ sku: `k${i}`, qty: 1 }] }))));
        expect(r.warnings.join()).toMatch(/baskets_items' can't be linked/);
    });
});
