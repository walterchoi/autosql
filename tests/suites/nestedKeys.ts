import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";
import { rows } from "../fixtures/keyShapes";

export const nestedKeysSuite = (config: DatabaseConfig) => describe(`keys of nested tables (${config.sqlDialect})`, () => {
    const open: any[] = [];
    const dropped = new Set<string>();
    const q = config.sqlDialect === "mysql" ? "`" : '"';
    let db: any;
    const connect = async (nestedTables: string[], extra: Partial<DatabaseConfig> = {}) => {
        const made: any = Database.create({ ...config, schema: "nested_keys", useWorkers: false, updatePrimaryKey: false, addNested: true, nestedTables, ...extra });
        await made.establishConnection();
        open.push(made);
        return made;
    };
    const drop = async (...tables: string[]) => { for (const t of tables) { dropped.add(t); await db.runQuery(db.getDropTableQuery(t)); } };
    const stored = async (table: string, ...columns: string[]): Promise<string[]> => {
        const r = await db.runQuery(`SELECT * FROM nested_keys.${q}${table}${q}`);
        expect(r.error).toBeUndefined();
        return r.results.map((row: DataRow) => columns.map(c => String(row[c])).join("/")).sort();
    };
    const key = async (table: string) => {
        const meta = await db.getTableMetaData("nested_keys", table);
        return Object.keys(meta).filter(c => meta[c].primary).sort().join("+");
    };
    const ok = (r: any) => { expect(r.error).toBeUndefined(); expect(r.success).toBe(true); return r; };
    const chunks = async function* (...parts: DataRow[][]) { for (const part of parts) yield await Promise.resolve(part); };

    beforeAll(async () => { db = await connect([]); await db.createSchema("nested_keys"); });
    afterAll(async () => { await drop(...dropped); for (const d of open) await d.closeConnection(); });

    const orders = (from: number, qty: number) => rows(3, i => ({ id: from + i, status: "open", items: [{ id: 100 + from + i, sku: "A", qty }, { id: 200 + from + i, sku: "A", qty }] }));

    test("items keep their own ids, and corrections update them", async () => {
        await drop("orders", "orders_items");
        const n = await connect(["orders_items"]);
        expect(ok(await n.autoSQL("orders", orders(1, 1))).keySource).toBe("inferred");
        ok(await n.autoSQL("orders", orders(1, 5)));
        ok(await n.autoSQL("orders", orders(4, 7)));
        expect(await key("orders_items")).toBe("id+order_id");
        expect(await stored("orders_items", "order_id", "id", "qty")).toEqual(
            [1, 2, 3, 4, 5, 6].flatMap(o => [`${o}/${100 + o}/${o < 4 ? 5 : 7}`, `${o}/${200 + o}/${o < 4 ? 5 : 7}`]).sort());
    });
    test("item ids that restart in every order", async () => {
        await drop("bills", "bills_lines");
        const n = await connect(["bills_lines"], { updatePrimaryKey: true });
        const bills = (from: number) => [{ id: from, lines: [{ id: 1, sku: "A" }, { id: 2, sku: "B" }] }];
        ok(await n.autoSQL("bills", bills(7)));
        ok(await n.autoSQL("bills", bills(8)));
        expect(await stored("bills_lines", "bill_id", "id")).toEqual(["7/1", "7/2", "8/1", "8/2"]);
    });
    test("line numbers, with one item per parent at first", async () => {
        await drop("quotes", "quotes_lines");
        const n = await connect(["quotes_lines"]);
        ok(await n.autoSQL("quotes", [{ id: 1, lines: [{ line_no: 1, sku: "A" }] }, { id: 2, lines: [{ line_no: 1, sku: "A" }] }]));
        ok(await n.autoSQL("quotes", [{ id: 1, lines: [{ line_no: 1, sku: "A" }, { line_no: 2, sku: "A" }] }]));
        expect(await stored("quotes_lines", "quote_id", "line_no")).toEqual(["1/1", "1/2", "2/1"]);
    });
    test("a nested object belongs to its parent, whatever its own id", async () => {
        await drop("visits", "visits_doctor");
        const n = await connect(["visits_doctor"]);
        ok(await n.autoSQL("visits", rows(3, i => ({ id: i + 1, doctor: { id: 50 + i, name: "a" } }))));
        ok(await n.autoSQL("visits", rows(3, i => ({ id: i + 1, doctor: { id: 60 + i, name: "b" } }))));
        expect(await key("visits_doctor")).toBe("visit_id");
        expect(await stored("visits_doctor", "visit_id", "id", "name")).toEqual(["1/60/b", "2/61/b", "3/62/b"]);
    });
    test("an item field named like the parent's key keeps its value", async () => {
        await drop("teams", "teams_members");
        const n = await connect(["teams_members"]);
        ok(await n.autoSQL("teams", [{ account_id: 1, team_id: 5, members: [{ id: 1, team_id: 77 }, { id: 2, team_id: 5 }] }]));
        expect(await stored("teams_members", "account_id", "team_team_id", "id", "team_id")).toEqual(["1/5/1/77", "1/5/2/5"]);
        // Nothing clashes in this load, but the table has settled the name.
        ok(await n.autoSQL("teams", [{ account_id: 1, team_id: 6, members: [{ id: 3 }] }]));
        expect(await stored("teams_members", "account_id", "team_team_id", "id")).toEqual(["1/5/1", "1/5/2", "1/6/3"]);
    });
    test("an item that already names its parent gets no second column", async () => {
        await drop("carts", "carts_items");
        const n = await connect(["carts_items"]);
        ok(await n.autoSQL("carts", [{ id: 5, items: [{ id: 1, cart_id: 5 }, { id: 2, cart_id: 5 }] }]));
        expect(Object.keys(await db.getTableMetaData("nested_keys", "carts_items")).filter(c => !c.startsWith("dwh_")).sort()).toEqual(["cart_id", "id"]);
    });
    test("a table whose id column holds the parent's id isn't mixed with items' own ids", async () => {
        await drop("sales", "sales_items");
        const n = await connect(["sales_items"]);
        ok(await db.autoSQL("sales_items", [{ id: 1, sku: "A", qty: 1 }, { id: 2, sku: "A", qty: 1 }], undefined, ["id"]));
        // Items without an id of their own still fit the old table.
        ok(await n.autoSQL("sales", [{ id: 3, items: [{ sku: "A", qty: 1 }] }]));
        expect(await stored("sales_items", "id")).toEqual(["1", "2", "3"]);
        const r = await n.autoSQL("sales", [{ id: 4, items: [{ id: 900, sku: "A", qty: 1 }] }]);
        expect(r.success).toBe(false);
        expect(r.error).toMatch(/'sales_items'.*"id".*holds the id of its parent/);
        expect(await stored("sales", "id")).toEqual(["3"]);
    });
    describe("items with no id or line number are told apart by their place in the list", () => {
        const cart = (id: number, ...skus: string[]) => ({ id, items: skus.map(sku => ({ sku, qty: 1 })) });
        const items = () => stored("carts_items", "cart_id", "autosql_position", "sku", "qty");
        beforeEach(() => drop("carts", "carts_items", "carts_items__history", "carts_items_rejects"));

        test.each([["staged", {}], ["direct", { useStagingInsert: false }]])("%s: the same product twice, now or later", async (_name, extra) => {
            const n = await connect(["carts_items"], extra);
            ok(await n.autoSQL("carts", [cart(1, "A"), cart(2, "A")]));
            expect(await key("carts_items")).toBe("autosql_position+cart_id");
            ok(await n.autoSQL("carts", [cart(1, "A", "A", "B")]));
            expect(await items()).toEqual(["1/1/A/1", "1/2/A/1", "1/3/B/1", "2/1/A/1"]);
        });
        test("an item that goes is removed, and only from its own list", async () => {
            const n = await connect(["carts_items"]);
            ok(await n.autoSQL("carts", [cart(1, "A", "B", "C"), cart(2, "X", "Y"), cart(3, "Z"), cart(4, "W")]));
            ok(await n.autoSQL("carts", [cart(1, "A", "C"), { id: 2, items: [] }, { id: 3, items: null }, { id: 4, note: "no list sent" }]));
            expect(await items()).toEqual(["1/1/A/1", "1/2/C/1", "4/1/W/1"]);
        });
        test("a load of only empty lists still empties them", async () => {
            const n = await connect(["carts_items"]);
            ok(await n.autoSQL("carts", [cart(1, "A", "B"), cart(2, "X")]));
            ok(await n.autoSQL("carts", [{ id: 1, items: [] }]));
            expect(await items()).toEqual(["2/1/X/1"]);
        });
        test("in chunks", async () => {
            const n = await connect(["carts_items"]);
            ok(await n.autoSQLChunked("carts", chunks([cart(1, "A", "B")], [cart(2, "A")], [cart(1, "B")])));
            expect(await items()).toEqual(["1/1/B/1", "2/1/A/1"]);
        });
        test("a text key with a quote in it, and more lists than one statement can name", async () => {
            const n = await connect(["carts_items"]);
            const many = (...skus: string[]) => rows(1500, i => ({ id: `c'${i}`, items: skus.map(sku => ({ sku, qty: 1 })) }));
            ok(await n.autoSQL("carts", many("A", "B")));
            ok(await n.autoSQL("carts", many("B")));
            const left = await items();
            expect(left).toHaveLength(1500);
            expect(left.every(row => row.endsWith("/1/B/1"))).toBe(true);
        }, 60000);
        test("a removed item stays in history", async () => {
            const n = await connect(["carts_items"], { addHistory: true, historyTables: ["carts_items"] });
            ok(await n.autoSQL("carts", [cart(1, "A", "B")]));
            ok(await n.autoSQL("carts", [cart(1, "A")]));
            expect(await stored("carts_items__history", "cart_id", "autosql_position", "sku")).toEqual(["1/2/B"]);
        });
        test("items with their own line number are never removed", async () => {
            const n = await connect(["carts_items"]);
            const lines = (...numbers: number[]) => [{ id: 1, items: numbers.map(line_no => ({ line_no, sku: "A" })) }];
            ok(await n.autoSQL("carts", lines(10, 20, 30)));
            ok(await n.autoSQL("carts", lines(10)));
            expect(await stored("carts_items", "cart_id", "line_no")).toEqual(["1/10", "1/20", "1/30"]);
        });
        test("a table from before keeps its key and gets no position", async () => {
            const n = await connect(["carts_items"]);
            ok(await db.autoSQL("carts_items", [{ cart_id: 1, sku: "A", qty: 1 }, { cart_id: 1, sku: "B", qty: 1 }], undefined, ["cart_id", "sku"]));
            ok(await n.autoSQL("carts", [cart(1, "B")]));
            expect(await stored("carts_items", "cart_id", "sku")).toEqual(["1/A", "1/B"]);
            expect(await key("carts_items")).toBe("cart_id+sku");
        });
    });
    test("later chunks load their items, also into a nested table that is new by then", async () => {
        await drop("orders", "orders_items", "orders_notes");
        const n = await connect(["orders_items", "orders_notes"]);
        const second = orders(4, 1).map(o => ({ ...o, notes: [{ id: 1, body: "x" }] }));
        ok(await n.autoSQLChunked("orders", chunks(orders(1, 1), second, orders(7, 1))));
        expect(await stored("orders", "id")).toEqual(["1", "2", "3", "4", "5", "6", "7", "8", "9"]);
        expect(await stored("orders_items", "order_id", "id")).toEqual(rows(9, i => ({ i: i + 1 })).flatMap(({ i }) => [`${i}/${100 + Number(i)}`, `${i}/${200 + Number(i)}`]).sort());
        expect(await stored("orders_notes", "order_id", "id")).toEqual(["4/1", "5/1", "6/1"]);
    });
    test("preview shows nested tables and changes nothing", async () => {
        await drop("plans", "plans_steps");
        const n = await connect(["plans_steps"]);
        const plans = (...steps: string[]) => [{ id: 1, name: "a", steps: steps.map(task => ({ task })) }];
        const seen = async (data: DataRow[]) => (await n.preview("plans", data)).tables.map((t: any) => ({ table: t.table, action: t.action, ddl: t.ddl.join(), schema: t.inferredSchema }));

        const [parent, steps, ...rest] = await seen(plans("x", "y", "z"));
        expect(rest).toEqual([]);
        expect([parent.table, parent.action, steps.table, steps.action]).toEqual(["plans", "create", "plans_steps", "create"]);
        expect(steps.schema).toMatchObject({ plan_id: { primary: true }, autosql_position: { primary: true }, task: { primary: false } });
        expect(steps.ddl).toMatch(/CREATE TABLE[\s\S]*autosql_position/);
        for (const table of ["plans", "plans_steps"]) expect(await db.getTableMetaData("nested_keys", table)).toBeNull();

        // What a preview saw must not mislead the load that follows on the same connection.
        ok(await n.autoSQL("plans", plans("x", "y", "z")));
        expect(await stored("plans_steps", "autosql_position", "task")).toEqual(["1/x", "2/y", "3/z"]);
        expect((await seen(plans("w"))).map((t: any) => t.action)).toEqual(["noop", "noop"]);
        const wider = (await n.preview("plans", [{ id: 1, name: "a", steps: [{ task: "w", owner: "me" }] }])).tables[1];
        expect(wider).toMatchObject({ table: "plans_steps", action: "alter", changes: { addColumns: { owner: {} } } });
        await n.preview("plans", plans());
        expect(await stored("plans_steps", "autosql_position", "task")).toEqual(["1/x", "2/y", "3/z"]);
        expect(await db.getTableMetaData("nested_keys", "plans_steps")).not.toHaveProperty("owner");
    });
});
