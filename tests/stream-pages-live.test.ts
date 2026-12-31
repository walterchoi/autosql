import { Database } from "./utils/testConfig";
import { LIVE_DATABASES } from "./utils/liveDatabases";

const AWKWARD = ["plain", "", "NULL", "null", "{a,b}", '"quoted"', "it's", "back\\slash", "a\nb\tc", " spaces ", "ok 😀 注文", "x".repeat(5000), null, undefined, { a: [1, "b"] }, 12.5, true];

describe.each(Object.values(LIVE_DATABASES))("stream pages on $sqlDialect", config => {
    const tables = ["stream_pages_a", "stream_pages_b", "stream_pages_rejects"];
    let db: Database;
    const drop = async () => { for (const table of tables) await db.runQuery(db.getDropTableQuery(table)); };
    beforeEach(async () => {
        db = Database.create({ ...config, useWorkers: false, rejectedRowsTable: tables[2] });
        await drop();
    });
    afterEach(async () => { await drop(); await db.closeConnection(); });
    const load = async (table: string, pages: any[][], opts: any = {}) => {
        const stream = await db.openStream(table, undefined, ["id"], opts);
        for (const page of pages) await stream.write(page, opts.sessionKey ? { cursor: "it's, page 1" } : undefined);
        const result = await stream.end();
        expect(result.error).toBeUndefined();
        return result;
    };
    const read = async (table: string, columns = "*") => (await db.runQuery(`SELECT ${columns} FROM ${config.schema ?? "dbo"}.${table} ORDER BY id`)).results as any[];

    test("arrays store awkward text exactly as single values do", async () => {
        const rows = AWKWARD.map((v, i) => ({ id: i + 1, v, "odd] \"`name": v }));
        await load(tables[0], [rows]);
        jest.spyOn(db, "takesArrays").mockResolvedValue(false);
        await load(tables[1], [rows]);
        const stored = await read(tables[0], "id, v");
        expect(stored).toEqual(await read(tables[1], "id, v"));
        expect(stored[4].v).toBe("{a,b}");
        expect(stored[11].v).toHaveLength(5000);
    });

    test("the last of several rows with one key wins within a page", async () => {
        const rows = Array.from({ length: 6000 }, (_, i) => ({ id: i % 3, v: i }));
        await load(tables[0], [rows], { sessionKey: "pages" });
        expect((await read(tables[0], "id, v")).map(row => Number(row.v))).toEqual([5997, 5998, 5999]);
    });

    test("a page of 80,000 values is stored whole", async () => {
        const rows = Array.from({ length: 8000 }, (_, i) => ({ id: i, a: i, b: "x", c: 1.5, d: null, e: `n${i}`, f: 0, g: "2026-01-02", h: "y", i: 7 }));
        await load(tables[0], [rows]);
        const [{ n }] = (await db.runQuery(`SELECT COUNT(*) AS n FROM ${config.schema ?? "dbo"}.${tables[0]}`)).results as any[];
        expect(Number(n)).toBe(8000);
    });
});
