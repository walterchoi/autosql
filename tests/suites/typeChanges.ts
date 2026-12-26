import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";

// Every pair of 28 kinds of value was tried on every load path. These are the ones that failed or changed a value.
export const typeChangesSuite = (config: DatabaseConfig) => describe(`a column whose values change type (${config.sqlDialect})`, () => {
    const TABLE = "type_changes", HISTORY = `${TABLE}__history`;
    const long = Array.from({ length: 3000 }, (_, i) => String.fromCharCode(97 + (i * i + i) % 26)).join("");
    const open: any[] = [];
    let db: any;
    const connect = async (extra: Partial<DatabaseConfig> = {}) => {
        const made: any = Database.create({ ...config, schema: "test_schema", useWorkers: false, ...extra });
        await made.establishConnection();
        open.push(made);
        return made;
    };
    const run = async (sql: string): Promise<DataRow[]> => { const r = await db.runQuery(sql); expect(r.error).toBeUndefined(); return r.results; };
    const load = async (id: number, v: unknown, by = db) => { expect((await by.autoSQL(TABLE, [{ id, v }], undefined, ["id"])).error).toBeUndefined(); };
    const stored = async (table = TABLE) => (await run(`SELECT v FROM test_schema.${table} ORDER BY id`)).map(r => r.v as unknown);
    const typeOf = async () => (await db.autoSQLHandler.fetchTableMetadata(TABLE)).currentMetaData.v.type;

    beforeAll(async () => { db = await connect(); await db.createSchema("test_schema"); });
    beforeEach(async () => { for (const t of [TABLE, HISTORY]) await db.runQuery(db.getDropTableQuery(t)); });
    afterAll(async () => { for (const t of [TABLE, HISTORY]) await db.runQuery(db.getDropTableQuery(t)); for (const d of open) await d.closeConnection(); });

    test.each([["a small number", 7], ["a large number", 9007199254740991], ["a decimal", 12.5]])("%s, then true and false", async (_name, first) => {
        await load(1, first);
        await load(2, true);
        await load(3, false);
        expect((await stored()).map(Number)).toEqual([first, 1, 0]);
    });

    test.each([["text, then an object", "hi", { a: 1, b: ["some longer text"] }], ["an object, then a number", { a: 1, b: ["some longer text"] }, 7], ["a list, then text", [1, 2], "a"]])("%s", async (_name, first, second) => {
        await load(1, first);
        await load(2, second);
        const plain = (v: unknown) => (typeof v === "string" ? v : JSON.stringify(v)).replace(/\s/g, "");
        expect((await stored()).map(plain)).toEqual([plain(first), plain(second)].map(v => v.replace(/^"|"$/g, "")));
    });

    test("a time and a date are kept as text, because either would need a made-up half", async () => {
        await load(1, "13:14:15");
        await load(2, "2026-01-02");
        const [time, date] = (await stored()).map(String);
        expect(time).toMatch(/^13:14:15/);
        expect(date).toBe("2026-01-02");
    });

    test("a date, then a datetime, then one with a zone", async () => {
        await load(1, "2026-01-02");
        await load(2, "2026-01-02T03:04:05Z");
        await load(3, "2026-01-02T03:04:05+05:00");
        expect(["datetime", "datetimetz"]).toContain(await typeOf());
        const apart = { mysql: "TIMESTAMPDIFF(SECOND, a.v, b.v)", pgsql: "EXTRACT(EPOCH FROM b.v - a.v)", sqlserver: "DATEDIFF(SECOND, a.v, b.v)" }[config.sqlDialect];
        const rows = await run(`SELECT ${apart} AS s FROM test_schema.${TABLE} a JOIN test_schema.${TABLE} b ON b.id = a.id + 1 ORDER BY a.id`);
        expect(rows.map(r => Number(r.s))).toEqual([11045, -18000]);
    });

    test("a number, then a datetime with a fraction", async () => {
        await load(1, 7);
        await load(2, "2026-01-02T03:04:05.123456Z");
        expect(String((await stored())[0])).toBe("7");
    });

    test("whole numbers, then a decimal with few digits before the point", async () => {
        await load(1, 2000000000);
        await load(2, 0.5);
        expect((await stored()).map(Number)).toEqual([2000000000, 0.5]);
    });

    test("short indexed text, then text too long to index", async () => {
        const warnings: string[] = [];
        const own = await connect({ logger: { warn: m => { warnings.push(m); } } });
        await load(1, "short", own);
        await load(2, long, own);
        expect(await stored()).toEqual(["short", long]);
        expect(warnings.join()).toContain("too long to index");
    });

    test("an index someone else made is not dropped", async () => {
        await load(1, "short");
        const index = "made_by_hand";
        expect((await db.runTransaction([`CREATE INDEX ${index} ON test_schema.${TABLE} (v)`])).error).toBeUndefined();
        await db.autoSQL(TABLE, [{ id: 2, v: long }], undefined, ["id"]);
        const left = await db.runQuery(db.builders.index.getUniqueIndexesQuery(TABLE, undefined, "test_schema", false));
        expect(left.results.map((r: DataRow) => r.index_name ?? r.INDEX_NAME)).toContain(index);
    });

    test("a stream doesn't round decimals into a floating-point column", async () => {
        await load(1, 1.5e25);
        const stream = await db.openStream(TABLE, undefined, ["id"]);
        await stream.write([{ id: 2, v: 12.5 }, { id: 3, v: -0.000123 }]);
        expect((await stream.end()).error).toBeUndefined();
        expect((await stored()).map(Number)).toEqual([1.5e25, 12.5, -0.000123]);
    });

    test.each([["an object", { a: 1 }, { a: 2 }], ["long text", long, "short"]])("history keeps the old version of %s", async (_name, first, second) => {
        const own = await connect({ addHistory: true, historyTables: [TABLE] });
        await load(1, first, own);
        await load(2, "2026-01-02", own);
        await load(1, second, own);
        const [old] = await stored(HISTORY);
        expect((typeof old === "string" ? old : JSON.stringify(old)).replace(/\s/g, "")).toBe(typeof first === "string" ? first : JSON.stringify(first));
        // Loading the same value again is not a change.
        await load(1, second, own);
        expect(await stored(HISTORY)).toHaveLength(1);
    });
});
