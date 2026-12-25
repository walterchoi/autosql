import { Database } from "../utils/testConfig";
import type { DatabaseConfig, DataRow } from "../../src/config/types";
import { rows } from "../fixtures/keyShapes";

export const repeatedRowsSuite = (config: DatabaseConfig) => describe(`rows sent again to a table without a key (${config.sqlDialect})`, () => {
    const TABLE = "repeat_events", SCHEMA = "repeated_rows";
    const open: any[] = [];
    let db: any;
    const connect = async (extra: Partial<DatabaseConfig> = {}) => {
        const next: any = Database.create({ ...config, schema: SCHEMA, useWorkers: false, updatePrimaryKey: false, ...extra });
        await next.establishConnection();
        open.push(next);
        return next;
    };
    const count = async () => Number((await db.runQuery(`SELECT COUNT(*) AS n FROM ${SCHEMA}.${TABLE}`)).results[0].n);
    const load = async (data: DataRow[], loader = db) => {
        const r = await loader.autoSQL(TABLE, data);
        expect(r.error).toBeUndefined();
        return { stored: await count(), repeated: r.repeatedRows, warnings: r.warnings.join("\n") };
    };
    beforeAll(async () => { db = await connect(); await db.createSchema(SCHEMA); });
    beforeEach(() => db.runQuery(db.getDropTableQuery(TABLE)));
    afterAll(async () => { for (const t of [TABLE, "rejects"]) await db.runQuery(db.getDropTableQuery(t)); for (const d of open) await d.closeConnection(); });

    const at = (i: number) => `2026-01-02 10:${String(Math.floor(i / 60)).padStart(2, "0")}:${String(i % 60).padStart(2, "0")}`;
    const events = (n = 30) => rows(n, i => ({ visitor: `v${i % 5}`, seen_at: at(i), page: i % 3 ? null : "home", score: i / 7, tags: { a: i % 2, b: "x" } }));

    test("the same load twice is stored once, and the count is reported", async () => {
        expect(await load(events())).toMatchObject({ stored: 30, repeated: 0 });
        const again = await load(events());
        expect(again).toMatchObject({ stored: 30, repeated: 30 });
        expect(again.warnings).toMatch(/30 rows .*already stored/);
    });
    test("overlapping pages keep the new rows", async () => {
        await load(events(20));
        expect(await load(events(30))).toMatchObject({ stored: 30, repeated: 20 });
    });
    test("copies within a load are all kept, and only the difference is added", async () => {
        const one = events(1)[0];
        expect((await load([one, events(2)[1]])).stored).toBe(2);
        expect(await load([one, one, one])).toMatchObject({ stored: 4, repeated: 1 });
        expect(await load([one, one, one])).toMatchObject({ stored: 4, repeated: 3 });
    });
    test("a corrected row is added", async () => {
        await load(events());
        expect(await load(events().map((r, i) => i === 4 ? { ...r, page: "cart" } : r))).toMatchObject({ stored: 31, repeated: 29 });
    });
    test.each<[string, DataRow, DataRow]>([
        ["case", { note: "ABC" }, { note: "abc" }], ["a trailing space", { note: "a" }, { note: "a " }], ["an accent", { note: "e" }, { note: "é" }],
        ["null and text that looks like it", { note: "n" }, { note: null }],
        ["long text with the same start", { note: `${"x".repeat(3000)}a` }, { note: `${"x".repeat(3000)}b` }],
        ["where a value ends", { note: "a", other: "b,c" }, { note: "a,b", other: "c" }],
    ])("rows that differ only by %s are both kept", async (_name, a, b) => {
        const row = (extra: DataRow) => ({ visitor: "v", seen_at: at(1), other: "o", ...extra });
        await load([row(a), row({ note: "seed", seen_at: at(2) }), row({ note: null, seen_at: at(3) })]);
        expect(await load([row(b)])).toMatchObject({ stored: 4, repeated: 0 });
        expect(await load([row(b)])).toMatchObject({ stored: 4, repeated: 1 });
    });
    test("a date alone doesn't count, even written with a zero time", async () => {
        for (const day of ["2026-01-02", "2026-01-02T00:00:00Z", "2026-01-02T00:00:00+10:00"]) {
            await db.runQuery(db.getDropTableQuery(TABLE));
            const views = rows(10, i => ({ visitor: `v${i % 5}`, seen_on: day, n: 1 }));
            await load(views);
            expect(await load(views)).toMatchObject({ stored: 20, repeated: 0 });
        }
    });
    test("a row whose time is empty is added, beside rows that have one", async () => {
        const mixed = rows(10, i => ({ visitor: `v${i}`, seen_at: i % 2 ? at(i) : null }));
        await load(mixed);
        expect(await load(mixed)).toMatchObject({ stored: 15, repeated: 5 });
    });
    test("the table's own id counts where it is filled in", async () => {
        const some = rows(10, i => ({ repeat_event_id: i % 2 ? i : null, n: 1 }));
        await load(some);
        expect(await load(some)).toMatchObject({ stored: 15, repeated: 5 });
    });
    test("a column this load doesn't send counts as empty", async () => {
        await load(events());
        expect((await load(events().map(({ score, ...rest }) => rest))).stored).toBe(60);
    });
    test("a new column makes the rows different", async () => {
        await load(events());
        expect((await load(events().map(r => ({ ...r, browser: "b" })))).stored).toBe(60);
    });
    test("INSERT, a surrogate key and a caller's key are left alone", async () => {
        await load(events());
        expect((await load(events(), await connect({ insertType: "INSERT" }))).stored).toBe(60);
        await db.runQuery(db.getDropTableQuery(TABLE));
        const s = await connect({ surrogateKey: true });
        await load(events(), s);
        expect(await load(events(), s)).toMatchObject({ stored: 60, repeated: 0 });
    });
    if (config.sqlDialect === "sqlserver") test("every digit of a money column counts", async () => {
        await db.runQuery(`CREATE TABLE ${SCHEMA}.${TABLE} (seen_at DATETIME2 NULL, price MONEY NULL, INDEX by_time (seen_at))`);
        await db.runQuery(`INSERT INTO ${SCHEMA}.${TABLE} (seen_at, price) VALUES ('2026-01-02 10:00:01', 1.2345)`);
        expect(await load([{ seen_at: at(1), price: 1.2349 }])).toMatchObject({ stored: 2, repeated: 0 });
        expect(await load([{ seen_at: at(1), price: 1.2349 }])).toMatchObject({ stored: 2, repeated: 1 });
    });
    test("history and rejected rows don't get in the way", async () => {
        const h = await connect({ addHistory: true, historyTables: [TABLE], rejectedRowsTable: "rejects" });
        await load(events(), h);
        expect(await load(events(), h)).toMatchObject({ stored: 30, repeated: 30 });
    });
    test("if the rows can't be compared, all of them are added and the result says so", async () => {
        await load(events());
        const broken = await connect();
        const run = broken.runTransactionsWithConcurrency.bind(broken);
        broken.runTransactionsWithConcurrency = (groups: any[][]) => run(groups.map(g => g.map(q => q.query?.includes("_autosql_f") ? { ...q, query: q.query.replace("ROW_NUMBER()", "NO_SUCH_FUNCTION()") } : q)));
        const r = await load(events(), broken);
        expect(r).toMatchObject({ stored: 60, repeated: 0 });
        expect(r.warnings).toMatch(/all rows are added/);
    });
    test("chunks and streams add every row", async () => {
        await load(events());
        await db.autoSQLChunked(TABLE, (async function* () { yield events(); })());
        expect(await count()).toBe(60);
        const s = await db.openStream(TABLE);
        await s.write(events());
        await s.end();
        expect(await count()).toBe(90);
    });
    test("an export that shares one timestamp stays fast", async () => {
        const batch = rows(3000, i => ({ visitor: `v${i}`, exported_at: at(1), n: i % 3 }));
        await load(batch);
        const start = Date.now();
        expect(await load(batch)).toMatchObject({ stored: 3000, repeated: 3000 });
        expect(Date.now() - start).toBeLessThan(10000);
    });
});
